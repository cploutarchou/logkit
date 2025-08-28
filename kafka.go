package logkit

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

// SaramaKafkaHook sends logs to Kafka using the IBM/sarama client.
// It is async-first: Fire enqueues entries; background goroutines serialize and
// forward them to a sarama.AsyncProducer. Producer success/error channels are
// drained to avoid deadlocks and provide observability via OnError.
//
// Features:
// - Async, non-blocking Fire with bounded queue; drop callback when full.
// - Configurable topic resolution (static Topic or TopicFn per entry).
// - Configurable key (KeyField or PartitionKeyFn).
// - Optional headers.
// - TLS and SASL support via sarama.Config or direct fields.
// - Reasonable defaults for a production producer (RequiredAcks=WaitForAll, retries, idempotent).
// - Clean shutdown with Close().
type SaramaKafkaHook struct {
	// Producer is created lazily from Brokers/Config unless injected.
	Producer sarama.AsyncProducer

	// Connection/config
	Brokers []string
	Config  *sarama.Config

	// Optional simple auth/config helpers (applied if Config is nil or fields unset).
	TLSConfig *tls.Config
	SASL      struct {
		Enable    bool
		Mechanism string // "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"
		User      string
		Password  string
		Token     string // for OAUTHBEARER
	}

	// Topic selection
	Topic   string
	TopicFn func(*Entry) string // if set, overrides Topic per entry

	// Key selection
	KeyField       string                         // use e.Fields[KeyField] converted to string
	PartitionKeyFn func(*Entry) []byte            // if set, overrides KeyField
	Headers        map[string]string              // static headers
	DynamicHeaders func(*Entry) map[string]string // optional per-entry headers

	Formatter Formatter

	// Async pipeline configuration
	QueueSize int // enqueuing channel size (default 4096)

	// Observability
	OnError func(error)  // called on producer errors and serialize/send failures
	OnDrop  func(*Entry) // called when queue is full and entry is dropped

	// Internals
	startOnce sync.Once
	closeOnce sync.Once
	ctx       context.Context
	cancel    context.CancelFunc
	entryCh   chan *Entry
	wg        sync.WaitGroup
}

// NewSaramaKafkaHook constructs a hook with sane defaults.
// Provide your broker list (e.g., []string{"kafka-1:9092","kafka-2:9092"}) and a default Topic.
func NewSaramaKafkaHook(brokers []string, topic string) *SaramaKafkaHook {
	return &SaramaKafkaHook{
		Brokers:   append([]string{}, brokers...),
		Topic:     topic,
		Formatter: JSONFormatter{},
		QueueSize: 4096,
	}
}

// Fire enqueues the entry for async publishing. It never blocks; drops when full.
func (h *SaramaKafkaHook) Fire(ctx context.Context, e *Entry) error {
	if err := h.ensureStarted(); err != nil {
		return err
	}
	select {
	case h.entryCh <- e:
	default:
		if h.OnDrop != nil {
			h.OnDrop(e)
		}
		h.emitErr(errors.New("kafka: entry dropped (queue full)"))
	}
	return nil
}

// Close drains and closes the producer and internal workers.
func (h *SaramaKafkaHook) Close() {
	h.closeOnce.Do(func() {
		if h.cancel != nil {
			h.cancel()
		}
		if h.entryCh != nil {
			close(h.entryCh)
		}
		h.wg.Wait()
		// Close producer after workers stop sending
		if h.Producer != nil {
			h.Producer.AsyncClose()
			// Drain success/error channels until they're closed
			drainDone := make(chan struct{})
			go func() {
				for h.Producer != nil {
					select {
					case _, ok := <-h.Producer.Successes():
						if !ok {
							h.Producer = nil
						}
					case perr, ok := <-h.Producer.Errors():
						if !ok {
							h.Producer = nil
						} else if perr != nil {
							h.emitErr(perr.Err)
						}
					case <-time.After(2 * time.Second):
						// periodic check; break when channels closed
						if h.Producer != nil &&
							h.Producer.Errors() == nil && h.Producer.Successes() == nil {
							h.Producer = nil
						}
					}
					if h.Producer == nil {
						break
					}
				}
				close(drainDone)
			}()
			<-drainDone
		}
	})
}

// ensureStarted initializes the producer and workers once.
func (h *SaramaKafkaHook) ensureStarted() error {
	var retErr error
	h.startOnce.Do(func() {
		if len(h.Brokers) == 0 && h.Producer == nil {
			retErr = errors.New("kafka: no brokers configured and no producer injected")
			return
		}
		// Build config if not provided
		cfg := h.Config
		if cfg == nil {
			cfg = sarama.NewConfig()
			// Reasonable production defaults
			cfg.Producer.RequiredAcks = sarama.WaitForAll
			cfg.Producer.Retry.Max = 5
			cfg.Producer.Retry.Backoff = 250 * time.Millisecond
			cfg.Producer.Idempotent = true
			cfg.Producer.Return.Successes = true
			cfg.Producer.Return.Errors = true
			cfg.Producer.Compression = sarama.CompressionSnappy
			cfg.Producer.Flush.Bytes = 0 // rely on sarama internals
			cfg.Producer.Flush.Messages = 0
			cfg.Producer.Flush.Frequency = 0
			// Ensure proper Kafka protocol version if needed (defaults usually fine).
			// cfg.Version = sarama.V2_8_0_0

			// TLS
			if h.TLSConfig != nil {
				cfg.Net.TLS.Enable = true
				cfg.Net.TLS.Config = h.TLSConfig
			}

			// SASL helpers (PLAIN supported here). For SCRAM and OAUTHBEARER,
			// please provide a fully configured h.Config with the proper
			// SCRAMClientGeneratorFunc or TokenProvider set by the caller.
			if h.SASL.Enable {
				cfg.Net.SASL.Enable = true
				cfg.Net.SASL.User = h.SASL.User
				cfg.Net.SASL.Password = h.SASL.Password
				switch strings.ToUpper(h.SASL.Mechanism) {
				case "PLAIN", "":
					cfg.Net.SASL.Mechanism = sarama.SASLTypePlaintext
				case "SCRAM-SHA-256":
					// Caller must provide SCRAM client via h.Config.Net.SASL.SCRAMClientGeneratorFunc.
					// We signal misconfiguration if not provided.
					retErr = errors.New("kafka: SCRAM-SHA-256 requires providing a custom sarama.Config with Net.SASL.SCRAMClientGeneratorFunc")
					return
				case "SCRAM-SHA-512":
					// Caller must provide SCRAM client via h.Config.Net.SASL.SCRAMClientGeneratorFunc.
					retErr = errors.New("kafka: SCRAM-SHA-512 requires providing a custom sarama.Config with Net.SASL.SCRAMClientGeneratorFunc")
					return
				case "OAUTHBEARER":
					// Caller must provide TokenProvider via h.Config.Net.SASL.TokenProvider.
					retErr = errors.New("kafka: OAUTHBEARER requires providing a custom sarama.Config with Net.SASL.TokenProvider")
					return
				default:
					retErr = errors.New("kafka: unsupported SASL mechanism, use PLAIN or provide a custom sarama.Config")
					return
				}
			}
		}

		// Create producer if not injected
		if h.Producer == nil {
			prod, err := sarama.NewAsyncProducer(h.Brokers, cfg)
			if err != nil {
				retErr = err
				return
			}
			h.Producer = prod
		}

		// Async context and channel
		if h.QueueSize <= 0 {
			h.QueueSize = 4096
		}
		h.entryCh = make(chan *Entry, h.QueueSize)
		h.ctx, h.cancel = context.WithCancel(context.Background())

		// Workers: one sender and two drainers for successes/errors
		h.wg.Add(3)
		go h.runSender()
		go h.runSuccessDrainer()
		go h.runErrorDrainer()
	})
	return retErr
}
func (h *SaramaKafkaHook) runSender() {
	defer h.wg.Done()
	for {
		select {
		case <-h.ctx.Done():
			// drain queue to avoid losing logs abruptly
			for {
				select {
				case e, ok := <-h.entryCh:
					if !ok {
						return
					}
					if msg := h.makeMessage(e); msg != nil {
						select {
						case h.Producer.Input() <- msg:
						case <-time.After(1 * time.Second):
							// drop on shutdown congestion
							h.emitErr(errors.New("kafka: drop during shutdown (producer busy)"))
						}
					}
				default:
					return
				}
			}
		case e, ok := <-h.entryCh:
			if !ok {
				return
			}
			msg := h.makeMessage(e)
			if msg == nil {
				continue
			}
			// Non-blocking best effort with small timeout to avoid deadlocks
			select {
			case h.Producer.Input() <- msg:
			case <-time.After(2 * time.Second):
				h.emitErr(errors.New("kafka: producer input blocked (timeout)"))
			}
		}
	}
}

func (h *SaramaKafkaHook) runSuccessDrainer() {
	defer h.wg.Done()
	// Drain successes to prevent blocking; no-op otherwise
	for {
		select {
		case <-h.ctx.Done():
			return
		case _, ok := <-h.Producer.Successes():
			if !ok {
				return
			}
		}
	}
}

func (h *SaramaKafkaHook) runErrorDrainer() {
	defer h.wg.Done()
	for {
		select {
		case <-h.ctx.Done():
			return
		case perr, ok := <-h.Producer.Errors():
			if !ok {
				return
			}
			if perr != nil {
				h.emitErr(perr.Err)
			}
		}
	}
}

func (h *SaramaKafkaHook) makeMessage(e *Entry) *sarama.ProducerMessage {
	if e == nil {
		return nil
	}
	// Formatter
	var payload []byte
	var err error
	if h.Formatter != nil {
		payload, err = h.Formatter.Format(e)
	} else {
		payload, err = JSONFormatter{}.Format(e)
	}
	if err != nil {
		h.emitErr(err)
		return nil
	}

	// Topic
	topic := h.Topic
	if h.TopicFn != nil {
		if t := strings.TrimSpace(h.TopicFn(e)); t != "" {
			topic = t
		}
	}
	if topic == "" {
		h.emitErr(errors.New("kafka: empty topic"))
		return nil
	}

	// Key
	var key sarama.Encoder
	if h.PartitionKeyFn != nil {
		if k := h.PartitionKeyFn(e); len(k) > 0 {
			key = sarama.ByteEncoder(k)
		}
	} else if h.KeyField != "" && e.Fields != nil {
		if v, ok := e.Fields[h.KeyField]; ok && v != nil {
			key = sarama.StringEncoder(toString(v))
		}
	}

	// Headers
	var headers []sarama.RecordHeader
	for k, v := range h.Headers {
		headers = append(headers, sarama.RecordHeader{Key: []byte(k), Value: []byte(v)})
	}
	if h.DynamicHeaders != nil {
		for k, v := range h.DynamicHeaders(e) {
			headers = append(headers, sarama.RecordHeader{Key: []byte(k), Value: []byte(v)})
		}
	}

	return &sarama.ProducerMessage{
		Topic:   topic,
		Key:     key,
		Value:   sarama.ByteEncoder(payload),
		Headers: headers,
	}
}

func (h *SaramaKafkaHook) emitErr(err error) {
	if err != nil && h.OnError != nil {
		h.OnError(err)
	}
}
