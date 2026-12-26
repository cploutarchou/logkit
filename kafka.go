package logkit

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
)

// SaramaKafkaHook sends logs to Kafka using the IBM/sarama client.
// It is async-first: Fire serializes and enqueues entries; background goroutines connect to
// Kafka and forward the entries to a sarama.AsyncProducer. If Kafka can't be reached yet,
// entries wait in the queue until it can. Producer success/error channels are drained to
// avoid deadlocks and provide observability via OnError.
//
// Features:
// - Async, non-blocking Fire with bounded queue; drop callback when full.
// - Configurable topic resolution (static Topic or TopicFn per entry).
// - Configurable key (KeyField or PartitionKeyFn).
// - Optional headers.
// - TLS and SASL support via sarama.Config or direct fields.
// - Reasonable defaults for a production producer (RequiredAcks=WaitForAll, retries).
// - Clean shutdown with Close().
type SaramaKafkaHook struct {
	// Producer is used instead of connecting to Brokers, if set. Close closes it.
	// OnError only hears of failed entries if its Producer.Return.Errors is on.
	Producer sarama.AsyncProducer

	// Connection/config
	Brokers []string
	Config  *sarama.Config

	// Optional simple auth/config helpers (only used if Config is nil).
	TLSConfig *tls.Config
	SASL      struct {
		Enable    bool
		Mechanism string // "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"
		User      string
		Password  string
		Token     string // for OAUTHBEARER
	}

	// The functions below are called by the goroutine that logs, so several calls can run at
	// the same time.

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
	QueueSize    int           // enqueuing channel size (default 4096)
	CloseTimeout time.Duration // how long Close tries to send queued entries (default 5s)

	// Observability
	OnError func(error)  // called when connecting or sending fails, and when the queue is full
	OnDrop  func(*Entry) // called when the queue is full, and for what is left in it when Close gives up

	// Internals
	startOnce sync.Once
	startErr  error // why the hook can't send, if it can't
	closing   closer
	ctx       context.Context // cancelled when Close gives up
	cancel    context.CancelFunc
	queue     *queue[kafkaItem]
	wg        sync.WaitGroup
	handlers  handlers
	connected atomic.Bool    // run has a producer and takes entries from the queue
	unsent    chan kafkaItem // when Close gives up, run returns the entry it holds here
}

// kafkaItem is an entry on its way to Kafka.
type kafkaItem struct {
	entry *Entry // for OnDrop, if that is set
	msg   *sarama.ProducerMessage
}

var errKafkaClosed = errors.New("kafka: hook is closed")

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
// It returns an error if the hook is misconfigured or closed. Problems with delivering
// entries go to OnError.
func (h *SaramaKafkaHook) Fire(_ context.Context, e *Entry) error {
	if e == nil {
		return errors.New("kafka: log entry is nil")
	}
	if err := h.ensureStarted(); err != nil {
		return err
	}
	// Build the message now and not in the background, because the caller may change what
	// the entry refers to as soon as this returns.
	msg, err := h.makeMessage(e)
	if err != nil {
		return err
	}
	item := kafkaItem{msg: msg}
	if h.OnDrop != nil {
		item.entry = e.detached()
	}
	err = h.queue.add(item)
	if errors.Is(err, errQueueClosed) {
		return errKafkaClosed
	}
	if err != nil {
		h.handlers.queueFull(e, errors.New("kafka: entry dropped (queue full)"), h.OnDrop, h.OnError)
	}
	return nil
}

// Close sends the entries that are still queued, then closes the producer. If that takes
// longer than CloseTimeout, it gives up and passes what is left in the queue to OnDrop.
func (h *SaramaKafkaHook) Close() {
	limit := h.CloseTimeout
	if limit <= 0 {
		limit = defaultCloseTimeout
	}
	h.closing.run(limit, func() {
		defer h.handlers.muted.Store(true)
		// If nothing was logged yet, this stops the hook from starting later.
		h.startOnce.Do(func() { h.startErr = errKafkaClosed })
		if h.queue == nil {
			if h.Producer != nil {
				results := h.drain(h.Producer)
				h.Producer.AsyncClose()
				waitAtMost(results, limit)
			}
			return
		}
		h.queue.close()
		if !waitAtMost(&h.wg, limit) {
			h.emitErr(fmt.Errorf("kafka: gave up closing after %v, some entries were not sent", limit))
			h.cancel()
			if h.connected.Load() {
				for item := range h.unsent {
					h.drop(item)
				}
			}
			for item := range h.queue.items {
				h.drop(item)
			}
		}
		h.cancel()
	})
}

// ensureStarted checks the configuration and starts sending on first use. If the hook
// can't work, it returns the reason every time, so that no entry is lost silently.
func (h *SaramaKafkaHook) ensureStarted() error {
	h.startOnce.Do(func() {
		cfg, err := h.producerConfig()
		if err != nil {
			h.startErr = err
			return
		}
		if h.QueueSize <= 0 {
			h.QueueSize = 4096
		}
		h.queue = newQueue[kafkaItem](h.QueueSize)
		h.unsent = make(chan kafkaItem, 1)
		h.ctx, h.cancel = context.WithCancel(context.Background())
		h.wg.Add(1)
		go h.run(cfg)
	})
	return h.startErr
}

// producerConfig returns a valid configuration for connecting to Brokers.
func (h *SaramaKafkaHook) producerConfig() (*sarama.Config, error) {
	if h.Producer != nil {
		return nil, nil // the producer is already configured
	}
	if len(h.Brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured and no producer injected")
	}
	var cfg *sarama.Config
	if h.Config != nil {
		own := *h.Config
		own.Producer.Return.Errors = true // or OnError would never hear of them
		cfg = &own
	} else {
		cfg = sarama.NewConfig()
		// Reasonable production defaults
		cfg.Producer.RequiredAcks = sarama.WaitForAll
		cfg.Producer.Retry.Max = 5
		cfg.Producer.Retry.Backoff = 250 * time.Millisecond
		cfg.Net.MaxOpenRequests = 1 // keeps the entries in order when some are sent again
		// Look for a broker for about 10 seconds before giving up on an entry, so that a
		// restart of Kafka doesn't lose any. This doesn't work together with Idempotent:
		// sarama then refuses entries that it sends again ("message out of sequence").
		cfg.Metadata.Retry.Max = 40
		cfg.Producer.Compression = sarama.CompressionSnappy

		// TLS
		if h.TLSConfig != nil {
			cfg.Net.TLS.Enable = true
			cfg.Net.TLS.Config = h.TLSConfig
		}

		// SASL helpers (PLAIN supported here). For SCRAM and OAUTHBEARER,
		// please provide a fully configured h.Config with the proper
		// SCRAMClientGeneratorFunc or TokenProvider set by the caller.
		if h.SASL.Enable {
			switch strings.ToUpper(h.SASL.Mechanism) {
			case "PLAIN", "":
				cfg.Net.SASL.Enable = true
				cfg.Net.SASL.Mechanism = sarama.SASLTypePlaintext
				cfg.Net.SASL.User = h.SASL.User
				cfg.Net.SASL.Password = h.SASL.Password
			case "SCRAM-SHA-256":
				return nil, errors.New("kafka: SCRAM-SHA-256 requires providing a custom sarama.Config with Net.SASL.SCRAMClientGeneratorFunc")
			case "SCRAM-SHA-512":
				return nil, errors.New("kafka: SCRAM-SHA-512 requires providing a custom sarama.Config with Net.SASL.SCRAMClientGeneratorFunc")
			case "OAUTHBEARER":
				return nil, errors.New("kafka: OAUTHBEARER requires providing a custom sarama.Config with Net.SASL.TokenProvider")
			default:
				return nil, errors.New("kafka: unsupported SASL mechanism, use PLAIN or provide a custom sarama.Config")
			}
		}
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// run connects to Kafka and forwards queued entries until the hook is closed.
func (h *SaramaKafkaHook) run(cfg *sarama.Config) {
	defer h.wg.Done()
	producer, client := h.connect(cfg)
	if producer == nil {
		return // Close gave up before Kafka could be reached
	}
	if client != nil {
		defer client.Close() // the producer doesn't do this itself
	}
	results := h.drain(producer)
	h.forward(producer)
	producer.AsyncClose() // sends what the producer still has
	results.Wait()
}

// forward passes entries from the queue to the producer. If Close gives up, it returns the one
// it holds and leaves the rest of the queue to Close.
func (h *SaramaKafkaHook) forward(producer sarama.AsyncProducer) {
	defer close(h.unsent)
	h.connected.Store(true)
	for h.ctx.Err() == nil { // checked after connected is set, so Close knows who has the queue
		item, ok := <-h.queue.items
		if !ok {
			return
		}
		select {
		case producer.Input() <- item.msg:
		case <-h.ctx.Done():
			h.unsent <- item
		}
	}
}

// connect returns the producer to use, and its client if the hook created it. It keeps
// trying until Kafka can be reached, or returns nil if Close gives up first.
func (h *SaramaKafkaHook) connect(cfg *sarama.Config) (sarama.AsyncProducer, sarama.Client) {
	if h.Producer != nil {
		return h.Producer, nil
	}
	closing := h.queue.done
	for attempt := 0; ; attempt++ {
		producer, client, err := newKafkaProducer(h.Brokers, cfg)
		if err == nil {
			return producer, client
		}
		h.emitErr(fmt.Errorf("kafka: can't connect, will try again: %w", err))
		select {
		case <-time.After(backoff(attempt, 250*time.Millisecond, 30*time.Second)):
		case <-closing:
			// Close is waiting, so try again right away and start over with short pauses.
			closing, attempt = nil, -1
		case <-h.ctx.Done():
			return nil, nil
		}
	}
}

func newKafkaProducer(brokers []string, cfg *sarama.Config) (sarama.AsyncProducer, sarama.Client, error) {
	// Try it once without retries first. The caller does those, and reports each failure.
	once := *cfg
	once.Metadata.Retry.Max = 0
	probe, err := sarama.NewClient(brokers, &once)
	if err != nil {
		return nil, nil, err
	}
	_ = probe.Close()

	client, err := sarama.NewClient(brokers, cfg)
	if err != nil {
		return nil, nil, err
	}
	producer, err := sarama.NewAsyncProducerFromClient(client)
	if err != nil {
		_ = client.Close() // sarama.NewAsyncProducer would leave its connections open here
		return nil, nil, err
	}
	return producer, client, nil
}

// drain reads the producer's results until the producer is closed. If nobody read them,
// the producer would get stuck. Wait on the returned group for the last result.
func (h *SaramaKafkaHook) drain(producer sarama.AsyncProducer) *sync.WaitGroup {
	var results sync.WaitGroup
	results.Add(2)
	go func() {
		defer results.Done()
		for range producer.Successes() {
		}
	}()
	go func() {
		defer results.Done()
		for perr := range producer.Errors() {
			if perr != nil {
				h.emitErr(perr.Err)
			}
		}
	}()
	return &results
}

func (h *SaramaKafkaHook) makeMessage(e *Entry) (*sarama.ProducerMessage, error) {
	// Formatter
	payload, err := orJSON(h.Formatter).Format(e)
	if err != nil {
		return nil, err
	}

	// Topic
	topic := h.Topic
	if h.TopicFn != nil {
		if t := strings.TrimSpace(h.TopicFn(e)); t != "" {
			topic = t
		}
	}
	if topic == "" {
		return nil, errors.New("kafka: empty topic")
	}

	// Key
	var key sarama.Encoder
	if h.PartitionKeyFn != nil {
		if k := h.PartitionKeyFn(e); len(k) > 0 {
			key = sarama.ByteEncoder(bytes.Clone(k))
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
		Value:   sarama.ByteEncoder(bytes.Clone(payload)), // the formatter may use its buffer again
		Headers: headers,
	}, nil
}

func (h *SaramaKafkaHook) emitErr(err error) {
	if err != nil && h.OnError != nil && !h.handlers.muted.Load() {
		h.OnError(err)
	}
}

func (h *SaramaKafkaHook) drop(item kafkaItem) {
	if item.entry != nil {
		h.OnDrop(item.entry)
	}
}
