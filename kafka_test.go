package logkit

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

// newKafkaBroker starts a stand-in Kafka broker that accepts everything sent to the topic "logs".
func newKafkaBroker(t *testing.T, addr string) *sarama.MockBroker {
	t.Helper()
	b := sarama.NewMockBrokerAddr(t, 1, addr)
	b.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest":    sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest":       sarama.NewMockMetadataResponse(t).SetBroker(b.Addr(), 1).SetLeader("logs", 0, 1),
		"InitProducerIDRequest": sarama.NewMockInitProducerIDResponse(t).SetProducerID(1),
		"ProduceRequest":        sarama.NewMockProduceResponse(t),
	})
	t.Cleanup(b.Close)
	return b
}

func produceRequests(b *sarama.MockBroker) int {
	n := 0
	for _, r := range b.History() {
		if _, ok := r.Request.(*sarama.ProduceRequest); ok {
			n++
		}
	}
	return n
}

// closeWithin fails the test if closing the hook hangs.
func closeWithin(t *testing.T, limit time.Duration, h *SaramaKafkaHook) {
	t.Helper()
	done := make(chan struct{})
	go func() { h.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("Close is still running after %v", limit)
	}
}

func TestSaramaKafkaHook_WorksWithoutConfig(t *testing.T) {
	b := newKafkaBroker(t, "127.0.0.1:0")
	h := NewSaramaKafkaHook([]string{b.Addr()}, "logs")
	h.OnError = failOnError(t)
	for i := 0; i < 3; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	closeWithin(t, 5*time.Second, h)
	if produceRequests(b) == 0 {
		t.Fatal("nothing was sent to Kafka")
	}
}

func TestSaramaKafkaHook_Close_SendsQueuedEntries(t *testing.T) {
	for name, successes := range map[string]bool{"without success reports": false, "with success reports": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const n = 2000 // more than the producer's own buffers hold
			cfg := mocks.NewTestConfig()
			cfg.Producer.Return.Successes = successes
			producer := mocks.NewAsyncProducer(t, cfg) // fails the test if an entry is missing
			for i := 0; i < n; i++ {
				producer.ExpectInputAndSucceed()
			}
			h := NewSaramaKafkaHook(nil, "logs")
			h.Producer = producer
			h.OnError = failOnError(t)
			for i := 0; i < n; i++ {
				if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
					t.Fatal(err)
				}
			}
			closeWithin(t, 5*time.Second, h)
		})
	}
}

func TestSaramaKafkaHook_KafkaStartsLater(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens on this address yet

	h := NewSaramaKafkaHook([]string{addr}, "logs")
	h.Config = sarama.NewConfig()
	h.Config.Metadata.Retry.Max = 0
	var failures, drops atomic.Int64
	h.OnError = func(error) { failures.Add(1) }
	h.OnDrop = func(*Entry) { drops.Add(1) }
	_ = h.Fire(context.Background(), &Entry{Message: "sent while Kafka is down"})
	eventually(t, "the failed connection is reported", func() bool { return failures.Load() > 0 })

	b := newKafkaBroker(t, addr)
	_ = h.Fire(context.Background(), &Entry{Message: "sent once Kafka is up"})
	closeWithin(t, 5*time.Second, h)
	if produceRequests(b) == 0 || drops.Load() > 0 {
		t.Fatalf("%d produce requests and %d dropped entries after Kafka came up", produceRequests(b), drops.Load())
	}
}

func TestSaramaKafkaHook_FireAfterClose(t *testing.T) {
	for name, used := range map[string]bool{"used": true, "never used": false} {
		t.Run(name, func(t *testing.T) {
			b := newKafkaBroker(t, "127.0.0.1:0")
			h := NewSaramaKafkaHook([]string{b.Addr()}, "logs")
			h.Config = sarama.NewConfig()
			if used {
				_ = h.Fire(context.Background(), &Entry{Message: "x"})
			}
			closeWithin(t, 5*time.Second, h)
			closeWithin(t, 5*time.Second, h) // closing again is harmless
			if err := h.Fire(context.Background(), &Entry{Message: "late"}); err == nil {
				t.Fatal("an entry logged after Close was lost without an error")
			}
		})
	}
}

func TestSaramaKafkaHook_BadConfigIsReportedEveryTime(t *testing.T) {
	noBrokers := NewSaramaKafkaHook(nil, "logs")
	scram := NewSaramaKafkaHook([]string{"localhost:9092"}, "logs")
	scram.SASL.Enable, scram.SASL.Mechanism = true, "SCRAM-SHA-256"
	invalid := NewSaramaKafkaHook([]string{"localhost:9092"}, "logs")
	invalid.Config = sarama.NewConfig()
	invalid.Config.Producer.Idempotent = true // needs other settings too
	for name, h := range map[string]*SaramaKafkaHook{"no brokers": noBrokers, "SCRAM without a client": scram, "invalid Config": invalid} {
		t.Run(name, func(t *testing.T) {
			defer h.Close()
			for i := 1; i <= 2; i++ {
				if err := h.Fire(context.Background(), &Entry{Message: "x"}); err == nil {
					t.Fatalf("entry %d was lost without an error", i)
				}
			}
		})
	}
}

func TestSaramaKafkaHook_ClosesUnusedProducer(t *testing.T) {
	producer := mocks.NewAsyncProducer(t, nil)
	h := NewSaramaKafkaHook(nil, "logs")
	h.Producer = producer
	closeWithin(t, 5*time.Second, h)
	select {
	case _, open := <-producer.Errors():
		if open {
			t.Fatal("unexpected producer error")
		}
	case <-time.After(time.Second):
		t.Fatal("the producer is still open")
	}
}

func TestSaramaKafkaHook_Close_GivesUpWithoutKafka(t *testing.T) {
	h := NewSaramaKafkaHook([]string{"127.0.0.1:1"}, "logs") // nothing listens there
	h.CloseTimeout = 50 * time.Millisecond
	var reported, drops atomic.Int64
	h.OnError = func(error) { reported.Add(1) }
	h.OnDrop = func(*Entry) { drops.Add(1) }
	for i := 0; i < 10; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	closeWithin(t, 2*time.Second, h)
	if reported.Load() == 0 || drops.Load() != 10 {
		t.Fatalf("%d errors and %d of 10 lost entries were reported", reported.Load(), drops.Load())
	}
}

func TestSaramaKafkaHook_LoginAndTLSFields(t *testing.T) {
	h := NewSaramaKafkaHook([]string{"localhost:9093"}, "logs")
	h.TLSConfig = &tls.Config{ServerName: "kafka"}
	h.SASL.Enable, h.SASL.User, h.SASL.Password = true, "user", "test-password"
	cfg, err := h.producerConfig()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Net.TLS.Enable || cfg.Net.TLS.Config != h.TLSConfig {
		t.Error("TLSConfig is not used")
	}
	if sasl := cfg.Net.SASL; !sasl.Enable || sasl.User != "user" || sasl.Password != "test-password" || sasl.Mechanism != sarama.SASLTypePlaintext {
		t.Errorf("SASL is not used: %+v", sasl)
	}
}

func TestSaramaKafkaHook_KeepsFieldsAsLogged(t *testing.T) {
	producer := mocks.NewAsyncProducer(t, nil)
	producer.ExpectInputWithMessageCheckerFunctionAndSucceed(func(m *sarama.ProducerMessage) error {
		if b, _ := m.Value.Encode(); !strings.Contains(string(b), `"step":1`) {
			return fmt.Errorf("sent %s", b)
		}
		return nil
	})
	h := NewSaramaKafkaHook(nil, "logs")
	h.Producer = producer
	state := map[string]any{"step": 1}
	if err := h.Fire(context.Background(), &Entry{Fields: Fields{"state": state}}); err != nil {
		t.Fatal(err)
	}
	state["step"] = 2
	closeWithin(t, 5*time.Second, h)
}

func TestSaramaKafkaHook_ReturnsFormattingErrors(t *testing.T) {
	h := NewSaramaKafkaHook(nil, "")
	h.Producer = mocks.NewAsyncProducer(t, nil)
	defer h.Close()
	if err := h.Fire(context.Background(), &Entry{Fields: Fields{"f": func() {}}}); err == nil {
		t.Error("an entry that can't be formatted was lost without an error")
	}
	if err := h.Fire(context.Background(), &Entry{Message: "no topic"}); err == nil {
		t.Error("an entry without a topic was lost without an error")
	}
	if err := h.Fire(context.Background(), nil); err == nil {
		t.Error("a nil entry was accepted")
	}
}

// countingDialer counts the connections that are still open.
type countingDialer struct{ dialed, open atomic.Int64 }

type countedConn struct {
	net.Conn
	d      *countingDialer
	closed atomic.Bool
}

func (d *countingDialer) Dial(network, addr string) (net.Conn, error) {
	c, err := net.Dial(network, addr)
	if err != nil {
		return nil, err
	}
	d.dialed.Add(1)
	d.open.Add(1)
	return &countedConn{Conn: c, d: d}, nil
}

func (c *countedConn) Close() error {
	if !c.closed.Swap(true) {
		c.d.open.Add(-1)
	}
	return c.Conn.Close()
}

func TestSaramaKafkaHook_ClosesConnectionsOfFailedAttempts(t *testing.T) {
	t.Parallel()
	b := newKafkaBroker(t, "127.0.0.1:0")
	b.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest":    sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest":       sarama.NewMockMetadataResponse(t).SetBroker(b.Addr(), 1),
		"InitProducerIDRequest": sarama.NewMockInitProducerIDResponse(t).SetError(sarama.ErrClusterAuthorizationFailed),
	})
	dialer := &countingDialer{}
	cfg := sarama.NewConfig()
	cfg.Producer.Idempotent, cfg.Producer.RequiredAcks, cfg.Net.MaxOpenRequests = true, sarama.WaitForAll, 1
	cfg.Net.Proxy.Enable, cfg.Net.Proxy.Dialer = true, dialer
	h := NewSaramaKafkaHook([]string{b.Addr()}, "logs")
	h.Config, h.CloseTimeout = cfg, 50*time.Millisecond
	var failures atomic.Int64
	h.OnError = func(error) { failures.Add(1) }
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	eventually(t, "two attempts have failed", func() bool { return failures.Load() >= 2 })
	closeWithin(t, 2*time.Second, h)
	if dialer.dialed.Load() == 0 {
		t.Fatal("the test did not see any connection")
	}
	eventually(t, "all connections are closed", func() bool { return dialer.open.Load() == 0 })
}

func TestSaramaKafkaHook_Close_TriesToConnectAgain(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	h := NewSaramaKafkaHook([]string{addr}, "logs")
	h.Config = sarama.NewConfig()
	h.Config.Metadata.Retry.Max = 0
	h.CloseTimeout = 500 * time.Millisecond
	var failures, drops atomic.Int64
	h.OnError = func(error) { failures.Add(1) }
	h.OnDrop = func(*Entry) { drops.Add(1) }
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	// After three failures the next attempt would be a full second away.
	eventually(t, "three attempts have failed", func() bool { return failures.Load() == 3 })
	b := newKafkaBroker(t, addr)
	closeWithin(t, 2*time.Second, h)
	if produceRequests(b) == 0 || drops.Load() > 0 {
		t.Fatalf("Kafka was up during Close, but %d requests arrived and %d entries were dropped", produceRequests(b), drops.Load())
	}
}

func TestSaramaKafkaHook_ReportsErrorsWhateverConfigSays(t *testing.T) {
	b := newKafkaBroker(t, "127.0.0.1:0")
	b.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
		"MetadataRequest":    sarama.NewMockMetadataResponse(t).SetBroker(b.Addr(), 1).SetLeader("logs", 0, 1),
		"ProduceRequest":     sarama.NewMockProduceResponse(t).SetError("logs", 0, sarama.ErrMessageSizeTooLarge),
	})
	h := NewSaramaKafkaHook([]string{b.Addr()}, "logs")
	h.Config = sarama.NewConfig()
	h.Config.Producer.Return.Errors = false
	got := make(chan error, 10)
	h.OnError = func(err error) { got <- err }
	_ = h.Fire(context.Background(), &Entry{Message: "x"})
	if err := receive(t, got); !errors.Is(err, sarama.ErrMessageSizeTooLarge) {
		t.Errorf("OnError: %v", err)
	}
	closeWithin(t, 5*time.Second, h)
	if h.Config.Producer.Return.Errors {
		t.Error("the caller's config was changed")
	}
}

// lockedValue locks itself while it is formatted, like types that several goroutines share.
type lockedValue struct {
	mu  sync.Mutex
	log func()
}

func (v *lockedValue) MarshalJSON() ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return []byte("1"), nil
}

func (v *lockedValue) change() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.log()
}

func TestSaramaKafkaHook_DoesNotBlockCallersCode(t *testing.T) {
	const n = 100
	producer := mocks.NewAsyncProducer(t, nil)
	for i := 0; i < 3*n; i++ {
		producer.ExpectInputAndSucceed()
	}
	h := NewSaramaKafkaHook(nil, "logs")
	h.Producer = producer
	l := New().Hook(h).Build()
	h.TopicFn = func(e *Entry) string {
		if e.Message == "outer" {
			l.Info(context.Background(), "inner", nil) // a function that logs
		}
		return "logs"
	}
	value := &lockedValue{log: func() { l.Info(context.Background(), "inner", nil) }}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < n; i++ {
				value.change()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < n; i++ {
				l.Info(context.Background(), "outer", Fields{"value": value})
			}
		}()
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the log calls block each other")
	}
	closeWithin(t, 5*time.Second, h)
}

// stuckProducer never takes a message.
type stuckProducer struct{ sarama.AsyncProducer }

func (p stuckProducer) Input() chan<- *sarama.ProducerMessage     { return nil }
func (p stuckProducer) Successes() <-chan *sarama.ProducerMessage { return nil }
func (p stuckProducer) Errors() <-chan *sarama.ProducerError      { return nil }
func (p stuckProducer) AsyncClose()                               {}

func TestSaramaKafkaHook_Close_WaitsForOnDrop(t *testing.T) {
	for run := 0; run < 20; run++ {
		h := NewSaramaKafkaHook(nil, "logs")
		h.Producer, h.CloseTimeout = stuckProducer{}, 5*time.Millisecond
		var drops atomic.Int64
		h.OnDrop = func(*Entry) { time.Sleep(time.Millisecond); drops.Add(1) }
		for i := 0; i < 3; i++ {
			_ = h.Fire(context.Background(), &Entry{Message: "x"})
		}
		h.Close()
		if drops.Load() != 3 {
			t.Fatalf("run %d: Close returned after OnDrop was done with %d of 3 entries", run, drops.Load())
		}
	}
}

func TestSaramaKafkaHook_SurvivesPanicInTopicFn(t *testing.T) {
	producer := mocks.NewAsyncProducer(t, nil)
	producer.ExpectInputAndSucceed()
	h := NewSaramaKafkaHook(nil, "logs")
	h.Producer = producer
	h.TopicFn = func(e *Entry) string {
		if e.Message == "bad" {
			panic("bad entry")
		}
		return "logs"
	}
	func() {
		defer func() { _ = recover() }() // like a web server does for a request
		_ = h.Fire(context.Background(), &Entry{Message: "bad"})
	}()
	done := make(chan error, 1)
	go func() { done <- h.Fire(context.Background(), &Entry{Message: "good"}) }()
	if err := receive(t, done); err != nil {
		t.Fatal(err)
	}
	closeWithin(t, 5*time.Second, h)
}

func TestSaramaKafkaHook_KafkaRestarts(t *testing.T) {
	t.Parallel()
	addr := freeAddr(t)
	start := func() *sarama.MockBroker {
		b := sarama.NewMockBrokerAddr(t, 1, addr)
		b.SetHandlerByMap(map[string]sarama.MockResponse{
			"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t),
			"MetadataRequest":    sarama.NewMockMetadataResponse(t).SetBroker(addr, 1).SetLeader("logs", 0, 1),
			"ProduceRequest":     sarama.NewMockProduceResponse(t),
		})
		return b
	}
	b := start()
	h := NewSaramaKafkaHook([]string{addr}, "logs")
	h.OnError = failOnError(t)
	_ = h.Fire(context.Background(), &Entry{Message: "before"})
	eventually(t, "the first entry arrives", func() bool { return produceRequests(b) > 0 })
	b.Close()
	for i := 0; i < 30; i++ { // longer than sarama's own settings can bridge
		_ = h.Fire(context.Background(), &Entry{Message: "during"})
		time.Sleep(100 * time.Millisecond)
	}
	b = start()
	defer b.Close()
	_ = h.Fire(context.Background(), &Entry{Message: "after"})
	closeWithin(t, 10*time.Second, h)
	if produceRequests(b) == 0 {
		t.Fatal("nothing arrived after the restart")
	}
}
