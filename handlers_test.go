package logkit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Handlers shouldn't log to the hook that called them, but if they do, or if they close it, that
// must not crash the program or block Close forever.

// stuckHooks returns hooks with a queue for one entry and a server that never answers.
func stuckHooks(t *testing.T) (*ElasticHook, *SaramaKafkaHook) {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(func() { close(release); srv.Close() })
	es := NewElasticHook(srv.URL + "/logs/_doc")
	es.BulkQueueSize, es.FlushActions, es.CloseTimeout = 1, 1, 50*time.Millisecond
	kafka := NewSaramaKafkaHook([]string{"127.0.0.1:1"}, "logs") // nothing listens there
	kafka.QueueSize, kafka.CloseTimeout = 1, 50*time.Millisecond
	return es, kafka
}

func TestHandlers_LogToTheSameHook(t *testing.T) {
	es, kafka := stuckHooks(t)
	l := New().Hook(NewMultiHook(es, kafka)).Build()
	var esDrops, kafkaDrops atomic.Int64
	onError := func(err error) { l.Error(context.Background(), "hook failed", Fields{"error": err}) }
	es.OnError, kafka.OnError = onError, onError
	es.OnDrop = func(e *Entry) { esDrops.Add(1); l.Warn(context.Background(), "dropped", nil) }
	kafka.OnDrop = func(e *Entry) { kafkaDrops.Add(1); l.Warn(context.Background(), "dropped", nil) }
	for i := 0; i < 20; i++ {
		l.Info(context.Background(), "x", nil)
	}
	if esDrops.Load() < 10 || kafkaDrops.Load() < 10 {
		t.Errorf("dropped entries were not reported: %d and %d", esDrops.Load(), kafkaDrops.Load())
	}
	es.Close()
	kafka.Close()
}

func TestHandlers_CloseTheHook(t *testing.T) {
	es, kafka := stuckHooks(t)
	es.RequestTimeout = 10 * time.Millisecond // fails while the hook is open
	es.RetryWaitMin = time.Millisecond
	for name, hook := range map[string]struct {
		Hook
		handler *func(error)
		close   func()
	}{
		"elasticsearch": {es, &es.OnError, func() { es.Close() }},
		"kafka":         {kafka, &kafka.OnError, kafka.Close},
	} {
		t.Run(name, func(t *testing.T) {
			closed := make(chan struct{}, 10)
			*hook.handler = func(error) { hook.close(); closed <- struct{}{} }
			_ = hook.Fire(context.Background(), &Entry{Message: "x"})
			receive(t, closed)
			hook.close()
		})
	}
}

func TestHandlers_StayQuietAfterClose(t *testing.T) {
	es, kafka := stuckHooks(t)
	var closed atomic.Bool
	onError := func(err error) {
		if closed.Load() {
			t.Errorf("OnError was called after Close: %v", err)
		}
	}
	es.OnError, kafka.OnError = onError, onError
	_ = es.Fire(context.Background(), &Entry{Message: "x"})
	_ = kafka.Fire(context.Background(), &Entry{Message: "x"})
	es.Close()
	kafka.Close()
	closed.Store(true)
	time.Sleep(300 * time.Millisecond) // long enough for another attempt to connect
}

func TestHandlers_CloseInOnDrop(t *testing.T) {
	es, kafka := stuckHooks(t)
	es.BulkQueueSize, kafka.QueueSize = 100, 100
	es.OnDrop = func(*Entry) { es.Close() }
	kafka.OnDrop = func(*Entry) { kafka.Close() }
	for i := 0; i < 100; i++ {
		_ = es.Fire(context.Background(), &Entry{Message: "x"})
		_ = kafka.Fire(context.Background(), &Entry{Message: "x"})
	}
	start := time.Now()
	es.Close()
	kafka.Close()
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("closing took %v, as if every entry had waited for it", took)
	}
}

func TestHandlers_OnDropGetsTheEntryAsLogged(t *testing.T) {
	es, kafka := stuckHooks(t)
	es.BulkQueueSize, kafka.QueueSize = 10, 10
	var got []any
	var mu sync.Mutex
	onDrop := func(e *Entry) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, e.Fields["order"].(map[string]string)["status"])
	}
	es.OnDrop, kafka.OnDrop = onDrop, onDrop
	order := map[string]string{"status": "new"}
	for i := 0; i < 5; i++ {
		for _, hook := range []Hook{es, kafka} {
			if err := hook.Fire(context.Background(), &Entry{Fields: Fields{"order": order}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	order["status"] = "paid"
	es.Close()
	kafka.Close()
	if len(got) == 0 {
		t.Fatal("OnDrop was not called")
	}
	for _, status := range got {
		if status != "new" {
			t.Fatalf("logged with status new, OnDrop got %v", got)
		}
	}
}

func TestHandlers_ReportDropsOfOtherHooks(t *testing.T) {
	var a, b handlers
	var reports []string
	report := func(name string) func(*Entry) { return func(*Entry) { reports = append(reports, name) } }
	b.queueFull(nil, nil, func(*Entry) {
		reports = append(reports, "b")
		a.queueFull(nil, nil, report("a"), nil) // another hook, so this one counts
		b.queueFull(nil, nil, report("b again"), nil)
	}, nil)
	if want := []string{"b", "a"}; !reflect.DeepEqual(reports, want) {
		t.Fatalf("reports = %v, want %v", reports, want)
	}
}

func TestCloser_OthersWaitUntilTheTimeIsUp(t *testing.T) {
	const limit = 50 * time.Millisecond
	var c closer
	start := time.Now()
	c.run(limit, func() {
		for i := 0; i < 100; i++ {
			c.run(limit, func() { t.Error("ran twice") })
		}
	})
	if took := time.Since(start); took > time.Second {
		t.Fatalf("100 calls during closing took %v, the limit is %v", took, limit)
	}
}

func TestHandlers_OnDropGetsEverythingOneByOne(t *testing.T) {
	const n = 1500
	_, kafka := stuckHooks(t)
	kafka.QueueSize = n
	// The first entry is on its way when the others are logged. A part of those waits in the
	// next batch, the rest in the queue.
	arrived, release := make(chan struct{}, 10), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		arrived <- struct{}{}
		<-release
	}))
	defer srv.Close()
	defer close(release)
	es := NewElasticHook(srv.URL + "/logs/_doc")
	es.BulkQueueSize, es.FlushInterval, es.CloseTimeout = n, time.Millisecond, 50*time.Millisecond
	_ = es.Fire(context.Background(), &Entry{Message: "first"})
	receive(t, arrived)
	stuck := NewSaramaKafkaHook(nil, "logs")
	stuck.Producer, stuck.CloseTimeout = stuckProducer{}, 50*time.Millisecond
	for name, hook := range map[string]struct {
		Hook
		onDrop *func(*Entry)
		close  func()
	}{
		"elasticsearch":        {es, &es.OnDrop, func() { es.Close() }},
		"kafka, not connected": {kafka, &kafka.OnDrop, kafka.Close},
		"kafka, stuck":         {stuck, &stuck.OnDrop, stuck.Close},
	} {
		t.Run(name, func(t *testing.T) {
			var got []string // without a lock, so the race detector notices parallel calls
			*hook.onDrop = func(e *Entry) {
				got = append(got, e.Message)
				time.Sleep(10 * time.Microsecond)
			}
			for i := 0; i < n; i++ {
				if err := hook.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
					t.Fatal(err)
				}
			}
			hook.close()
			if len(got) != n {
				t.Fatalf("OnDrop got %d of %d entries", len(got), n)
			}
		})
	}
}
