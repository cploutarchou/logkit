package logkit

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"
)

// entryRecorder is a hook that keeps the entries it receives. It is safe for concurrent use.
type entryRecorder struct {
	mu      sync.Mutex
	entries []*Entry
}

func (r *entryRecorder) Fire(_ context.Context, e *Entry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, e)
	return nil
}

func (r *entryRecorder) all() []*Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*Entry(nil), r.entries...)
}

// counter returns the current value of one of the logger's metrics.
func counter(m *Metrics, name string) uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.counters[name]
}

// eventually waits for something that happens in the background.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

func TestLogger_Close_WritesQueuedEntries(t *testing.T) {
	const n = 500
	for run := 0; run < 20; run++ {
		rec := &entryRecorder{}
		l := New().Hook(rec).Async(n, 4).Build()
		for i := 0; i < n; i++ {
			l.Info(context.Background(), "queued", nil)
		}
		l.Close()
		if got := len(rec.all()); got != n {
			t.Fatalf("run %d: only %d of %d queued entries were written", run, got, n)
		}
	}
}

func TestLogger_Close_Twice(t *testing.T) {
	l := New().Async(1, 1).Build()
	l.Close()
	l.Close()
}

func TestLogger_Close_WhileLogging(t *testing.T) {
	const loggers, each = 8, 500
	m := NewMetrics()
	l := New().Hook(&entryRecorder{}).Metrics(m).Async(64, 2).Build()
	var wg sync.WaitGroup
	for i := 0; i < loggers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < each; j++ {
				l.Info(context.Background(), "busy", nil)
			}
		}()
	}
	l.Close()
	wg.Wait()
	emitted, dropped := counter(m, "logkit_emitted"), counter(m, "logkit_dropped")
	if emitted+dropped != loggers*each {
		t.Fatalf("%d entries logged, but %d emitted + %d dropped", loggers*each, emitted, dropped)
	}
}

func TestLogger_WithFields_Async(t *testing.T) {
	rec := &entryRecorder{}
	l := New().Hook(rec).Async(8, 1).Build()
	defer l.Close()
	l.WithFields(Fields{"service": "api", "region": "eu"}).Info(context.Background(), "x", Fields{"region": "us"})
	eventually(t, "the entry is written", func() bool { return len(rec.all()) == 1 })
	if got, want := rec.all()[0].Fields, (Fields{"service": "api", "region": "us"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("fields = %v, want %v", got, want)
	}
}

func TestLogger_WithFields_Nested(t *testing.T) {
	rec := &entryRecorder{}
	shared := Fields{"trace_id": "abc", "from": "outer"}
	l := New().Hook(rec).Build().WithFields(shared).WithFields(Fields{"from": "inner"})
	shared["trace_id"] = "changed after the call"
	l.Info(context.Background(), "x", nil)
	e := rec.all()[0]
	if e.TraceID != "abc" {
		t.Errorf("TraceID = %q, want the shared trace_id", e.TraceID)
	}
	if want := (Fields{"trace_id": "abc", "from": "inner"}); !reflect.DeepEqual(e.Fields, want) {
		t.Errorf("fields = %v, want %v", e.Fields, want)
	}
}

func TestLogger_WithFields_WithoutHook(t *testing.T) {
	New().Build().WithFields(Fields{"a": 1}).Info(context.Background(), "discarded", nil)
}

func TestLogger_Async_OutlivesCallersContext(t *testing.T) {
	type key struct{}
	release, done := make(chan struct{}), make(chan struct{})
	var err error
	var value any
	l := New().Hook(HookFunc(func(ctx context.Context, _ *Entry) error {
		<-release
		err, value = ctx.Err(), ctx.Value(key{})
		close(done)
		return nil
	})).Async(1, 1).Build()
	defer l.Close()

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key{}, "kept"))
	l.Info(ctx, "request handled", nil)
	cancel() // the request ends before the worker gets to its entry
	close(release)
	<-done
	if err != nil {
		t.Errorf("the hook got a cancelled context: %v", err)
	}
	if value != "kept" {
		t.Errorf("the context lost its values: got %v", value)
	}
}

func TestLogger_Async_NilContext(t *testing.T) {
	rec := &entryRecorder{}
	l := New().Hook(rec).Async(1, 1).Build()
	defer l.Close()
	var ctx context.Context
	l.Info(ctx, "x", nil)
	eventually(t, "the entry is written", func() bool { return len(rec.all()) == 1 })
}

func TestLogger_Close_GivesUp(t *testing.T) {
	const n = 10
	m := NewMetrics()
	stuck := HookFunc(func(ctx context.Context, _ *Entry) error { <-ctx.Done(); return ctx.Err() })
	l := New().Hook(stuck).Metrics(m).Async(n, 1).CloseTimeout(50 * time.Millisecond).Build()
	for i := 0; i < n; i++ {
		l.Info(context.Background(), "x", nil)
	}
	start := time.Now()
	l.Close()
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("Close took %v", took)
	}
	eventually(t, "every entry is accounted for", func() bool {
		return counter(m, "logkit_errors")+counter(m, "logkit_dropped") == n
	})
}

func TestLogger_Close_FromHook(t *testing.T) {
	var l *Logger
	called := make(chan struct{})
	l = New().Hook(HookFunc(func(context.Context, *Entry) error {
		l.Close() // for example to write everything before exiting after a fatal error
		close(called)
		return nil
	})).Async(4, 1).CloseTimeout(50 * time.Millisecond).Build()
	l.Fatal(context.Background(), "x", nil)
	receive(t, called)
	l.Close()
}

func TestLogger_Async_KeepsFieldsAsLogged(t *testing.T) {
	release := make(chan struct{})
	rec := &entryRecorder{}
	l := New().Hook(HookFunc(func(ctx context.Context, e *Entry) error {
		<-release
		return rec.Fire(ctx, e)
	})).Async(4, 1).Build()
	state := map[string]any{"step": 1, "tags": []string{"a"}}
	l.WithFields(Fields{"state": state}).Info(context.Background(), "x", nil)
	state["step"] = 2
	state["tags"].([]string)[0] = "b"
	close(release)
	l.Close()
	if got, want := rec.all()[0].Fields["state"], (map[string]any{"step": 1, "tags": []string{"a"}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("logged %v, written as %v", want, got)
	}
}

func TestLogger_Async_SurvivesPanicInHook(t *testing.T) {
	m := NewMetrics()
	l := New().Hook(HookFunc(func(_ context.Context, e *Entry) error {
		if e.Message == "bad" {
			panic("this stack trace belongs to " + t.Name())
		}
		return nil
	})).Metrics(m).Async(4, 1).Build()
	l.Info(context.Background(), "bad", nil)
	l.Info(context.Background(), "good", nil)
	l.Close()
	if counter(m, "logkit_errors") != 1 || counter(m, "logkit_emitted") != 1 {
		t.Fatalf("want one error and one entry, got %v", m.counters)
	}
}

func TestLogger_NilTraceID(t *testing.T) {
	rec := &entryRecorder{}
	New().Hook(rec).Build().Info(context.Background(), "x", Fields{"trace_id": nil, "span_id": nil})
	if e := rec.all()[0]; e.TraceID != "" || e.SpanID != "" {
		t.Fatalf("TraceID = %q, SpanID = %q", e.TraceID, e.SpanID)
	}
}

func TestZeroValues(t *testing.T) {
	m, agg := &Metrics{}, &Aggregator{}
	New().Metrics(m).Aggregator(agg).Hook(&entryRecorder{}).Build().Info(context.Background(), "x", Fields{"a": 1})
	if levels, fields := agg.Snapshot(); counter(m, "logkit_emitted") != 1 || levels[Info] != 1 || fields["a"] != 1 {
		t.Fatalf("nothing was counted: %v %v %v", m.counters, levels, fields)
	}
}

func TestLogger_Close_DefaultLimit(t *testing.T) {
	for name, b := range map[string]*Builder{"zero limit": New().CloseTimeout(0), "without New": {}} {
		rec := &entryRecorder{}
		l := b.Hook(HookFunc(func(ctx context.Context, e *Entry) error {
			time.Sleep(time.Millisecond)
			return rec.Fire(ctx, e)
		})).Async(50, 1).Build()
		for i := 0; i < 50; i++ {
			l.Error(context.Background(), "x", nil)
		}
		l.Close()
		if got := len(rec.all()); got != 50 {
			t.Errorf("%s: %d of 50 entries were written", name, got)
		}
	}
}
