package logkit

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

type capturingHook struct{ buf *bytes.Buffer }

func (c capturingHook) Fire(_ context.Context, e *Entry) error {
	b, _ := JSONFormatter{}.Format(e)
	c.buf.Write(b)
	c.buf.WriteByte('\n')
	return nil
}

func TestLogger_Sync_Basic(t *testing.T) {
	buf := &bytes.Buffer{}
	logger := New().Hook(capturingHook{buf}).Build()
	ctx := context.Background()
	logger.Info(ctx, "hello", Fields{"x": 1})
	if buf.Len() == 0 {
		t.Fatalf("no output emitted")
	}
	var m map[string]any
	if err := json.Unmarshal(bytes.Split(buf.Bytes(), []byte("\n"))[0], &m); err != nil {
		t.Fatalf("bad json: %v", err)
	}
	if m["message"] != "hello" {
		t.Fatalf("unexpected message: %v", m["message"])
	}
}

func TestLogger_Async_NonBlockingAndClose(t *testing.T) {
	buf := &bytes.Buffer{}
	var mu sync.Mutex // both workers call the hook
	slowHook := HookFunc(func(_ context.Context, e *Entry) error {
		time.Sleep(1 * time.Millisecond)
		b, _ := JSONFormatter{}.Format(e)
		mu.Lock()
		defer mu.Unlock()
		buf.Write(b)
		buf.WriteByte('\n')
		return nil
	})
	m := NewMetrics()
	logger := New().Hook(slowHook).Metrics(m).Async(16, 2).Build()
	ctx := context.Background()
	for i := 0; i < 100; i++ {
		logger.LogAsync(ctx, Info, "msg", Fields{"i": i})
	}
	logger.Close()
	if buf.Len() == 0 {
		t.Fatalf("expected some logs to be emitted")
	}
	written, dropped := bytes.Count(buf.Bytes(), []byte("\n")), int(counter(m, "logkit_dropped"))
	if written+dropped != 100 {
		t.Fatalf("100 entries logged, but %d written + %d dropped", written, dropped)
	}
}

func TestLogger_WithFields(t *testing.T) {
	buf := &bytes.Buffer{}
	logger := New().Hook(capturingHook{buf}).Build()
	child := logger.WithFields(Fields{"app": "svc"})
	child.Info(context.Background(), "ok", Fields{"id": 123})
	line := bytes.TrimSpace(buf.Bytes())
	var m map[string]any
	_ = json.Unmarshal(line, &m)
	fields := m["fields"].(map[string]any)
	if fields["app"] != "svc" || fields["id"].(float64) != 123 {
		t.Fatalf("expected merged fields: %v", fields)
	}
}
