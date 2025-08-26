package logkit

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLogger_MinLevelFiltering(t *testing.T) {
	var n uint64
	cntHook := HookFunc(func(_ context.Context, _ *Entry) error { atomic.AddUint64(&n, 1); return nil })
	l := New().Level(Error).Hook(cntHook).Build()
	_ = l.Log(context.Background(), Info, "should be filtered", nil)
	if atomic.LoadUint64(&n) != 0 {
		t.Fatalf("hook should not have been called")
	}
}

func TestLogger_Async_DropsAreCounted(t *testing.T) {
	m := NewMetrics()
	slow := HookFunc(func(_ context.Context, _ *Entry) error { time.Sleep(2 * time.Millisecond); return nil })
	l := New().Hook(slow).Metrics(m).Async(8, 1).Build()
	defer l.Close()
	ctx := context.Background()
	for i := 0; i < 200; i++ { // flood queue
		l.LogAsync(ctx, Info, "flood", nil)
	}
	// allow some processing
	time.Sleep(200 * time.Millisecond)
	// read metrics
	req := httptest.NewRequest("GET", "/metrics", nil)
	rw := httptest.NewRecorder()
	m.Handler().ServeHTTP(rw, req)
	out := rw.Body.String()
	if !strings.Contains(out, "logkit_dropped") {
		t.Fatalf("expected logkit_dropped metric in output: %s", out)
	}
}
