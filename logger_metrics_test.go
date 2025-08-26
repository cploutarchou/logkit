package logkit

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLogger_DispatchMetrics_OnErrorAndSuccess(t *testing.T) {
	m := NewMetrics()
	// Error hook
	errHook := HookFunc(func(_ context.Context, _ *Entry) error { return io.EOF })
	lErr := New().Hook(errHook).Metrics(m).Build()
	_ = lErr.Log(context.Background(), Info, "will error", nil)
	// Success hook
	succHook := HookFunc(func(_ context.Context, _ *Entry) error { return nil })
	lOk := New().Hook(succHook).Metrics(m).Build()
	_ = lOk.Log(context.Background(), Info, "ok", nil)

	// Read metrics text output
	req := httptest.NewRequest("GET", "/metrics", nil)
	rw := httptest.NewRecorder()
	m.Handler().ServeHTTP(rw, req)
	out := rw.Body.String()
	if !strings.Contains(out, "logkit_errors") {
		t.Fatalf("expected logkit_errors metric in output: %s", out)
	}
	if !strings.Contains(out, "logkit_emitted") {
		t.Fatalf("expected logkit_emitted metric in output: %s", out)
	}
}
