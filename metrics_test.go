package logkit

import (
	"io"
	"net/http/httptest"
	"testing"
)

func TestMetrics_IncAndHandler(t *testing.T) {
	m := NewMetrics()
	m.Inc("logkit_emitted", 3)
	req := httptest.NewRequest("GET", "/metrics", nil)
	rw := httptest.NewRecorder()
	m.Handler().ServeHTTP(rw, req)
	res := rw.Result()
	b, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("status: %d", res.StatusCode)
	}
	if len(b) == 0 {
		t.Fatalf("expected some metrics output")
	}
}
