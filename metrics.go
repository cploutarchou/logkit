package logkit

import (
	"fmt"
	"net/http"
	"sort"
	"sync"
)

// Metrics provides basic counters and an HTTP handler exposing like Prometheus text format.
type Metrics struct {
	mu       sync.RWMutex
	counters map[string]uint64
}

// NewMetrics returns Metrics without any counters. A counter appears when it is first used.
func NewMetrics() *Metrics { return &Metrics{counters: map[string]uint64{}} }

// Inc adds delta to a counter. The logger uses logkit_emitted, logkit_errors and logkit_dropped.
func (m *Metrics) Inc(name string, delta uint64) {
	m.mu.Lock()
	if m.counters == nil {
		m.counters = map[string]uint64{}
	}
	m.counters[name] += delta
	m.mu.Unlock()
}

// Handler returns an HTTP handler that serves the counters in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		m.mu.RLock()
		names := make([]string, 0, len(m.counters))
		for k := range m.counters {
			names = append(names, k)
		}
		sort.Strings(names)
		for _, k := range names {
			fmt.Fprintf(w, "%s %d\n", k, m.counters[k])
		}
		m.mu.RUnlock()
	})
}
