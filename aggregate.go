package logkit

import "sync"

// Aggregator keeps simple analytics on logs.
type Aggregator struct {
	mu          sync.RWMutex
	levelCounts map[Level]uint64
	keyCounts   map[string]uint64 // counts of field keys occurrence
}

func NewAggregator() *Aggregator {
	return &Aggregator{
		levelCounts: map[Level]uint64{},
		keyCounts:   map[string]uint64{},
	}
}

func (a *Aggregator) Observe(e *Entry) {
	a.mu.Lock()
	if a.levelCounts == nil {
		a.levelCounts, a.keyCounts = map[Level]uint64{}, map[string]uint64{}
	}
	a.levelCounts[e.Level]++
	for k := range e.Fields {
		a.keyCounts[k]++
	}
	a.mu.Unlock()
}

func (a *Aggregator) Snapshot() (map[Level]uint64, map[string]uint64) {
	a.mu.RLock()
	lc := make(map[Level]uint64, len(a.levelCounts))
	kc := make(map[string]uint64, len(a.keyCounts))
	for k, v := range a.levelCounts {
		lc[k] = v
	}
	for k, v := range a.keyCounts {
		kc[k] = v
	}
	a.mu.RUnlock()
	return lc, kc
}
