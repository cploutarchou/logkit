package logkit

import (
	"context"
	"sync/atomic"
	"testing"
)

type countHook struct{ n *uint64 }

func (h countHook) Fire(_ context.Context, _ *Entry) error { atomic.AddUint64(h.n, 1); return nil }

func TestFilterHook_LevelFilter(t *testing.T) {
	var n uint64
	fh := FilterHook{Next: countHook{&n}, Filter: LevelFilter{Min: Warn}}
	_ = fh.Fire(context.Background(), &Entry{Level: Info}) // dropped
	_ = fh.Fire(context.Background(), &Entry{Level: Warn}) // kept
	if atomic.LoadUint64(&n) != 1 {
		t.Fatalf("expected 1 pass, got %d", n)
	}
}

func TestFilterHook_Sampler(t *testing.T) {
	var n uint64
	// Rate 1 should let everything through
	fh := FilterHook{Next: countHook{&n}, Sampler: ProbabilisticSampler{Rate: 1}}
	for i := 0; i < 10; i++ {
		_ = fh.Fire(context.Background(), &Entry{Level: Debug})
	}
	if atomic.LoadUint64(&n) != 10 {
		t.Fatalf("expected 10 pass, got %d", n)
	}
}
