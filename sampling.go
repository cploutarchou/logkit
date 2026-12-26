package logkit

import (
	"context"
	"math/rand"
)

// Sampler decides whether to log an entry.
type Sampler interface {
	Sample(e *Entry) bool
}

// ProbabilisticSampler samples based on a rate in [0,1].
type ProbabilisticSampler struct{ Rate float64 }

// Sample picks entries at random. A Rate of 0.1 keeps about one in ten.
func (p ProbabilisticSampler) Sample(_ *Entry) bool {
	if p.Rate >= 1 {
		return true
	}
	if p.Rate <= 0 {
		return false
	}
	return rand.Float64() < p.Rate
}

// Filter allows custom level-based or field-based filtering.
type Filter interface {
	Allow(e *Entry) bool
}

// LevelFilter filters out entries below a minimum level.
type LevelFilter struct{ Min Level }

// Allow reports whether the entry is at or above Min.
func (f LevelFilter) Allow(e *Entry) bool { return e.Level >= f.Min }

// FilterHook wraps another hook and applies sampling/filtering before firing.
type FilterHook struct {
	Next    Hook
	Sampler Sampler
	Filter  Filter
}

// Fire passes the entry to Next if both Filter and Sampler let it through.
func (fh FilterHook) Fire(ctx context.Context, e *Entry) error {
	if fh.Filter != nil && !fh.Filter.Allow(e) {
		return nil
	}
	if fh.Sampler != nil && !fh.Sampler.Sample(e) {
		return nil
	}
	if fh.Next == nil {
		return nil
	}
	return fh.Next.Fire(ctx, e)
}
