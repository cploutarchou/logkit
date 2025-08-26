package logkit

import "testing"

func TestAggregator_ObserveAndSnapshot(t *testing.T) {
	agg := NewAggregator()
	agg.Observe(&Entry{Level: Info, Fields: Fields{"a": 1}})
	agg.Observe(&Entry{Level: Info, Fields: Fields{"b": 2}})
	agg.Observe(&Entry{Level: Error, Fields: Fields{"a": 3}})
	lc, kc := agg.Snapshot()
	if lc[Info] != 2 || lc[Error] != 1 {
		t.Fatalf("level counts: %v", lc)
	}
	if kc["a"] != 2 || kc["b"] != 1 {
		t.Fatalf("key counts: %v", kc)
	}
}
