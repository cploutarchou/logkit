package logkit

import (
	"errors"
	"sync"
	"testing"
)

func TestQueue_FullAndClosed(t *testing.T) {
	q := newQueue[int](1)
	if err := q.add(1); err != nil {
		t.Fatal(err)
	}
	if err := q.add(2); !errors.Is(err, errQueueFull) {
		t.Errorf("adding to a full queue: %v", err)
	}
	q.close()
	q.close() // closing again is harmless
	if err := q.add(3); !errors.Is(err, errQueueClosed) {
		t.Errorf("adding to a closed queue: %v", err)
	}
	var got []int
	for item := range q.items {
		got = append(got, item)
	}
	if len(got) != 1 || got[0] != 1 {
		t.Errorf("a closed queue should still hand out its items, got %v", got)
	}
}

func TestQueue_CloseWhileAdding(t *testing.T) {
	for run := 0; run < 100; run++ {
		q := newQueue[int](1000)
		var added sync.Map
		var wg sync.WaitGroup
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if q.add(i) == nil {
					added.Store(i, true)
				}
			}()
		}
		q.close()
		wg.Wait()
		for item := range q.items {
			added.Delete(item)
		}
		added.Range(func(item, _ any) bool {
			t.Fatalf("item %v was accepted but never handed out", item)
			return false
		})
	}
}
