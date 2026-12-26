package logkit

import (
	"errors"
	"sync"
)

var (
	errQueueFull   = errors.New("queue is full")
	errQueueClosed = errors.New("queue is closed")
)

// queue is a bounded channel that can be closed while other goroutines still add to it.
// Sending on a plain channel after it is closed would panic.
type queue[T any] struct {
	items chan T        // read from here; it ends once the queue is closed and empty
	done  chan struct{} // closed as soon as the queue is closed

	mu     sync.RWMutex // read-locked while adding, so close waits for add to finish
	closed bool
}

func newQueue[T any](size int) *queue[T] {
	return &queue[T]{items: make(chan T, size), done: make(chan struct{})}
}

// add never blocks. It returns errQueueFull or errQueueClosed if it can't take the item.
func (q *queue[T]) add(item T) error {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return errQueueClosed
	}
	select {
	case q.items <- item:
		return nil
	default:
		return errQueueFull
	}
}

// close makes the queue refuse new items. The ones already in it can still be read.
func (q *queue[T]) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.items)
		close(q.done)
	}
}
