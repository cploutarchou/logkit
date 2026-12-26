package logkit

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// defaultCloseTimeout is how long Close waits for queued entries to be written or delivered.
const defaultCloseTimeout = 5 * time.Second

// pause waits for d, or until ctx ends. It reports whether the whole time passed.
func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// waitAtMost reports whether wg is done within limit.
func waitAtMost(wg *sync.WaitGroup, limit time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(limit):
		return false
	}
}

// closer runs a Close function once. Other calls wait for it, but only until the first one has
// used up its time. A handler that calls Close would otherwise wait for itself.
type closer struct {
	mu       sync.Mutex
	done     chan struct{} // nil until Close is called
	deadline time.Time
}

func (c *closer) run(limit time.Duration, closeFunc func()) {
	c.mu.Lock()
	first := c.done == nil
	if first {
		c.done, c.deadline = make(chan struct{}), time.Now().Add(limit)
	}
	done, deadline := c.done, c.deadline
	c.mu.Unlock()
	if !first {
		select {
		case <-done:
		case <-time.After(time.Until(deadline)):
		}
		return
	}
	defer close(done)
	closeFunc()
}

// called reports whether Close has been called.
func (c *closer) called() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.done != nil
}

// handlers keeps a hook's OnError and OnDrop functions from causing trouble.
type handlers struct {
	busy  sync.Map    // goroutines that are in queueFull now
	muted atomic.Bool // set when Close returns, so that OnError isn't called after that
}

// queueFull reports an entry that was dropped because the queue is full.
func (h *handlers) queueFull(e *Entry, err error, onDrop func(*Entry), onError func(error)) {
	if onDrop == nil && onError == nil {
		return
	}
	// A handler that logs to the same hook leads back here, because the queue is still full.
	// Without this check, that would go on until the program runs out of stack.
	id := goroutineID()
	if _, nested := h.busy.LoadOrStore(id, nil); nested {
		return
	}
	defer h.busy.Delete(id)
	if onDrop != nil {
		onDrop(e)
	}
	if onError != nil {
		onError(err)
	}
}

// goroutineID returns the number of the current goroutine. Go only shows it in stack traces,
// which start with "goroutine 1 [running]:".
func goroutineID() string {
	buf := make([]byte, 64)
	buf = buf[:runtime.Stack(buf, false)]
	id, _, _ := strings.Cut(strings.TrimPrefix(string(buf), "goroutine "), " ")
	return id
}

func toString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []byte:
		return string(t)
	default:
		return fmt.Sprint(v)
	}
}
