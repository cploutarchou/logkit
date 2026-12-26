package logkit

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
)

// Hook defines a processing step for log entries.
type Hook interface {
	Fire(ctx context.Context, e *Entry) error
}

// HookFunc is an adapter to allow the use of ordinary functions as hooks.
type HookFunc func(ctx context.Context, e *Entry) error

// Fire calls h.
func (h HookFunc) Fire(ctx context.Context, e *Entry) error { return h(ctx, e) }

// MultiHook allows multiple hooks to run for each entry.
type MultiHook struct {
	hooks []Hook
}

// NewMultiHook returns a hook that passes each entry to all the given hooks, in order.
func NewMultiHook(h ...Hook) *MultiHook { return &MultiHook{hooks: append([]Hook{}, h...)} }

// Fire calls every hook, even if one fails, and returns the first error.
func (m *MultiHook) Fire(ctx context.Context, e *Entry) error {
	var firstErr error
	for _, h := range m.hooks {
		if err := h.Fire(ctx, e); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ConsoleHook writes formatted logs to an io.Writer (default: os.Stdout), one per line.
type ConsoleHook struct {
	w         io.Writer
	formatter Formatter
	mu        sync.Mutex // serialize writes for clean lines
}

// NewConsoleHook writes to os.Stdout. If formatter is nil, the hook uses the logger's
// formatter (see Builder.Formatter).
func NewConsoleHook(formatter Formatter) *ConsoleHook {
	return &ConsoleHook{w: os.Stdout, formatter: formatter}
}

// WithWriter makes the hook write to w instead of os.Stdout. Call it before logging starts.
func (c *ConsoleHook) WithWriter(w io.Writer) *ConsoleHook { c.w = w; return c }

// Fire writes the entry as one line. It is safe for concurrent use.
func (c *ConsoleHook) Fire(_ context.Context, e *Entry) error {
	if c.w == nil {
		return errors.New("console hook not properly configured")
	}
	b, err := formatLine(c.formatter, e)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err = c.w.Write(b)
	return err
}
