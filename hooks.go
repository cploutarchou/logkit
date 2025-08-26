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

func (h HookFunc) Fire(ctx context.Context, e *Entry) error { return h(ctx, e) }

// MultiHook allows multiple hooks to run for each entry.
type MultiHook struct {
	hooks []Hook
}

func NewMultiHook(h ...Hook) *MultiHook { return &MultiHook{hooks: append([]Hook{}, h...)} }

func (m *MultiHook) Fire(ctx context.Context, e *Entry) error {
	var firstErr error
	for _, h := range m.hooks {
		if err := h.Fire(ctx, e); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ConsoleHook writes formatted logs to an io.Writer (default: os.Stdout)
type ConsoleHook struct {
	w         io.Writer
	formatter Formatter
	mu        sync.Mutex // serialize writes for clean lines
}

func NewConsoleHook(formatter Formatter) *ConsoleHook {
	if formatter == nil {
		formatter = NewTextFormatter()
	}
	return &ConsoleHook{w: os.Stdout, formatter: formatter}
}

func (c *ConsoleHook) WithWriter(w io.Writer) *ConsoleHook { c.w = w; return c }

func (c *ConsoleHook) Fire(_ context.Context, e *Entry) error {
	if c.w == nil || c.formatter == nil {
		return errors.New("console hook not properly configured")
	}
	b, err := c.formatter.Format(e)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err = c.w.Write(b)
	return err
}
