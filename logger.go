package logkit

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"time"
)

// Logger is the main logging type.
type Logger struct {
	minLevel  Level
	formatter Formatter
	hook      Hook
	fields    Fields // added to every entry, see WithFields

	async *asyncWorkers // nil unless Async is enabled; shared with loggers made by WithFields

	metrics *Metrics
	agg     *Aggregator
}

// asyncWorkers passes queued entries to the hook in the background.
type asyncWorkers struct {
	queue   *queue[*Entry]
	running sync.WaitGroup
	ctx     context.Context // ends when Close gives up
	cancel  context.CancelFunc
	limit   time.Duration // how long Close waits
	closing closer
}

// asyncContext is the context of a queued entry. It has the values of the caller's context,
// but doesn't end with it: the caller may be done before a worker gets to the entry, which
// still has to be written then. It ends when Close gives up.
type asyncContext struct {
	context.Context
	caller context.Context
}

func (c asyncContext) Value(key any) any {
	if v := c.caller.Value(key); v != nil {
		return v
	}
	return c.Context.Value(key)
}

// Builder builds the Logger with the available options.
type Builder struct {
	minLevel  Level
	formatter Formatter
	hook      Hook
	async     bool
	queueSize int
	workers   int
	limit     time.Duration
	metrics   *Metrics
	agg       *Aggregator
}

// New returns a Builder for a logger that discards entries below Info and isn't async. Set at
// least a Hook, because a logger without one doesn't write anything.
func New() *Builder {
	return &Builder{minLevel: Info, formatter: NewTextFormatter(), queueSize: 1024, workers: runtime.NumCPU()}
}

// Level sets the minimum level. Entries below it are discarded. The default is Info.
func (b *Builder) Level(l Level) *Builder { b.minLevel = l; return b }

// Formatter sets the format for console and file hooks that were created without one.
func (b *Builder) Formatter(f Formatter) *Builder { b.formatter = f; return b }

// Hook sets where entries go. A logger has one hook, so calling this again replaces it. Use
// NewMultiHook for several.
func (b *Builder) Hook(h Hook) *Builder { b.hook = h; return b }

// Async makes log calls return without waiting for the hook. Up to queueSize entries wait for
// the given number of workers, and further ones are dropped and counted in logkit_dropped.
// Values of 0 or less mean 1024 entries and one worker per CPU. Call Logger.Close at the end
// to write what is still queued.
func (b *Builder) Async(queueSize, workers int) *Builder {
	b.async = true
	b.queueSize = queueSize
	b.workers = workers
	return b
}

// CloseTimeout limits how long Close waits for queued entries in async mode (default 5s).
func (b *Builder) CloseTimeout(limit time.Duration) *Builder { b.limit = limit; return b }

// Metrics sets the counters to use, for example to share them between loggers or to serve them
// with Metrics.Handler.
func (b *Builder) Metrics(m *Metrics) *Builder { b.metrics = m; return b }

// Aggregator sets where entries are counted by level and field name.
func (b *Builder) Aggregator(a *Aggregator) *Builder { b.agg = a; return b }

// Build returns the logger. If Async is set, it also starts the workers.
func (b *Builder) Build() *Logger {
	l := &Logger{
		minLevel:  b.minLevel,
		formatter: b.formatter,
		hook:      b.hook,
		metrics:   b.metrics,
		agg:       b.agg,
	}
	if l.metrics == nil {
		l.metrics = NewMetrics()
	}
	if l.agg == nil {
		l.agg = NewAggregator()
	}
	if b.async {
		size := b.queueSize
		if size <= 0 {
			size = 1024
		}
		workers := b.workers
		if workers <= 0 {
			workers = runtime.NumCPU()
		}
		l.async = &asyncWorkers{queue: newQueue[*Entry](size), limit: b.limit}
		if l.async.limit <= 0 {
			l.async.limit = defaultCloseTimeout
		}
		l.async.ctx, l.async.cancel = context.WithCancel(context.Background())
		l.startWorkers(workers)
	}
	return l
}

func (l *Logger) startWorkers(n int) {
	l.async.running.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer l.async.running.Done()
			for e := range l.async.queue.items {
				l.dispatchQueued(e)
			}
		}()
	}
}

// dispatchQueued is dispatch for a worker. If the hook panics, the code that logged the entry
// can't recover from that, so it is printed here and doesn't end the program.
func (l *Logger) dispatchQueued(e *Entry) {
	defer func() {
		if r := recover(); r != nil {
			l.metrics.Inc("logkit_errors", 1)
			fmt.Fprintf(os.Stderr, "logkit: panic while writing an entry: %v\n%s", r, debug.Stack())
		}
	}()
	_ = l.dispatch(e)
}

// Close writes the entries that are still queued, then stops the async workers. If that takes
// longer than the Builder's CloseTimeout, it gives up. Entries that are still queued then, or
// logged later, are dropped and counted in logkit_dropped.
// It is safe to call more than once, and does nothing if the logger isn't async.
func (l *Logger) Close() {
	a := l.async
	if a == nil {
		return
	}
	a.closing.run(a.limit, func() {
		a.queue.close()
		if waitAtMost(&a.running, a.limit) {
			return
		}
		a.cancel() // for hooks that are waiting for something and respect their context
		for range a.queue.items {
			l.metrics.Inc("logkit_dropped", 1)
		}
	})
}

// WithFields returns a logger that adds f to every entry. Fields passed to a log call
// replace shared fields with the same name. Both loggers use the same hook, workers and
// counters, so closing one also closes the other.
func (l *Logger) WithFields(f Fields) *Logger {
	child := *l
	child.fields = l.addShared(f)
	return &child
}

// addShared returns a new set of the logger's shared fields and f, where f wins.
func (l *Logger) addShared(f Fields) Fields {
	all := l.fields.Clone()
	for k, v := range f {
		all[k] = v
	}
	return all
}

// Log writes an entry and returns the hook's error. In async mode it only queues the
// entry, so it returns right away without an error.
func (l *Logger) Log(ctx context.Context, level Level, message string, fields Fields) error {
	if level < l.minLevel {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	fields = l.addShared(fields)
	if l.async != nil {
		ctx = asyncContext{Context: l.async.ctx, caller: context.WithoutCancel(ctx)}
		for name, v := range fields {
			fields[name] = snapshot(v)
		}
	}
	e := &Entry{Time: time.Now(), Level: level, Message: message, Fields: fields, Context: ctx, formatter: l.formatter}
	// Enrich with trace/span IDs if present in fields (simple heuristic)
	if v := e.Fields["trace_id"]; v != nil {
		e.TraceID = toString(v)
	}
	if v := e.Fields["span_id"]; v != nil {
		e.SpanID = toString(v)
	}
	l.agg.Observe(e)
	if l.async != nil {
		if err := l.async.queue.add(e); err != nil {
			// full or closed: drop the entry to stay non-blocking
			l.metrics.Inc("logkit_dropped", 1)
		}
		return nil
	}
	return l.dispatch(e)
}

// LogAsync is Log without the returned error. It only returns before the entry is
// written if the logger is async.
func (l *Logger) LogAsync(ctx context.Context, level Level, message string, fields Fields) {
	_ = l.Log(ctx, level, message, fields)
}

func (l *Logger) dispatch(e *Entry) error {
	if l.hook == nil {
		return nil
	}
	err := l.hook.Fire(e.Context, e)
	if err != nil {
		l.metrics.Inc("logkit_errors", 1)
	} else {
		l.metrics.Inc("logkit_emitted", 1)
	}
	return err
}

// Trace logs at the Trace level. Like the methods for the other levels, it discards the hook's
// error. Use Log to get it.
func (l *Logger) Trace(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Trace, msg, f) }

// Debug logs at the Debug level.
func (l *Logger) Debug(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Debug, msg, f) }

// Info logs at the Info level.
func (l *Logger) Info(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Info, msg, f) }

// Warn logs at the Warn level.
func (l *Logger) Warn(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Warn, msg, f) }

// Error logs at the Error level.
func (l *Logger) Error(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Error, msg, f) }

// Fatal logs at the Fatal level. It does not exit the program.
func (l *Logger) Fatal(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Fatal, msg, f) }

// Panic logs at the Panic level. It does not panic.
func (l *Logger) Panic(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Panic, msg, f) }
