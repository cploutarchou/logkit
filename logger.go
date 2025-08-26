package logkit

import (
	"context"
	"runtime"
	"sync"
	"time"
)

// Logger is the main logging type.
type Logger struct {
	minLevel  Level
	formatter Formatter
	hook      Hook

	asyncCh chan *Entry
	workers int
	stopCh  chan struct{}
	stopped chan struct{}

	metrics *Metrics
	agg     *Aggregator

	mu sync.RWMutex
}

// Builder builds the Logger with the available options.
type Builder struct {
	minLevel  Level
	formatter Formatter
	hook      Hook
	async     bool
	queueSize int
	workers   int
	metrics   *Metrics
	agg       *Aggregator
}

func New() *Builder {
	return &Builder{minLevel: Info, formatter: NewTextFormatter(), queueSize: 1024, workers: runtime.NumCPU()}
}

func (b *Builder) Level(l Level) *Builder         { b.minLevel = l; return b }
func (b *Builder) Formatter(f Formatter) *Builder { b.formatter = f; return b }
func (b *Builder) Hook(h Hook) *Builder           { b.hook = h; return b }
func (b *Builder) Async(queueSize, workers int) *Builder {
	b.async = true
	b.queueSize = queueSize
	b.workers = workers
	return b
}
func (b *Builder) Metrics(m *Metrics) *Builder       { b.metrics = m; return b }
func (b *Builder) Aggregator(a *Aggregator) *Builder { b.agg = a; return b }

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
		l.asyncCh = make(chan *Entry, size)
		l.workers = workers
		l.stopCh = make(chan struct{})
		l.stopped = make(chan struct{})
		l.startWorkers()
	}
	return l
}

func (l *Logger) startWorkers() {
	var wg sync.WaitGroup
	wg.Add(l.workers)
	for i := 0; i < l.workers; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case e := <-l.asyncCh:
					if e == nil {
						continue
					}
					_ = l.dispatch(e)
				case <-l.stopCh:
					return
				}
			}
		}()
	}
	go func() { wg.Wait(); close(l.stopped) }()
}

// Close gracefully stops the async workers.
func (l *Logger) Close() {
	if l.stopCh != nil {
		close(l.stopCh)
		<-l.stopped
	}
}

// WithFields returns a copy logger that will always include provided fields.
func (l *Logger) WithFields(f Fields) *Logger {
	cp := *l
	// wrap hook to inject fields
	baseHook := l.hook
	cp.hook = HookFunc(func(ctx context.Context, e *Entry) error {
		if e.Fields == nil {
			e.Fields = Fields{}
		}
		for k, v := range f {
			if _, exists := e.Fields[k]; !exists {
				e.Fields[k] = v
			}
		}
		return baseHook.Fire(ctx, e)
	})
	return &cp
}

// Log emits a log entry synchronously.
func (l *Logger) Log(ctx context.Context, level Level, message string, fields Fields) error {
	if level < l.minLevel {
		return nil
	}
	e := &Entry{Time: time.Now(), Level: level, Message: message, Fields: fields.Clone(), Context: ctx}
	// Enrich with trace/span IDs if present in context via fields (simple heuristic)
	if e.Fields != nil {
		if v, ok := e.Fields["trace_id"]; ok {
			e.TraceID = toString(v)
		}
		if v, ok := e.Fields["span_id"]; ok {
			e.SpanID = toString(v)
		}
	}
	l.agg.Observe(e)
	if l.asyncCh != nil {
		select {
		case l.asyncCh <- e:
		default:
			// drop if queue full to keep non-blocking
			l.metrics.Inc("loggix_dropped", 1)
		}
		return nil
	}
	return l.dispatch(e)
}

// LogAsync pushes a log entry to async queue, returns immediately.
func (l *Logger) LogAsync(ctx context.Context, level Level, message string, fields Fields) {
	_ = l.Log(ctx, level, message, fields)
}

func (l *Logger) dispatch(e *Entry) error {
	if l.hook == nil {
		return nil
	}
	if l.formatter != nil {
		// If the primary hook is a console/file hook, they will format themselves.
		// For hooks that expect raw payload (Kafka/ES/OTEL), they embed their own formatter.
		// Nothing to do here; just let the hook handle the entry.
		_ = l.formatter // keep field used to show configured but not used directly here
	}
	err := l.hook.Fire(e.Context, e)
	if err != nil {
		l.metrics.Inc("loggix_errors", 1)
	} else {
		l.metrics.Inc("loggix_emitted", 1)
	}
	return err
}

func (l *Logger) Trace(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Trace, msg, f) }
func (l *Logger) Debug(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Debug, msg, f) }
func (l *Logger) Info(ctx context.Context, msg string, f Fields)  { _ = l.Log(ctx, Info, msg, f) }
func (l *Logger) Warn(ctx context.Context, msg string, f Fields)  { _ = l.Log(ctx, Warn, msg, f) }
func (l *Logger) Error(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Error, msg, f) }
func (l *Logger) Fatal(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Fatal, msg, f) }
func (l *Logger) Panic(ctx context.Context, msg string, f Fields) { _ = l.Log(ctx, Panic, msg, f) }
