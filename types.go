package logkit

import (
	"context"
	"time"
)

// Fields are structured key-value pairs for logs.
type Fields map[string]any

// Entry represents a log entry.
type Entry struct {
	Time    time.Time
	Level   Level
	Message string
	Fields  Fields
	Caller  string
	TraceID string // optional: for telemetry correlation
	SpanID  string // optional: for telemetry correlation
	Context context.Context

	formatter Formatter // the logger's formatter, for hooks that were created without one
}

// Clone makes a shallow copy of fields to avoid mutation.
func (f Fields) Clone() Fields {
	if f == nil {
		return Fields{}
	}
	out := make(Fields, len(f))
	for k, v := range f {
		out[k] = v
	}
	return out
}
