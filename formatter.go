package logkit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Formatter converts an Entry into bytes for output.
type Formatter interface {
	Format(e *Entry) ([]byte, error)
	ContentType() string
}

// TextFormatter is a simple human-readable formatter with optional color.
type TextFormatter struct {
	TimeLayout string
	Color      bool
}

func NewTextFormatter() *TextFormatter {
	return &TextFormatter{TimeLayout: time.RFC3339Nano, Color: true}
}

func (f *TextFormatter) ContentType() string { return "text/plain" }

func (f *TextFormatter) Format(e *Entry) ([]byte, error) {
	var b bytes.Buffer
	ts := e.Time.Format(f.TimeLayout)
	lvl := e.Level.String()
	if f.Color {
		lvl = colorForLevel(e.Level, lvl)
	}
	b.WriteString(ts)
	b.WriteString(" ")
	b.WriteString(lvl)
	if e.Caller != "" {
		b.WriteString(" [")
		b.WriteString(e.Caller)
		b.WriteString("]")
	}
	if e.TraceID != "" {
		b.WriteString(" trace=")
		b.WriteString(e.TraceID)
	}
	if e.SpanID != "" {
		b.WriteString(" span=")
		b.WriteString(e.SpanID)
	}
	if e.Message != "" {
		b.WriteString(" ")
		b.WriteString(e.Message)
	}
	if len(e.Fields) > 0 {
		// sort keys for stable output
		keys := make([]string, 0, len(e.Fields))
		for k := range e.Fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteString(" | ")
		for i, k := range keys {
			if i > 0 {
				b.WriteString(" ")
			}
			b.WriteString(k)
			b.WriteString("=")
			b.WriteString(fmt.Sprint(e.Fields[k]))
		}
	}
	b.WriteByte('\n')
	return b.Bytes(), nil
}

// JSONFormatter outputs entries as JSON lines.
type JSONFormatter struct{}

// NewJSONFormatter returns a new JSONFormatter.
func NewJSONFormatter() *JSONFormatter {
	return &JSONFormatter{}
}

func (j JSONFormatter) ContentType() string { return "application/json" }

func (j JSONFormatter) Format(e *Entry) ([]byte, error) {
	m := map[string]any{
		"ts":      e.Time.Format(time.RFC3339Nano),
		"level":   strings.ToLower(e.Level.String()),
		"message": e.Message,
	}
	if len(e.Fields) > 0 {
		m["fields"] = e.Fields
	}
	if e.Caller != "" {
		m["caller"] = e.Caller
	}
	if e.TraceID != "" {
		m["trace_id"] = e.TraceID
	}
	if e.SpanID != "" {
		m["span_id"] = e.SpanID
	}
	return json.Marshal(m)
}

func colorForLevel(l Level, s string) string {
	// Colors: TRACE gray, DEBUG cyan, INFO green, WARN yellow, ERROR red, FATAL magenta, PANIC bright red
	switch l {
	case Trace:
		return "\x1b[90m" + s + "\x1b[0m"
	case Debug:
		return "\x1b[36m" + s + "\x1b[0m"
	case Info:
		return "\x1b[32m" + s + "\x1b[0m"
	case Warn:
		return "\x1b[33m" + s + "\x1b[0m"
	case Error:
		return "\x1b[31m" + s + "\x1b[0m"
	case Fatal:
		return "\x1b[35m" + s + "\x1b[0m"
	case Panic:
		return "\x1b[91m" + s + "\x1b[0m"
	default:
		return s
	}
}
