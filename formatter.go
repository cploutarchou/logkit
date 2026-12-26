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

// formatLine formats e for an output that holds one entry per line. It uses the logger's
// formatter if f is nil, and adds the line break if the formatter leaves it out.
func formatLine(f Formatter, e *Entry) ([]byte, error) {
	if f == nil {
		f = e.formatter
	}
	if f == nil { // the entry didn't come from a Logger
		f = NewTextFormatter()
	}
	b, err := f.Format(e)
	if err != nil || len(b) == 0 || b[len(b)-1] == '\n' {
		return b, err
	}
	return append(b[:len(b):len(b)], '\n'), nil // copies b, which may belong to the formatter
}

// orJSON returns f, or JSONFormatter if f is nil.
func orJSON(f Formatter) Formatter {
	if f == nil {
		return JSONFormatter{}
	}
	return f
}

// lineBreaks escapes line breaks. Otherwise a message or field from outside could contain
// something that looks like another entry.
var lineBreaks = strings.NewReplacer("\n", `\n`, "\r", `\r`)

// TextFormatter is a simple human-readable formatter with optional color. It writes one line
// per entry, so line breaks in the entry are escaped.
type TextFormatter struct {
	TimeLayout string
	Color      bool
}

// NewTextFormatter returns a TextFormatter with RFC 3339 times and a colored level.
func NewTextFormatter() *TextFormatter {
	return &TextFormatter{TimeLayout: time.RFC3339Nano, Color: true}
}

// ContentType returns text/plain.
func (f *TextFormatter) ContentType() string { return "text/plain" }

// Format returns the entry as one line: time, level, message, and the fields sorted by name.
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
	if bytes.ContainsAny(b.Bytes(), "\r\n") {
		return append([]byte(lineBreaks.Replace(b.String())), '\n'), nil
	}
	b.WriteByte('\n')
	return b.Bytes(), nil
}

// JSONFormatter outputs an entry as a JSON object, without a line break after it.
// The console and file hooks add one.
type JSONFormatter struct{}

// NewJSONFormatter returns a new JSONFormatter.
func NewJSONFormatter() *JSONFormatter {
	return &JSONFormatter{}
}

// ContentType returns application/json.
func (j JSONFormatter) ContentType() string { return "application/json" }

// Format returns the entry as a JSON object. Errors in fields are written as their message.
func (j JSONFormatter) Format(e *Entry) ([]byte, error) {
	m := map[string]any{
		"ts":      e.Time.Format(time.RFC3339Nano),
		"level":   strings.ToLower(e.Level.String()),
		"message": e.Message,
	}
	if len(e.Fields) > 0 {
		m["fields"] = jsonFields(e.Fields)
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

// jsonFields replaces errors with their message. encoding/json writes most of them as {}.
func jsonFields(f Fields) Fields {
	var out Fields // a copy of f, made only if something has to change
	for k, v := range f {
		var text any
		switch v := v.(type) {
		case json.Marshaler:
			continue
		case error:
			text = toString(v)
		case []error:
			texts := make([]any, len(v))
			for i, err := range v {
				if err != nil {
					texts[i] = toString(err)
				}
			}
			text = texts
		default:
			continue
		}
		if out == nil {
			out = f.Clone()
		}
		out[k] = text
	}
	if out == nil {
		return f
	}
	return out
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
