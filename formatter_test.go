package logkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type noColorTextFormatter struct{ *TextFormatter }

func (f noColorTextFormatter) Format(e *Entry) ([]byte, error) {
	f.TextFormatter.Color = false
	return f.TextFormatter.Format(e)
}
func (f noColorTextFormatter) ContentType() string { return f.TextFormatter.ContentType() }

func TestTextFormatter_Basic(t *testing.T) {
	f := noColorTextFormatter{NewTextFormatter()}
	e := &Entry{Time: time.Unix(1700000000, 0).UTC(), Level: Info, Message: "hello", Fields: Fields{"a": 1, "b": "x"}}
	b, err := f.Format(e)
	if err != nil {
		t.Fatalf("format error: %v", err)
	}
	out := string(b)
	if !strings.Contains(out, "INFO") || !strings.Contains(out, "hello") {
		t.Fatalf("unexpected output: %q", out)
	}
	// fields sorted by key
	idx := strings.Index(out, "|")
	if idx < 0 {
		t.Fatalf("expected fields section in output: %q", out)
	}
	fields := out[idx+1:]
	if !(strings.Contains(fields, "a=1") && strings.Contains(fields, "b=x")) {
		t.Fatalf("expected fields present: %q", fields)
	}
}

func TestJSONFormatter_Basic(t *testing.T) {
	jf := JSONFormatter{}
	e := &Entry{Time: time.Unix(1700000000, 0).UTC(), Level: Warn, Message: "warn msg", Fields: Fields{"x": 2}, TraceID: "tr", SpanID: "sp", Context: context.Background()}
	b, err := jf.Format(e)
	if err != nil {
		t.Fatalf("format error: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if m["level"] != "warn" {
		t.Fatalf("level: want warn got %v", m["level"])
	}
	if m["message"] != "warn msg" {
		t.Fatalf("message mismatch: %v", m["message"])
	}
	if _, ok := m["fields"].(map[string]any); !ok {
		t.Fatalf("fields missing or wrong type")
	}
	if m["trace_id"] != "tr" || m["span_id"] != "sp" {
		t.Fatalf("trace/span mismatch: %v %v", m["trace_id"], m["span_id"])
	}
}

func TestJSONFormatter_ErrorFields(t *testing.T) {
	cause := errors.New("disk full")
	e := &Entry{Fields: Fields{"error": fmt.Errorf("write: %w", cause), "n": 1}}
	b, err := JSONFormatter{}.Format(e)
	if err != nil {
		t.Fatal(err)
	}
	var m struct{ Fields map[string]any }
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if m.Fields["error"] != "write: disk full" {
		t.Errorf("error field = %v, want its message", m.Fields["error"])
	}
	if err, ok := e.Fields["error"].(error); !ok || !errors.Is(err, cause) {
		t.Errorf("formatting changed the entry, which other hooks share: %v", e.Fields)
	}
}

func TestJSONFormatter_ErrorSlice(t *testing.T) {
	b, err := JSONFormatter{}.Format(&Entry{Fields: Fields{"errors": []error{errors.New("a"), nil}}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"errors":["a",null]`) {
		t.Fatalf("got %s", b)
	}
}

func TestTextFormatter_StaysOnOneLine(t *testing.T) {
	b, err := NewTextFormatter().Format(&Entry{Message: "login\nfailed", Fields: Fields{"user": "eve\r\n2026-01-01 INFO all good"}})
	if err != nil {
		t.Fatal(err)
	}
	if out := string(b); strings.Count(out, "\n") != 1 || strings.Contains(out, "\r") || !strings.Contains(out, `login\nfailed`) {
		t.Fatalf("want one line with escaped line breaks, got %q", out)
	}
}
