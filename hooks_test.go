package logkit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestConsoleHook_Writes(t *testing.T) {
	buf := &bytes.Buffer{}
	h := NewConsoleHook(JSONFormatter{}).WithWriter(buf)
	e := &Entry{Level: Info, Message: "hi", Fields: Fields{"k": "v"}}
	if err := h.Fire(context.Background(), e); err != nil {
		t.Fatalf("console fire error: %v", err)
	}
	if buf.Len() == 0 {
		t.Fatalf("expected some output written")
	}
}

func TestMultiHook_FirstErrorReturned(t *testing.T) {
	var called2 bool
	h1 := HookFunc(func(_ context.Context, _ *Entry) error { return errors.New("boom1") })
	h2 := HookFunc(func(_ context.Context, _ *Entry) error { called2 = true; return errors.New("boom2") })
	mh := NewMultiHook(h1, h2)
	err := mh.Fire(context.Background(), &Entry{Level: Error})
	if err == nil || err.Error() != "boom1" {
		t.Fatalf("expected first error, got %v", err)
	}
	if !called2 {
		t.Fatalf("expected second hook to be called as well")
	}
}

func TestConsoleHook_JSON_OneEntryPerLine(t *testing.T) {
	buf := &bytes.Buffer{}
	h := NewConsoleHook(JSONFormatter{}).WithWriter(buf)
	for _, msg := range []string{"one", "two"} {
		if err := h.Fire(context.Background(), &Entry{Message: msg}); err != nil {
			t.Fatal(err)
		}
	}
	lines := bytes.Split(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), []byte("\n"))
	if len(lines) != 2 || !json.Valid(lines[0]) || !json.Valid(lines[1]) {
		t.Fatalf("want one JSON entry per line, got %q", buf.String())
	}
}

func TestBuilder_Formatter(t *testing.T) {
	buf := &bytes.Buffer{}
	log := func(hookFormatter Formatter) []byte {
		buf.Reset()
		hook := NewConsoleHook(hookFormatter).WithWriter(buf)
		New().Formatter(JSONFormatter{}).Hook(NewMultiHook(hook)).Build().Info(context.Background(), "x", nil)
		return buf.Bytes()
	}
	if out := log(nil); !json.Valid(out) {
		t.Errorf("a hook without a formatter should use the logger's, got %q", out)
	}
	if out := log(NewTextFormatter()); json.Valid(out) {
		t.Errorf("a hook's own formatter should win, got %q", out)
	}
}
