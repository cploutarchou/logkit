package logkit

import (
	"bytes"
	"context"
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
