package logkit

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRotatingFileHook_RotatesAndCompresses(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "app.log")
	h := NewRotatingFileHook(p, JSONFormatter{})
	h.MaxSizeMB = 1 // 1 MB
	// write entries with a big message to exceed 1MB
	ctx := context.Background()
	msg := strings.Repeat("x", 200*1024) // 200KB
	for i := 0; i < 8; i++ {             // ~1.6MB total
		if err := h.Fire(ctx, &Entry{Level: Info, Message: msg}); err != nil {
			t.Fatalf("fire: %v", err)
		}
	}
	_ = h.Close()
	// After rotation, the current file should exist and at least one .gz backup may exist
	if _, err := os.Stat(p); err != nil {
		t.Fatalf("current log missing: %v", err)
	}
	// Check for any gz files
	matches, _ := filepath.Glob(filepath.Join(dir, filepath.Base(p)+".*.log.gz"))
	if len(matches) == 0 {
		t.Fatalf("expected at least one rotated compressed file, got 0")
	}
}
