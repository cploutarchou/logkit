package logkit

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// RotatingFileHook writes logs to a file and rotates/compresses old logs.
type RotatingFileHook struct {
	Path       string
	MaxSizeMB  int64 // rotate when a file exceeds this size
	MaxBackups int   // number of compressed backups to keep
	formatter  Formatter

	mu   sync.Mutex
	file *os.File
}

func NewRotatingFileHook(path string, formatter Formatter) *RotatingFileHook {
	if formatter == nil {
		formatter = NewTextFormatter()
	}
	return &RotatingFileHook{Path: path, MaxSizeMB: 10, MaxBackups: 7, formatter: formatter}
}

func (h *RotatingFileHook) ensureFile() error {
	if h.Path == "" {
		return errors.New("file path is empty")
	}
	if h.file != nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(h.Path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(h.Path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	h.file = f
	return nil
}

func (h *RotatingFileHook) rotateIfNeeded() error {
	if h.file == nil {
		return h.ensureFile()
	}
	info, err := h.file.Stat()
	if err != nil {
		return err
	}
	limit := h.MaxSizeMB * 1024 * 1024
	if limit <= 0 {
		return nil
	}
	if info.Size() < limit {
		return nil
	}
	// rotate: close current, rename with timestamp, compress, reopen
	_ = h.file.Close()
	h.file = nil
	rotatedName := fmt.Sprintf("%s.%s.log", h.Path, time.Now().Format("20060102-150405"))
	if err := os.Rename(h.Path, rotatedName); err != nil {
		return err
	}
	if err := compressGzip(rotatedName, rotatedName+".gz"); err == nil {
		_ = os.Remove(rotatedName)
	}
	// remove old backups
	h.cleanupBackups()
	return h.ensureFile()
}

func (h *RotatingFileHook) cleanupBackups() {
	if h.MaxBackups <= 0 {
		return
	}
	dir := filepath.Dir(h.Path)
	pattern := filepath.Base(h.Path) + ".*.log.gz"
	matches, _ := filepath.Glob(filepath.Join(dir, pattern))
	if len(matches) <= h.MaxBackups {
		return
	}
	// sort by mod time ascending to remove the oldest first
	type fi struct {
		path string
		mod  time.Time
	}
	list := make([]fi, 0, len(matches))
	for _, p := range matches {
		if st, err := os.Stat(p); err == nil {
			list = append(list, fi{path: p, mod: st.ModTime()})
		}
	}
	for i := 0; len(list) > h.MaxBackups && i < len(list); i++ {
		oldestIdx := i
		for j := i + 1; j < len(list); j++ {
			if list[j].mod.Before(list[oldestIdx].mod) {
				oldestIdx = j
			}
		}
		_ = os.Remove(list[oldestIdx].path)
		list = append(list[:oldestIdx], list[oldestIdx+1:]...)
	}
}

func compressGzip(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()
	gz := gzip.NewWriter(out)
	defer gz.Close()
	_, err = io.Copy(gz, in)
	return err
}

func (h *RotatingFileHook) Fire(_ context.Context, e *Entry) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.ensureFile(); err != nil {
		return err
	}
	if err := h.rotateIfNeeded(); err != nil {
		return err
	}
	b, err := h.formatter.Format(e)
	if err != nil {
		return err
	}
	_, err = h.file.Write(b)
	return err
}

// Close releases any open file handle. Safe to call multiple times.
func (h *RotatingFileHook) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.file != nil {
		err := h.file.Close()
		h.file = nil
		return err
	}
	return nil
}
