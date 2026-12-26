package logkit

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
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

// loggedLines returns the number of lines in the log file and all of its backups.
func loggedLines(t *testing.T, path string) int {
	t.Helper()
	files, _ := filepath.Glob(path + "*")
	n := 0
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		var r io.Reader = f
		if strings.HasSuffix(name, ".gz") {
			if r, err = gzip.NewReader(f); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		b, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		n += strings.Count(string(b), "\n")
	}
	return n
}

func TestRotatingFileHook_JSON_OneEntryPerLine(t *testing.T) {
	h := NewRotatingFileHook(filepath.Join(t.TempDir(), "app.log"), JSONFormatter{})
	defer h.Close()
	for i := 0; i < 3; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if n := loggedLines(t, h.Path); n != 3 {
		t.Fatalf("3 entries ended up on %d lines", n)
	}
}

func TestRotatingFileHook_FastRotationKeepsEveryBackup(t *testing.T) {
	h := NewRotatingFileHook(filepath.Join(t.TempDir(), "app.log"), nil)
	h.MaxSizeMB, h.MaxBackups = 1, 100
	defer h.Close()
	for i := 0; i < 6; i++ { // every entry fills the file, so this rotates several times a second
		if err := h.Fire(context.Background(), &Entry{Message: strings.Repeat("x", 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	if n := loggedLines(t, h.Path); n != 6 {
		t.Fatalf("only %d of 6 entries survived the rotations", n)
	}
}

func TestRotatingFileHook_RemovesAllExtraBackups(t *testing.T) {
	h := NewRotatingFileHook(filepath.Join(t.TempDir(), "app.log"), nil)
	h.MaxSizeMB, h.MaxBackups = 1, 2
	defer h.Close()
	backup := func(day int) string { return fmt.Sprintf("%s.202601%02d-000000.log.gz", h.Path, day) }
	for day := 1; day <= 6; day++ {
		if err := os.WriteFile(backup(day), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		mod := time.Date(2026, 1, day, 0, 0, 0, 0, time.UTC)
		if err := os.Chtimes(backup(day), mod, mod); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: strings.Repeat("x", 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	left, _ := filepath.Glob(h.Path + ".*.log.gz")
	if len(left) != 2 || left[0] != backup(6) {
		t.Fatalf("want the newest 2 backups, got %v", left)
	}
}

func TestRotatingFileHook_KeepsLoggingWhenRotationFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can rename files in a read-only folder")
	}
	dir := t.TempDir()
	h := NewRotatingFileHook(filepath.Join(dir, "app.log"), nil)
	h.MaxSizeMB = 1
	defer h.Close()
	if err := h.Fire(context.Background(), &Entry{Message: strings.Repeat("x", 1<<20)}); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o755)
	if err := h.Fire(context.Background(), &Entry{Message: "still logged"}); err == nil {
		t.Error("the failed rotation was not reported")
	}
	if n := loggedLines(t, h.Path); n != 2 {
		t.Errorf("only %d of 2 entries were written", n)
	}
}

// fullDisk accepts a number of bytes, then fails like a disk without space.
type fullDisk struct{ free int }

func (d *fullDisk) Write(b []byte) (int, error) {
	if len(b) > d.free {
		return 0, errors.New("no space left on device")
	}
	d.free -= len(b)
	return len(b), nil
}

func TestWriteGzip_ReportsFullDisk(t *testing.T) {
	const header = 10 // written first; short data only follows when the archive is closed
	if err := writeGzip(&fullDisk{free: header}, strings.NewReader("entry\n")); err == nil {
		t.Fatal("no error, so the caller would delete the only good copy of the log")
	}
}

func TestRotatingFileHook_OnlyRemovesItsOwnBackups(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "app[1]") // must not be read as a pattern
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	h := NewRotatingFileHook(filepath.Join(dir, "app"), nil)
	h.MaxSizeMB, h.MaxBackups = 1, 1
	defer h.Close()
	old := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	files := map[string]bool{ // name -> whether it is a backup of this log
		"app.20260101-000000.log.gz":        true,
		"app.20260101-000000.1.log.gz":      true,
		"app.20260101-000000.log":           true, // not compressed because the program ended
		"app.errors.20260101-000000.log.gz": false,
		"app.audit.log.gz":                  false,
	}
	for name := range files {
		if err := os.WriteFile(filepath.Join(dir, name), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(filepath.Join(dir, name), old, old); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: strings.Repeat("x", 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	for name, own := range files {
		if fileExists(filepath.Join(dir, name)) == own {
			t.Errorf("%s: own backup = %v, but it was handled the other way", name, own)
		}
	}
}

func TestRotatingFileHook_KeepsPermissions(t *testing.T) {
	h := NewRotatingFileHook(filepath.Join(t.TempDir(), "app.log"), nil)
	h.MaxSizeMB = 1
	defer h.Close()
	if err := os.WriteFile(h.Path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: strings.Repeat("x", 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	files, _ := filepath.Glob(h.Path + "*")
	if len(files) != 2 {
		t.Fatalf("want the log and a backup, got %v", files)
	}
	for _, name := range files {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("%s has mode %v, the log had 0600", filepath.Base(name), info.Mode().Perm())
		}
	}
}

func TestRotatingFileHook_TwoHooksOneFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	hooks := []*RotatingFileHook{NewRotatingFileHook(path, nil), NewRotatingFileHook(path, nil)}
	const n = 20
	for i := 0; i < n; i++ {
		h := hooks[i%2]
		h.MaxSizeMB, h.MaxBackups = 1, 100
		if err := h.Fire(context.Background(), &Entry{Message: strings.Repeat("x", 300<<10)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := hooks[0].Close(); err != nil {
		t.Fatal(err)
	}
	if err := hooks[1].Fire(context.Background(), &Entry{Message: "the other hook is closed"}); err != nil {
		t.Fatal(err)
	}
	if err := hooks[1].Close(); err != nil {
		t.Fatal(err)
	}
	if got := loggedLines(t, path); got != n+1 {
		t.Errorf("%d of %d entries are left", got, n+1)
	}
	if len(logFiles) != 0 {
		t.Errorf("files are still in use after closing: %v", logFiles)
	}
}

func TestRotatingFileHook_FollowsAMovedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	a, b := NewRotatingFileHook(path, nil), NewRotatingFileHook(path, nil)
	defer a.Close()
	defer b.Close()
	fire := func(h *RotatingFileHook) {
		t.Helper()
		if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	fire(a)
	fire(b)
	if err := os.Rename(path, path+".moved"); err != nil { // like logrotate
		t.Fatal(err)
	}
	a.Close() // one after the other, so the file is always in use
	fire(a)
	b.Close()
	fire(b)
	if n := loggedLines(t, path+".moved"); n != 2 {
		t.Errorf("the moved file has %d entries, want 2", n)
	}
	if b, err := os.ReadFile(path); err != nil || strings.Count(string(b), "\n") != 2 {
		t.Errorf("the new file has %q (%v), want 2 entries", b, err)
	}
}

func TestRotatingFileHook_ForgottenHooksFreeTheirFile(t *testing.T) {
	inUse := func() int {
		logFilesMu.Lock()
		defer logFilesMu.Unlock()
		return len(logFiles)
	}
	before := inUse()
	for i := 0; i < 10; i++ {
		h := NewRotatingFileHook(filepath.Join(t.TempDir(), "app.log"), nil)
		if err := h.Fire(context.Background(), &Entry{Message: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the files are free again", func() bool { runtime.GC(); return inUse() <= before })
}

func TestRotatingFileHook_KeepsGroup(t *testing.T) {
	groups, _ := os.Getgroups()
	group := -1
	for _, g := range groups {
		if g != os.Getgid() {
			group = g
		}
	}
	if group < 0 || runtime.GOOS == "windows" {
		t.Skip("needs a user with a second group")
	}
	h := NewRotatingFileHook(filepath.Join(t.TempDir(), "app.log"), nil)
	h.MaxSizeMB = 1
	defer h.Close()
	if err := os.WriteFile(h.Path, nil, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(h.Path, -1, group); err != nil {
		t.Skip(err)
	}
	log, err := os.Stat(h.Path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := h.Fire(context.Background(), &Entry{Message: strings.Repeat("x", 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	files, _ := filepath.Glob(h.Path + "*")
	for _, name := range files {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		// Compare what the system knows about the owners, whatever type that has here.
		owner := func(i os.FileInfo) string {
			sys := reflect.ValueOf(i.Sys()).Elem()
			return fmt.Sprint(sys.FieldByName("Uid"), sys.FieldByName("Gid"))
		}
		if owner(info) != owner(log) {
			t.Errorf("%s belongs to %s, the log to %s", filepath.Base(name), owner(info), owner(log))
		}
	}
}
