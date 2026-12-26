package logkit

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

// RotatingFileHook writes logs to a file and rotates/compresses old logs. Several hooks in a
// program can write to the same file, but several programs can't.
type RotatingFileHook struct {
	Path       string
	MaxSizeMB  int64 // rotate when a file exceeds this size
	MaxBackups int   // number of compressed backups to keep
	formatter  Formatter

	mu  sync.Mutex
	log *logUse // nil while the hook is closed
}

// logUse is one hook's use of a log file.
type logUse struct{ *logFile }

// logFile is a log file that is in use. Hooks with the same path share it, because they would
// lose entries if each of them rotated the file on its own.
type logFile struct {
	key   string // in logFiles
	hooks int    // how many hooks use it, guarded by logFilesMu

	mu   sync.Mutex
	file *os.File // nil if it has to be opened first
}

var (
	logFilesMu sync.Mutex
	logFiles   = map[string]*logFile{} // by absolute path
)

func useLogFile(path string) *logUse {
	key, err := filepath.Abs(path)
	if err != nil {
		key = path
	}
	logFilesMu.Lock()
	defer logFilesMu.Unlock()
	log := logFiles[key]
	if log == nil {
		log = &logFile{key: key}
		logFiles[key] = log
	}
	log.hooks++
	use := &logUse{log}
	// A hook that is no longer used may never have been closed.
	runtime.SetFinalizer(use, func(use *logUse) { _ = use.release() })
	return use
}

// closeIfMoved closes the file if path doesn't lead to it anymore, for example because
// logrotate renamed it.
func (log *logFile) closeIfMoved(path string) {
	if log.file == nil {
		return
	}
	open, err := log.file.Stat()
	current, statErr := os.Stat(path)
	if err != nil || statErr != nil || !os.SameFile(open, current) {
		_ = log.file.Close()
		log.file = nil
	}
}

// release closes the file if no other hook uses it.
func (log *logFile) release() error {
	logFilesMu.Lock()
	log.hooks--
	last := log.hooks == 0
	if last {
		delete(logFiles, log.key)
	}
	logFilesMu.Unlock()
	if !last {
		return nil
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	if log.file == nil {
		return nil
	}
	err := log.file.Close()
	log.file = nil
	return err
}

// NewRotatingFileHook writes one entry per line to path. If formatter is nil, the hook
// uses the logger's formatter (see Builder.Formatter).
func NewRotatingFileHook(path string, formatter Formatter) *RotatingFileHook {
	return &RotatingFileHook{Path: path, MaxSizeMB: 10, MaxBackups: 7, formatter: formatter}
}

func (h *RotatingFileHook) ensureFile() error {
	if h.log.file != nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(h.Path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(h.Path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	h.log.file = f
	return nil
}

// rotateIfNeeded turns a full log file into a compressed backup and starts a new file. If
// something goes wrong, the file may be closed and has to be opened again.
func (h *RotatingFileHook) rotateIfNeeded() error {
	info, err := h.log.file.Stat()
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
	_ = h.log.file.Close()
	h.log.file = nil
	backup := unusedBackupName(h.Path, time.Now())
	if err := os.Rename(h.Path, backup); err != nil {
		return fmt.Errorf("rotate log file: %w", err)
	}
	mode := info.Mode().Perm()
	var problems []error
	// If the new file can't be opened, Fire tries it again and reports the reason.
	if h.log.file, err = os.OpenFile(h.Path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, mode); err == nil {
		problems = append(problems, keepAccess(h.Path, info))
	}
	if err := compressGzip(backup, backup+".gz", mode); err != nil {
		// The archive may be incomplete, so keep the uncompressed backup instead.
		_ = os.Remove(backup + ".gz")
		problems = append(problems, fmt.Errorf("compress log backup: %w", err))
	} else {
		_ = os.Remove(backup)
		problems = append(problems, keepAccess(backup+".gz", info))
	}
	h.cleanupBackups()
	return errors.Join(problems...)
}

// unusedBackupName returns a name for the file that is being rotated out. The time in it is
// only precise to the second, so it adds a number if that name is already taken.
func unusedBackupName(path string, now time.Time) string {
	base := path + "." + now.Format("20060102-150405")
	name := base + ".log"
	for i := 1; fileExists(name) || fileExists(name+".gz"); i++ {
		name = fmt.Sprintf("%s.%d.log", base, i)
	}
	return name
}

// keepAccess gives a new file the permissions and the group of the log it replaces, so that the
// same people can read it.
func keepAccess(name string, like os.FileInfo) error {
	err := keepOwner(name, like)
	if err != nil {
		err = fmt.Errorf("keep the group of the log: %w", err)
	}
	return errors.Join(err, os.Chmod(name, like.Mode().Perm())) // the umask may have taken some away
}

func fileExists(name string) bool {
	_, err := os.Lstat(name)
	return err == nil
}

// backupSuffix matches what unusedBackupName adds to the name of the log. A backup without .gz
// is left behind if the program ends, or the disk is full, while it is being compressed.
var backupSuffix = regexp.MustCompile(`^\.\d{8}-\d{6}(\.\d+)?\.log(\.gz)?$`)

// cleanupBackups deletes the oldest backups until MaxBackups are left.
func (h *RotatingFileHook) cleanupBackups() {
	if h.MaxBackups <= 0 {
		return
	}
	dir := filepath.Dir(h.Path)
	files, _ := os.ReadDir(dir)
	type fi struct {
		path string
		mod  time.Time
	}
	var list []fi
	for _, f := range files {
		suffix, ok := strings.CutPrefix(f.Name(), filepath.Base(h.Path))
		if !ok || !backupSuffix.MatchString(suffix) {
			continue
		}
		if st, err := f.Info(); err == nil {
			list = append(list, fi{path: filepath.Join(dir, f.Name()), mod: st.ModTime()})
		}
	}
	sort.SliceStable(list, func(i, j int) bool { return list[i].mod.Before(list[j].mod) })
	for i := 0; i < len(list)-h.MaxBackups; i++ {
		_ = os.Remove(list[i].path)
	}
}

func compressGzip(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	return errors.Join(writeGzip(out, in), out.Close())
}

// writeGzip only succeeds once everything is written. Closing the gzip writer writes the
// last part of the data, so its error matters too.
func writeGzip(dst io.Writer, src io.Reader) error {
	gz := gzip.NewWriter(dst)
	_, err := io.Copy(gz, src)
	return errors.Join(err, gz.Close())
}

// Fire writes the entry to the file. If the file can't be rotated, it still writes the
// entry to the current file and returns the rotation error.
func (h *RotatingFileHook) Fire(_ context.Context, e *Entry) error {
	if h.Path == "" {
		return errors.New("file path is empty")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	b, err := formatLine(h.formatter, e)
	if err != nil {
		return err
	}
	opened := h.log == nil
	if opened {
		h.log = useLogFile(h.Path)
	}
	h.log.mu.Lock()
	defer h.log.mu.Unlock()
	if opened {
		h.log.closeIfMoved(h.Path) // another hook may have had it open for a long time
	}
	if err := h.ensureFile(); err != nil {
		return err
	}
	rotateErr := h.rotateIfNeeded()
	if err := h.ensureFile(); err != nil {
		return errors.Join(rotateErr, err)
	}
	_, err = h.log.file.Write(b)
	return errors.Join(rotateErr, err)
}

// Close releases any open file handle. Safe to call multiple times.
func (h *RotatingFileHook) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.log == nil {
		return nil
	}
	runtime.SetFinalizer(h.log, nil)
	err := h.log.release()
	h.log = nil
	return err
}
