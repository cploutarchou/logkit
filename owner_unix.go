//go:build unix

package logkit

import (
	"os"
	"syscall"
)

// keepOwner gives a file the group of another one, and as root also its user.
func keepOwner(name string, like os.FileInfo) error {
	want, ok := like.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	info, err := os.Stat(name)
	if err != nil {
		return err
	}
	if have, ok := info.Sys().(*syscall.Stat_t); ok && have.Gid == want.Gid && have.Uid == want.Uid {
		return nil
	}
	uid := -1 // only root can give files away
	if os.Geteuid() == 0 {
		uid = int(want.Uid)
	}
	return os.Chown(name, uid, int(want.Gid))
}
