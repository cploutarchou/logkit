//go:build !unix

package logkit

import "os"

func keepOwner(string, os.FileInfo) error { return nil }
