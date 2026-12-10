//go:build !unix

package storage

import "os"

// lockDir opens the lock file without locking it: directory locking is only
// implemented on Unix.
func lockDir(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
}
