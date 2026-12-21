//go:build !windows

package payload

import "os"

// existingFileSyncFlag opens an existing payload file for fsync, which only
// needs a read-only descriptor.
const existingFileSyncFlag = os.O_RDONLY

// syncDirectoryPath syncs a directory's entries. Opening the directory needs
// read permission on it.
func syncDirectoryPath(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return err
	}
	return directory.Close()
}
