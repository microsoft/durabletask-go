//go:build windows

package payload

import "os"

// existingFileSyncFlag opens an existing payload file for sync. Windows
// flushes file buffers only through a handle with write access.
const existingFileSyncFlag = os.O_RDWR

// syncDirectoryPath does nothing because Windows can't sync a directory handle.
func syncDirectoryPath(string) error { return nil }
