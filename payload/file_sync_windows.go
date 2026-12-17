//go:build windows

package payload

// syncDirectory does nothing because Windows can't sync a directory handle.
func syncDirectory(string) error { return nil }
