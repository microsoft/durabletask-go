package payload

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/largepayload"
	"github.com/stretchr/testify/require"
)

func TestMemoryStoreRoundTripCopiesPayload(t *testing.T) {
	store := NewMemoryStore()
	original := []byte("payload")
	location, err := store.Store(context.Background(), original)
	require.NoError(t, err)
	original[0] = 'X'

	resolved, err := store.Resolve(context.Background(), location)
	require.NoError(t, err)
	require.Equal(t, []byte("payload"), resolved)
	resolved[0] = 'Y'

	again, err := store.Resolve(context.Background(), location)
	require.NoError(t, err)
	require.Equal(t, []byte("payload"), again)
}

func TestMemoryStoreReportsUnknownReferencesAsPermanent(t *testing.T) {
	location, err := NewMemoryStore().Store(context.Background(), []byte("payload"))
	require.NoError(t, err)
	// A reference from another process or store instance can never resolve.
	for _, unknown := range []string{location, "file://sha256/abc"} {
		_, err = NewMemoryStore().Resolve(context.Background(), unknown)
		require.ErrorIs(t, err, api.ErrLargePayloadReference)
		require.True(t, largepayload.IsPermanent(err))
	}
}

func TestFileStoreRoundTripAndLimit(t *testing.T) {
	store, err := NewFileStore(t.TempDir(), 8)
	require.NoError(t, err)
	location, err := store.Store(context.Background(), []byte("payload"))
	require.NoError(t, err)

	resolved, err := store.Resolve(context.Background(), location)
	require.NoError(t, err)
	require.Equal(t, []byte("payload"), resolved)

	_, err = store.Store(context.Background(), []byte("too-large"))
	require.ErrorIs(t, err, api.ErrLargePayloadTooLarge)
	_, err = store.Resolve(context.Background(), "file://sha256/not-a-hash")
	require.Error(t, err)
}

func TestFileStoreRepairsCorruptedContent(t *testing.T) {
	for _, corrupted := range []string{"changed", "short", "", "payload with appended bytes", strings.Repeat("x", 65)} {
		t.Run(fmt.Sprintf("%d bytes", len(corrupted)), func(t *testing.T) {
			store, err := NewFileStore(t.TempDir(), 64)
			require.NoError(t, err)
			original := []byte("payload")
			location, err := store.Store(context.Background(), original)
			require.NoError(t, err)
			hash, err := parseFileLocation(location)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(store.root, hash+".payload"), []byte(corrupted), 0o600))

			resolved, err := store.Resolve(context.Background(), location)
			require.True(t, errors.Is(err, api.ErrLargePayloadIntegrity) || errors.Is(err, api.ErrLargePayloadTooLarge), err)
			require.Nil(t, resolved)

			repaired, err := store.Store(context.Background(), original)
			require.NoError(t, err)
			require.Equal(t, location, repaired)
			resolved, err = store.Resolve(context.Background(), location)
			require.NoError(t, err)
			require.Equal(t, original, resolved)
		})
	}
}

func TestFileStoreRepairKeepsRenameFailureRetriable(t *testing.T) {
	store, err := NewFileStore(t.TempDir(), 64)
	require.NoError(t, err)
	original := []byte("payload")
	location, err := store.Store(context.Background(), original)
	require.NoError(t, err)
	hash, err := parseFileLocation(location)
	require.NoError(t, err)
	path := filepath.Join(store.root, hash+".payload")
	require.NoError(t, os.WriteFile(path, []byte("short"), 0o600))
	// On Windows, an open reader makes the repairing rename fail. Elsewhere the
	// rename succeeds and the file is repaired.
	reader, err := os.Open(path)
	require.NoError(t, err)
	defer reader.Close() //nolint:errcheck // test cleanup

	repaired, err := store.Store(context.Background(), original)
	if runtime.GOOS == "windows" {
		require.Error(t, err)
		require.NotErrorIs(t, err, api.ErrLargePayloadIntegrity)
		require.Contains(t, err.Error(), "failed to publish payload file")
		require.Empty(t, repaired)

		require.NoError(t, reader.Close())
		repaired, err = store.Store(context.Background(), original)
	}
	require.NoError(t, err)
	require.Equal(t, location, repaired)
	resolved, err := store.Resolve(context.Background(), location)
	require.NoError(t, err)
	require.Equal(t, original, resolved)
}

func TestFileStoreRenameCollisionKeepsCancellation(t *testing.T) {
	for _, test := range []struct {
		name     string
		existing func(original []byte) []byte
	}{
		{name: "valid existing file", existing: func(original []byte) []byte { return original }},
		{name: "corrupt existing file", existing: func([]byte) []byte { return []byte("short") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			store, err := NewFileStore(t.TempDir(), 64)
			require.NoError(t, err)
			original := []byte("payload")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			renameErr := errors.New("injected rename failure")
			previousRename := renameFile
			renameFile = func(_ string, path string) error {
				// Another writer publishes the file first, and the caller cancels
				// before the fallback verification.
				require.NoError(t, os.WriteFile(path, test.existing(original), 0o600))
				cancel()
				return renameErr
			}
			t.Cleanup(func() { renameFile = previousRename })

			location, err := store.Store(ctx, original)
			require.Empty(t, location)
			require.ErrorIs(t, err, renameErr)
			require.ErrorIs(t, err, context.Canceled)
			require.NotErrorIs(t, err, api.ErrLargePayloadIntegrity)
		})
	}
}

func TestFileStoreRenameCollisionReportsCorruptionAsText(t *testing.T) {
	store, err := NewFileStore(t.TempDir(), 64)
	require.NoError(t, err)
	renameErr := errors.New("injected rename failure")
	previousRename := renameFile
	renameFile = func(_ string, path string) error {
		require.NoError(t, os.WriteFile(path, []byte("short"), 0o600))
		return renameErr
	}
	t.Cleanup(func() { renameFile = previousRename })

	location, err := store.Store(context.Background(), []byte("payload"))
	require.Empty(t, location)
	require.ErrorIs(t, err, renameErr)
	require.NotErrorIs(t, err, api.ErrLargePayloadIntegrity)
	require.Contains(t, err.Error(), "SHA-256 mismatch")
}

func TestFileStoreReportsSyncFailures(t *testing.T) {
	injected := errors.New("injected sync failure")
	for _, test := range []struct {
		name          string
		reuse         bool
		failFile      bool
		failDirectory bool
	}{
		{name: "new file", failFile: true},
		{name: "new directory entry", failDirectory: true},
		{name: "reused file", reuse: true, failFile: true},
		{name: "reused directory entry", reuse: true, failDirectory: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store, err := NewFileStore(t.TempDir())
			require.NoError(t, err)
			payload := []byte("payload")
			if test.reuse {
				_, err := store.Store(context.Background(), payload)
				require.NoError(t, err)
			}
			var fileSyncs, directorySyncs int
			injectSyncs(t,
				func(file *os.File) error {
					fileSyncs++
					if test.failFile {
						return injected
					}
					return file.Sync()
				},
				func(path string) error {
					directorySyncs++
					if test.failDirectory {
						return injected
					}
					return syncDirectoryPath(path)
				})

			location, err := store.Store(context.Background(), payload)
			require.ErrorIs(t, err, injected)
			require.Empty(t, location)
			require.Equal(t, 1, fileSyncs)
			if test.failFile {
				require.Zero(t, directorySyncs)
			} else {
				require.Equal(t, 1, directorySyncs)
			}
			if !test.reuse && test.failFile {
				// The unsynced file must not be published under its hash name.
				entries, err := os.ReadDir(store.root)
				require.NoError(t, err)
				require.Empty(t, entries)
			}
		})
	}
}

func injectSyncs(t *testing.T, file func(*os.File) error, directory func(string) error) {
	t.Helper()
	previousFile, previousDirectory := syncFile, syncDirectory
	syncFile, syncDirectory = file, directory
	t.Cleanup(func() { syncFile, syncDirectory = previousFile, previousDirectory })
}

func TestFileStoreVerifiedReuseAndCancellation(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	require.NoError(t, err)
	for _, content := range []string{"", "payload"} {
		location, err := store.Store(context.Background(), []byte(content))
		require.NoError(t, err)
		reused, err := store.Store(context.Background(), []byte(content))
		require.NoError(t, err)
		require.Equal(t, location, reused)
		resolved, err := store.Resolve(context.Background(), location)
		require.NoError(t, err)
		require.Equal(t, content, string(resolved))

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		resolved, err = store.Resolve(ctx, location)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, resolved)
	}
}
