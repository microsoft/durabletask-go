package payload

import (
	"context"
	"os"
	"path/filepath"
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

func TestFileStoreRejectsCorruptedContent(t *testing.T) {
	for _, corrupted := range []string{"changed", "short", "", "payload with appended bytes"} {
		t.Run(corrupted, func(t *testing.T) {
			store, err := NewFileStore(t.TempDir(), 64)
			require.NoError(t, err)
			original := []byte("payload")
			location, err := store.Store(context.Background(), original)
			require.NoError(t, err)
			hash, err := parseFileLocation(location)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(store.root, hash+".payload"), []byte(corrupted), 0o600))

			resolved, err := store.Resolve(context.Background(), location)
			require.ErrorIs(t, err, api.ErrLargePayloadIntegrity)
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

func TestFileStoreReportsMissingPayloadAsInvalidReference(t *testing.T) {
	root := filepath.Join(t.TempDir(), "payloads")
	store, err := NewFileStore(root)
	require.NoError(t, err)
	location, err := store.Store(context.Background(), []byte("payload"))
	require.NoError(t, err)
	hash, err := parseFileLocation(location)
	require.NoError(t, err)
	require.NoError(t, os.Remove(filepath.Join(root, hash+".payload")))

	_, err = store.Resolve(context.Background(), location)
	require.ErrorIs(t, err, api.ErrLargePayloadReference)
	require.True(t, largepayload.IsPermanent(err))

	// An unmounted share can leave an empty mount-point directory, without the
	// store marker or with a different identity. The payload may come back.
	require.NoError(t, os.Remove(filepath.Join(root, fileStoreMarker)))
	_, err = store.Resolve(context.Background(), location)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.False(t, largepayload.IsPermanent(err))

	// Create the replacement before removing the root, so that the filesystem
	// can't reuse the root's inode for it.
	replacement := filepath.Join(filepath.Dir(root), "replacement")
	require.NoError(t, os.Mkdir(replacement, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(replacement, fileStoreMarker), nil, 0o600))
	require.NoError(t, os.Remove(root))
	require.NoError(t, os.Rename(replacement, root))
	_, err = store.Resolve(context.Background(), location)
	require.False(t, largepayload.IsPermanent(err))

	require.NoError(t, os.RemoveAll(root))
	_, err = store.Resolve(context.Background(), location)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.False(t, largepayload.IsPermanent(err))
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
	// On Windows, an open reader makes the repairing rename fail.
	reader, err := os.Open(path)
	require.NoError(t, err)
	defer reader.Close() //nolint:errcheck // test cleanup

	repaired, err := store.Store(context.Background(), original)
	if err != nil {
		require.NotErrorIs(t, err, api.ErrLargePayloadIntegrity)
		require.False(t, largepayload.IsPermanent(err))
		require.Contains(t, err.Error(), "failed to publish payload file")
		return
	}
	require.Equal(t, location, repaired)
}
