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
