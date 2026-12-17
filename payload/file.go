package payload

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/microsoft/durabletask-go/api"
)

// FileStore stores large payloads beneath one filesystem root.
//
// Every client and worker that may resolve its references must mount the same
// durable filesystem at the same path. Container-local and other ephemeral
// filesystems lose references on restart and are not suitable for production.
//
// Store syncs each payload file before publishing it under its hash name and,
// except on Windows, syncs the root directory before returning the reference.
// When Store reuses an existing file, it syncs that file and the directory too,
// since an earlier writer may not have. A sync error fails Store, which then
// returns no reference. Windows can't sync a directory, so there a crash
// shortly after Store returns may lose the new file if the filesystem hasn't
// persisted the rename. A later Store of the same payload replaces a file that
// fails verification.
//
// The durability guarantee covers files within the root, not the root itself.
// Provision the root durably before use: NewFileStore creates a missing root
// but doesn't sync the new directories' parents. Store needs read access to the
// root directory, because syncing it requires opening it. On Windows, reusing
// an existing payload file also needs write access to that file, because
// Windows flushes a file only through a writable handle. Earlier releases
// reused a file with read access only, so a shared root whose payload files
// are read-only to some writers needs updated permissions. Resolve needs only
// read access.
type FileStore struct {
	root     string
	maxBytes int64
}

// NewFileStore creates a filesystem-backed store with an optional payload limit.
func NewFileStore(root string, maxBytes ...int64) (*FileStore, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("file payload store root is required")
	}
	absoluteRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve payload store root: %w", err)
	}
	if err := os.MkdirAll(absoluteRoot, 0o700); err != nil {
		return nil, fmt.Errorf("failed to create payload store root: %w", err)
	}
	limit := int64(api.DefaultLargePayloadMaxBytes)
	if len(maxBytes) > 0 && maxBytes[0] > 0 {
		limit = maxBytes[0]
	}
	return &FileStore{root: absoluteRoot, maxBytes: limit}, nil
}

// Store writes one payload beneath the configured root.
func (s *FileStore) Store(ctx context.Context, payload []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if int64(len(payload)) > s.maxBytes {
		return "", fmt.Errorf("%w: %d bytes exceeds %d", api.ErrLargePayloadTooLarge, len(payload), s.maxBytes)
	}
	digest := sha256.Sum256(payload)
	hash := hex.EncodeToString(digest[:])
	location := "file://sha256/" + hash
	path := filepath.Join(s.root, hash+".payload")
	if _, err := os.Stat(path); err == nil {
		_, verifyErr := s.Resolve(ctx, location)
		if verifyErr == nil {
			return s.syncReused(path, location)
		}
		// A crash can leave a truncated file under the hash name. It can never
		// verify, so replace it with the payload being stored.
		if !isCorruptPayloadFile(verifyErr) {
			return "", fmt.Errorf("failed to verify existing payload file: %w", verifyErr)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("failed to inspect payload file: %w", err)
	}

	temp, err := os.CreateTemp(s.root, ".payload-*")
	if err != nil {
		return "", fmt.Errorf("failed to create payload file: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath) //nolint:errcheck // best-effort cleanup after rename or failure
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return "", fmt.Errorf("failed to secure payload file: %w", err)
	}
	if _, err := temp.Write(payload); err != nil {
		_ = temp.Close()
		return "", fmt.Errorf("failed to write payload file: %w", err)
	}
	// Flush the contents before the rename publishes them, so a crash can't
	// leave a short file under the hash name.
	if err := syncFile(temp); err != nil {
		_ = temp.Close()
		return "", fmt.Errorf("failed to sync payload file: %w", err)
	}
	if err := temp.Close(); err != nil {
		return "", fmt.Errorf("failed to close payload file: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := renameFile(tempPath, path); err != nil {
		if _, statErr := os.Stat(path); statErr == nil {
			if _, verifyErr := s.Resolve(ctx, location); verifyErr != nil {
				if isCorruptPayloadFile(verifyErr) {
					// The rename may have failed while repairing a corrupt file, for
					// example because a reader holds it open on Windows. Report the
					// rename failure, which is retriable, not the corruption.
					return "", fmt.Errorf("failed to publish payload file: %w (existing file: %v)", err, verifyErr) //nolint:errorlint // Wrapping the corruption would hide the retriable rename failure.
				}
				return "", fmt.Errorf("failed to publish payload file: %w (existing file: %w)", err, verifyErr)
			}
			return s.syncReused(path, location)
		}
		return "", fmt.Errorf("failed to publish payload file: %w", err)
	}
	return s.syncPublished(location)
}

// syncFile, syncDirectory and renameFile are variables so tests can inject
// failures.
var (
	syncFile      = (*os.File).Sync
	syncDirectory = syncDirectoryPath
	renameFile    = os.Rename
)

// syncReused makes an existing payload file durable before Store returns its
// reference. An earlier Store, or an older release, may have published it
// without syncing it.
func (s *FileStore) syncReused(path string, location string) (string, error) {
	file, err := os.OpenFile(path, existingFileSyncFlag, 0)
	if err != nil {
		return "", fmt.Errorf("failed to open payload file for sync: %w", err)
	}
	if err := syncFile(file); err != nil {
		_ = file.Close()
		return "", fmt.Errorf("failed to sync payload file: %w", err)
	}
	if err := file.Close(); err != nil {
		return "", fmt.Errorf("failed to close payload file: %w", err)
	}
	return s.syncPublished(location)
}

// syncPublished makes the payload file's directory entry durable before Store
// returns its reference. It also runs when Store reuses an existing file,
// because an earlier Store may have crashed before the entry was synced.
// Windows doesn't support syncing a directory, so there the rename's
// durability depends on the filesystem.
func (s *FileStore) syncPublished(location string) (string, error) {
	if err := syncDirectory(s.root); err != nil {
		return "", fmt.Errorf("failed to sync payload directory: %w", err)
	}
	return location, nil
}

// isCorruptPayloadFile reports whether an existing payload file can never
// verify, so Store should replace it.
func isCorruptPayloadFile(err error) bool {
	return errors.Is(err, api.ErrLargePayloadIntegrity) || errors.Is(err, api.ErrLargePayloadTooLarge)
}

// Resolve reads a payload location created by this store.
func (s *FileStore) Resolve(ctx context.Context, location string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hash, err := parseFileLocation(location)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(filepath.Join(s.root, hash+".payload"))
	if err != nil {
		return nil, fmt.Errorf("failed to open payload file: %w", err)
	}
	defer file.Close() //nolint:errcheck // read-only file cleanup
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("failed to inspect payload file: %w", err)
	}
	if info.Size() > s.maxBytes {
		return nil, fmt.Errorf("%w: %d bytes exceeds %d", api.ErrLargePayloadTooLarge, info.Size(), s.maxBytes)
	}
	payload := make([]byte, info.Size())
	if _, err := io.ReadFull(&contextReader{ctx: ctx, reader: file}, payload); err != nil {
		return nil, fmt.Errorf("failed to read payload file: %w", err)
	}
	digest := sha256.Sum256(payload)
	if !strings.EqualFold(hex.EncodeToString(digest[:]), hash) {
		return nil, fmt.Errorf("%w: file SHA-256 mismatch", api.ErrLargePayloadIntegrity)
	}
	return payload, nil
}

func parseFileLocation(location string) (string, error) {
	const prefix = "file://sha256/"
	if !strings.HasPrefix(location, prefix) {
		return "", errors.New("invalid file payload location")
	}
	hash := strings.TrimPrefix(location, prefix)
	decoded, err := hex.DecodeString(hash)
	if err != nil || len(decoded) != sha256.Size {
		return "", errors.New("invalid file payload hash")
	}
	return hash, nil
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(buffer []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(buffer)
}
