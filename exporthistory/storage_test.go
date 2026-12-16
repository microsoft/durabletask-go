package exporthistory

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	azlog "github.com/Azure/azure-sdk-for-go/sdk/azcore/log"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/failure"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// placeholderAccountKey is a syntactically valid base64 value, not a credential.
// These tests only construct clients to exercise URL and transport policy; they
// never authenticate against a storage service. Its decoded text says as much.
const placeholderAccountKey = "ZHVyYWJsZXRhc2stZ28gZXhwb3J0aGlzdG9yeSB1bml0IHRlc3RzIHVzZSB0aGlzIHBsYWNlaG9sZGVyIGFjY291bnQga2V5OyBpdCBpcyBub3QgYSByZWFsIGNyZWRlbnRpYWwgYW5kIG5ldmVyIGF1dGhlbnRpY2F0ZXMu"

// testConnectionString points at an HTTPS endpoint that is never contacted:
// every test that uses it installs client hooks.
const testConnectionString = "DefaultEndpointsProtocol=https;AccountName=devstoreaccount1;" +
	"AccountKey=" + placeholderAccountKey + ";EndpointSuffix=core.windows.net"

// azuriteConnectionString mirrors the shape of the Azurite development endpoint,
// which is plaintext and therefore requires AllowInsecureHTTP. Live Azurite tests
// read a real connection string from AZURITE_CONNECTION_STRING instead.
const azuriteConnectionString = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;" +
	"AccountKey=" + placeholderAccountKey + ";BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"

// memoryStore is an in-memory [Store] used by tests that exercise the export
// pipeline without Azure Storage.
type memoryStore struct {
	mu      sync.Mutex
	objects map[string]storedExportObject
	writes  int
	failure error
	// failFor fails the write for a specific instance ID, so a test can drive a
	// partially failing batch.
	failFor map[string]error
}

type storedExportObject struct {
	ExportObject
	Content []byte
}

func newMemoryStore() *memoryStore {
	return &memoryStore{objects: make(map[string]storedExportObject), failFor: make(map[string]error)}
}

func (s *memoryStore) Write(_ context.Context, object ExportObject) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	if s.failure != nil {
		return s.failure
	}
	if err, ok := s.failFor[object.Metadata["instanceId"]]; ok {
		return err
	}
	content, err := io.ReadAll(object.Content)
	if err != nil {
		return err
	}
	object.Content = nil
	s.objects[object.Container+"/"+object.Name] = storedExportObject{ExportObject: object, Content: content}
	return nil
}

func (s *memoryStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.objects)
}

func (s *memoryStore) writeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

func (s *memoryStore) snapshot() map[string]storedExportObject {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.objects)
}

func (s *memoryStore) failInstance(instanceID string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failFor[instanceID] = err
}

var _ Store = (*memoryStore)(nil)

func TestValidBlobContainerName(t *testing.T) {
	valid := []string{"abc", "a-b-c", "container1", strings.Repeat("a", 63)}
	for _, name := range valid {
		assert.True(t, validBlobContainerName(name), name)
	}
	invalid := []string{
		"", "ab", strings.Repeat("a", 64), "-abc", "abc-", "a--b",
		"ABC", "a_b", "a.b", "a b", "contaìner",
	}
	for _, name := range invalid {
		assert.False(t, validBlobContainerName(name), name)
	}
}

func TestValidateBlobName(t *testing.T) {
	require.NoError(t, validateBlobName("a/b/c.jsonl.gz"))
	for _, name := range []string{
		"", "/leading", "trailing/", strings.Repeat("a", 1025), "a\x00b", "a\nb", "a\\b",
	} {
		require.ErrorIs(t, validateBlobName(name), ErrValidation, name)
	}
}

func TestValidateBlobPrefix(t *testing.T) {
	require.NoError(t, validateBlobPrefix(""))
	require.NoError(t, validateBlobPrefix("a/b/"))
	for _, prefix := range []string{
		"/a", "a//b", "../a", "a/../b", "a/./b", strings.Repeat("a", 901), "a\tb", "a\\b",
	} {
		require.ErrorIs(t, validateBlobPrefix(prefix), ErrValidation, prefix)
	}
}

func TestIsSafeBlobURL(t *testing.T) {
	parse := func(raw string) *url.URL {
		parsed, err := url.Parse(raw)
		require.NoError(t, err)
		return parsed
	}
	assert.True(t, isSafeBlobURL(parse("https://account.blob.core.windows.net"), false))
	assert.False(t, isSafeBlobURL(parse("http://account.blob.core.windows.net"), false))
	assert.False(t, isSafeBlobURL(parse("http://account.blob.core.windows.net"), true))
	assert.True(t, isSafeBlobURL(parse("http://127.0.0.1:10000"), true))
	assert.True(t, isSafeBlobURL(parse("http://localhost:10000"), true))
	assert.True(t, isSafeBlobURL(parse("http://[::1]:10000"), true))
	assert.False(t, isSafeBlobURL(parse("http://127.0.0.1:10000"), false))
	assert.False(t, isSafeBlobURL(parse("ftp://127.0.0.1"), true))
	assert.False(t, isSafeBlobURL(nil, true))
}

// TestIsSafeBlobURLRejectsCredentialCarryingURLs keeps the export store's
// endpoint check at least as strict as the large-payload store's: userinfo, a
// query string, and a fragment are all rejected, so a configured endpoint cannot
// smuggle a SAS token or credentials past the scheme and host checks.
func TestIsSafeBlobURLRejectsCredentialCarryingURLs(t *testing.T) {
	parse := func(raw string) *url.URL {
		parsed, err := url.Parse(raw)
		require.NoError(t, err)
		return parsed
	}
	rejected := []string{
		"https://user@account.blob.core.windows.net",
		"https://user:password@account.blob.core.windows.net",
		"https://account.blob.core.windows.net/?sig=redacted&se=2030-01-01",
		"https://account.blob.core.windows.net/?",
		"https://account.blob.core.windows.net/#fragment",
		"https://account.blob.core.windows.net/container?sv=2021#frag",
		// A relative or opaque reference has no host to validate at all.
		"account.blob.core.windows.net",
		"//account.blob.core.windows.net",
		"mailto:someone@example.com",
	}
	for _, raw := range rejected {
		assert.False(t, isSafeBlobURL(parse(raw), true), raw)
		assert.False(t, isSafeBlobURL(parse(raw), false), raw)
	}
	// A loopback endpoint stays usable, but only without credentials in the URL.
	assert.True(t, isSafeBlobURL(parse("http://127.0.0.1:10000/devstoreaccount1"), true))
	assert.False(t, isSafeBlobURL(parse("http://user:pass@127.0.0.1:10000"), true))
}

// TestNewAzureBlobHistoryStoreRejectsCredentialCarryingAccountURL covers the same rule
// at the constructor boundary, which is where an operator-supplied endpoint
// actually enters the process.
func TestNewAzureBlobHistoryStoreRejectsCredentialCarryingAccountURL(t *testing.T) {
	for _, accountURL := range []string{
		"https://user:password@account.blob.core.windows.net",
		"https://account.blob.core.windows.net/?sig=redacted",
		"https://account.blob.core.windows.net/#fragment",
	} {
		_, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
			ContainerName: "container",
			AccountURL:    accountURL,
			Credential:    fakeCredential{},
		})
		require.ErrorIs(t, err, ErrValidation, accountURL)
		assert.Contains(t, err.Error(), "invalid Azure Blob account URL", accountURL)
	}
}

func TestNewAzureBlobHistoryStoreValidation(t *testing.T) {
	tests := []struct {
		name    string
		options AzureBlobHistoryStoreOptions
		message string
	}{
		{"missing container", AzureBlobHistoryStoreOptions{ConnectionString: testConnectionString}, "container name is required"},
		{
			name:    "invalid container",
			options: AzureBlobHistoryStoreOptions{ConnectionString: testConnectionString, ContainerName: "BAD"},
			message: "is not valid",
		},
		{
			name:    "no credentials",
			options: AzureBlobHistoryStoreOptions{ContainerName: "container"},
			message: "exactly one of connection string or account URL is required",
		},
		{
			name: "both credential modes",
			options: AzureBlobHistoryStoreOptions{
				ContainerName:    "container",
				ConnectionString: testConnectionString,
				AccountURL:       "https://account.blob.core.windows.net",
			},
			message: "exactly one of connection string or account URL is required",
		},
		{
			name:    "account URL without a credential",
			options: AzureBlobHistoryStoreOptions{ContainerName: "container", AccountURL: "https://account.blob.core.windows.net"},
			message: "requires a token credential",
		},
		{
			name: "connection string with a credential",
			options: AzureBlobHistoryStoreOptions{
				ContainerName:    "container",
				ConnectionString: testConnectionString,
				Credential:       fakeCredential{},
			},
			message: "cannot be combined",
		},
		{
			name: "insecure account URL",
			options: AzureBlobHistoryStoreOptions{
				ContainerName: "container",
				AccountURL:    "http://account.blob.core.windows.net",
				Credential:    fakeCredential{},
			},
			message: "invalid Azure Blob account URL",
		},
		{
			name: "invalid allow-listed container",
			options: AzureBlobHistoryStoreOptions{
				ContainerName:     "container",
				ConnectionString:  testConnectionString,
				AllowedContainers: []string{"BAD"},
			},
			message: "allowed azure blob container name",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewAzureBlobHistoryStore(test.options)
			require.ErrorIs(t, err, ErrValidation)
			assert.Contains(t, err.Error(), test.message)
		})
	}

	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "container",
	})
	require.NoError(t, err)
	assert.Equal(t, "container", store.DefaultContainer())

	// The well-known Azurite endpoint is plaintext, so it needs an explicit opt-in.
	_, err = NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: azuriteConnectionString,
		ContainerName:    "container",
	})
	require.ErrorIs(t, err, ErrValidation)
	assert.Contains(t, err.Error(), "service URL is not allowed")

	_, err = NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString:  azuriteConnectionString,
		ContainerName:     "container",
		AllowInsecureHTTP: true,
	})
	require.NoError(t, err)
}

func TestAzureBlobHistoryStoreRedactsWrappedSASFailures(t *testing.T) {
	const endpoint = "https://account.blob.core.windows.net/primary"
	for _, operation := range []string{"create", "upload"} {
		t.Run(operation, func(t *testing.T) {
			store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
				ConnectionString: testConnectionString,
				ContainerName:    "primary",
			})
			require.NoError(t, err)
			requestErr := &url.Error{Op: "Put", URL: endpoint + "?sv=test&sig=synthetic", Err: context.DeadlineExceeded}
			source := fmt.Errorf("retries exhausted: %w", requestErr)
			if operation == "upload" {
				source = &url.Error{Op: "Put", URL: endpoint, Err: source}
			}
			store.createContainerHook = func(context.Context, string) error {
				if operation == "create" {
					return source
				}
				return nil
			}
			store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
				return source
			}
			err = store.Write(t.Context(), ExportObject{Container: "primary", Name: "history.json"})
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorContains(t, err, operation+" export")
			var original, clean *url.Error
			require.ErrorAs(t, source, &original)
			require.ErrorAs(t, err, &clean)
			require.Equal(t, endpoint, clean.URL)
			require.Equal(t, original.Timeout(), clean.Timeout(), "sanitizing must not change the timeout classification")
			require.Contains(t, requestErr.URL, "sig=synthetic")
			require.NotContains(t, failure.FromError(err).String(), "synthetic")
		})
	}
}

func newSignedHistoryStore(t *testing.T, signatureKey string, handler http.HandlerFunc) *AzureBlobHistoryStore {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString:  "BlobEndpoint=" + server.URL + "/account;SharedAccessSignature=sv=test&" + signatureKey + "=synthetic",
		ContainerName:     "primary",
		AllowInsecureHTTP: true,
	})
	require.NoError(t, err)
	return store
}

func TestAzureBlobHistoryStoreRedactsSASResponse(t *testing.T) {
	for _, key := range []string{"sig", "Sig", "SIG"} {
		t.Run(key, func(t *testing.T) {
			checkRedactedSASResponse(t, key)
		})
	}
}

func checkRedactedSASResponse(t *testing.T, key string) {
	t.Helper()
	var logs strings.Builder
	azlog.SetListener(func(_ azlog.Event, message string) { logs.WriteString(message) })
	t.Cleanup(func() { azlog.SetListener(nil) })
	store := newSignedHistoryStore(t, key, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "synthetic", r.URL.Query().Get(key))
		w.Header().Set("x-ms-error-code", "AuthorizationPermissionMismatch")
		w.Header().Set("x-ms-request-id", "test-request")
		w.Header().Set("Retry-After", "15")
		w.Header().Set("Location", r.URL.String())
		http.Error(w, r.URL.String(), http.StatusForbidden)
	})
	err := store.Write(t.Context(), ExportObject{Container: "primary", Name: "history.json"})
	var responseErr *azcore.ResponseError
	require.ErrorAs(t, err, &responseErr)
	require.Equal(t, http.StatusForbidden, responseErr.StatusCode)
	require.Equal(t, "AuthorizationPermissionMismatch", responseErr.ErrorCode)
	require.Empty(t, responseErr.RawResponse.Request.URL.RawQuery)
	assert.Equal(t, "test-request", responseErr.RawResponse.Header.Get("x-ms-request-id"))
	assert.Equal(t, "15", responseErr.RawResponse.Header.Get("Retry-After"))
	require.Empty(t, responseErr.RawResponse.Header.Get("Location"))
	require.NotContains(t, failure.FromError(err).String(), "synthetic")
	require.Contains(t, logs.String(), "AuthorizationPermissionMismatch")
	require.NotContains(t, logs.String(), "synthetic")
}

func TestAzureBlobHistoryStoreRedactsUnexpectedOK(t *testing.T) {
	var logs strings.Builder
	azlog.SetListener(func(event azlog.Event, message string) {
		if event == azlog.EventResponseError {
			logs.WriteString(message)
		}
	})
	t.Cleanup(func() { azlog.SetListener(nil) })
	store := newSignedHistoryStore(t, "sig", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "synthetic", r.URL.Query().Get("sig"))
		http.Error(w, r.RequestURI, http.StatusOK)
	})
	err := store.Write(t.Context(), ExportObject{Container: "primary", Name: "history.json"})
	var responseErr *azcore.ResponseError
	require.ErrorAs(t, err, &responseErr)
	require.Equal(t, http.StatusOK, responseErr.StatusCode)
	require.Contains(t, logs.String(), "200")
	require.NotContains(t, logs.String(), "synthetic")
}

func TestAzureBlobHistoryStoreRedactsRedirectFailures(t *testing.T) {
	for _, location := range []string{"/redirected?sig=redirect-marker", "/bad%zz?sig=redirect-marker"} {
		t.Run(location, func(t *testing.T) {
			var logs strings.Builder
			azlog.SetListener(func(event azlog.Event, message string) {
				if event == azlog.EventResponse || event == azlog.EventRetryPolicy {
					logs.WriteString(message)
				}
			})
			t.Cleanup(func() { azlog.SetListener(nil) })
			store := newSignedHistoryStore(t, "sig", func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirected" {
					assert.Equal(t, "redirect-marker", r.URL.Query().Get("sig"))
					panic(http.ErrAbortHandler)
				}
				w.Header().Set("Location", location)
				w.WriteHeader(http.StatusTemporaryRedirect)
			})
			ctx := policy.WithRetryOptions(t.Context(), policy.RetryOptions{MaxRetries: -1})
			err := store.Write(ctx, ExportObject{Container: "primary", Name: "history.json"})
			var requestErr *url.Error
			require.ErrorAs(t, err, &requestErr)
			if strings.HasPrefix(location, "/redirected") {
				require.True(t, strings.HasSuffix(requestErr.URL, "/redirected"), requestErr.URL)
			} else {
				require.ErrorContains(t, err, "invalid redirect location")
			}
			require.Contains(t, logs.String(), "ERROR")
			for _, marker := range []string{"synthetic", "redirect-marker"} {
				assert.NotContains(t, logs.String(), marker)
				assert.NotContains(t, failure.FromError(err).String(), marker)
			}
		})
	}
}

func TestAzureBlobHistoryStoreKeepsRetryAfterOnTruncatedBody(t *testing.T) {
	var logs strings.Builder
	azlog.SetListener(func(_ azlog.Event, message string) { logs.WriteString(message) })
	t.Cleanup(func() { azlog.SetListener(nil) })
	var requests atomic.Int32
	store := newSignedHistoryStore(t, "sig", func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Retry-After", "15")
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("partial"))
	})
	var captured *http.Response
	ctx := policy.WithCaptureResponse(t.Context(), &captured)
	ctx = policy.WithRetryOptions(ctx, policy.RetryOptions{
		MaxRetries:    1,
		RetryDelay:    time.Millisecond,
		MaxRetryDelay: 10 * time.Second,
	})
	err := store.Write(ctx, ExportObject{Container: "primary", Name: "history.json"})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NotContains(t, failure.FromError(err).String(), "synthetic")
	require.Contains(t, logs.String(), "unexpected EOF")
	require.NotContains(t, logs.String(), "synthetic")
	require.NotNil(t, captured)
	require.Equal(t, "15", captured.Header.Get("Retry-After"))
	require.Empty(t, captured.Request.URL.RawQuery)
	require.Equal(t, int32(1), requests.Load(), "a Retry-After beyond MaxRetryDelay must stop the SDK's own backoff")
}

type nonRetriableError struct{ error }

func (e nonRetriableError) Unwrap() error    { return e.error }
func (nonRetriableError) NonRetriable() bool { return true }

func TestAzureBlobHistoryStoreKeepsReaderErrorClassification(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)
	store.createContainerHook = func(context.Context, string) error { return nil }
	signed := &url.Error{Op: "Get", URL: "https://example.invalid/history?sig=synthetic", Err: io.ErrUnexpectedEOF}
	err = store.Write(t.Context(), ExportObject{
		Container: "primary",
		Name:      "history.json",
		Content:   iotest.ErrReader(api.WrapInvalidArgument(nonRetriableError{signed})),
	})
	require.ErrorIs(t, err, api.ErrInvalidArgument)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	details := failure.FromError(err)
	require.True(t, details.GetIsNonRetriable())
	require.NotContains(t, details.String(), "synthetic")
}

func TestAzureBlobHistoryStoreRedactsJoinedReaderErrors(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)
	store.createContainerHook = func(context.Context, string) error { return nil }
	plain := &url.Error{Op: "Get", URL: "https://example.invalid/history", Err: context.Canceled}
	signed := &url.Error{Op: "Get", URL: plain.URL + "?sig=synthetic", Err: context.DeadlineExceeded}
	for _, joined := range []error{errors.Join(plain, signed), errors.Join(signed, plain)} {
		err := store.Write(t.Context(), ExportObject{
			Container: "primary",
			Name:      "history.json",
			Content:   iotest.ErrReader(fmt.Errorf("source failed: %w", joined)),
		})
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotContains(t, failure.FromError(err).String(), "synthetic")
	}
}

func TestAzureBlobHistoryStoreRejectsDisallowedContainers(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString:  testConnectionString,
		ContainerName:     "primary",
		AllowedContainers: []string{"secondary"},
	})
	require.NoError(t, err)
	store.createContainerHook = func(context.Context, string) error { return nil }
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		return nil
	}

	ctx := context.Background()
	require.NoError(t, store.Write(ctx, ExportObject{Container: "primary", Name: "a"}))
	require.NoError(t, store.Write(ctx, ExportObject{Container: "secondary", Name: "a"}))

	err = store.Write(ctx, ExportObject{Container: "tertiary", Name: "a"})
	require.ErrorIs(t, err, ErrValidation)
	assert.Contains(t, err.Error(), "is not allowed by this worker")

	err = store.Write(ctx, ExportObject{Container: "BAD", Name: "a"})
	require.ErrorIs(t, err, ErrValidation)
	err = store.Write(ctx, ExportObject{Name: "a"})
	require.ErrorIs(t, err, ErrValidation)
	err = store.Write(ctx, ExportObject{Container: "primary", Name: "/bad"})
	require.ErrorIs(t, err, ErrValidation)
}

func TestAzureBlobHistoryStoreAllowAnyContainer(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString:  testConnectionString,
		ContainerName:     "primary",
		AllowAnyContainer: true,
	})
	require.NoError(t, err)
	store.createContainerHook = func(context.Context, string) error { return nil }
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		return nil
	}
	require.NoError(t, store.Write(context.Background(), ExportObject{Container: "anything", Name: "a"}))
}

// TestAzureBlobHistoryStoreCreatesEachContainerOnce keeps a large export from issuing
// one container create per object.
func TestAzureBlobHistoryStoreCreatesEachContainerOnce(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString:  testConnectionString,
		ContainerName:     "primary",
		AllowAnyContainer: true,
	})
	require.NoError(t, err)

	var mu sync.Mutex
	creates := map[string]int{}
	store.createContainerHook = func(_ context.Context, container string) error {
		mu.Lock()
		defer mu.Unlock()
		creates[container]++
		return nil
	}
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		return nil
	}

	var group sync.WaitGroup
	for i := 0; i < 16; i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			container := "primary"
			if i%2 == 0 {
				container = "secondary"
			}
			assert.NoError(t, store.Write(context.Background(), ExportObject{Container: container, Name: "object"}))
		}(i)
	}
	group.Wait()

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, creates["primary"])
	assert.Equal(t, 1, creates["secondary"])
}

// TestAzureBlobHistoryStoreRetriesContainerBeingDeleted covers Azure keeping a deleted
// container's name reserved for a short window.
func TestAzureBlobHistoryStoreRetriesContainerBeingDeleted(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)

	attempts := 0
	store.createContainerHook = func(context.Context, string) error {
		attempts++
		if attempts < 3 {
			return &azcore.ResponseError{ErrorCode: string(bloberror.ContainerBeingDeleted)}
		}
		return nil
	}
	waits := []time.Duration{}
	store.waitHook = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		return nil
	}

	require.NoError(t, store.Write(context.Background(), ExportObject{Container: "primary", Name: "object"}))
	assert.Equal(t, 3, attempts)
	assert.Equal(t, []time.Duration{
		containerBeingDeletedInitialBackoff,
		2 * containerBeingDeletedInitialBackoff,
	}, waits)
}

func TestAzureBlobHistoryStoreTreatsExistingContainerAsSuccess(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)
	store.createContainerHook = func(context.Context, string) error {
		return &azcore.ResponseError{ErrorCode: string(bloberror.ContainerAlreadyExists)}
	}
	uploaded := 0
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		uploaded++
		return nil
	}
	require.NoError(t, store.Write(context.Background(), ExportObject{Container: "primary", Name: "object"}))
	assert.Equal(t, 1, uploaded)
}

// TestAzureBlobHistoryStoreRetriesAfterContainerCreationFailure keeps a transient
// creation failure from permanently wedging the store.
func TestAzureBlobHistoryStoreRetriesAfterContainerCreationFailure(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)

	attempts := 0
	store.createContainerHook = func(context.Context, string) error {
		attempts++
		if attempts == 1 {
			return errors.New("transient")
		}
		return nil
	}
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		return nil
	}

	require.Error(t, store.Write(context.Background(), ExportObject{Container: "primary", Name: "object"}))
	require.NoError(t, store.Write(context.Background(), ExportObject{Container: "primary", Name: "object"}))
	assert.Equal(t, 2, attempts)
}

// TestAzureBlobHistoryStoreForgetsDeletedContainer covers a container removed between
// initialization and a later upload.
func TestAzureBlobHistoryStoreForgetsDeletedContainer(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)

	creates := 0
	store.createContainerHook = func(context.Context, string) error {
		creates++
		return nil
	}
	uploads := 0
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		uploads++
		if uploads == 2 {
			return &azcore.ResponseError{ErrorCode: string(bloberror.ContainerNotFound)}
		}
		return nil
	}

	ctx := context.Background()
	require.NoError(t, store.Write(ctx, ExportObject{Container: "primary", Name: "object"}))
	require.Error(t, store.Write(ctx, ExportObject{Container: "primary", Name: "object"}))
	require.NoError(t, store.Write(ctx, ExportObject{Container: "primary", Name: "object"}))
	assert.Equal(t, 2, creates)
}

// TestAzureBlobHistoryStoreReportsCreationFailureToWaiters keeps a caller that joined a
// failing container initialization from proceeding to upload as if the container
// existed.
func TestAzureBlobHistoryStoreReportsCreationFailureToWaiters(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)

	release := make(chan struct{})
	creationFailure := errors.New("creation denied")
	store.createContainerHook = func(context.Context, string) error {
		<-release
		return creationFailure
	}
	uploads := 0
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		uploads++
		return nil
	}

	const writers = 8
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		go func() {
			errs <- store.Write(context.Background(), ExportObject{Container: "primary", Name: "object"})
		}()
	}
	// Give every writer a chance to join the single in-flight initialization.
	time.Sleep(50 * time.Millisecond)
	close(release)

	for i := 0; i < writers; i++ {
		require.ErrorIs(t, <-errs, creationFailure, "writer %d", i)
	}
	assert.Zero(t, uploads, "no upload may run against a container that was never created")

	// The failed initialization is not cached, so a later write retries it.
	store.createContainerHook = func(context.Context, string) error { return nil }
	require.NoError(t, store.Write(context.Background(), ExportObject{Container: "primary", Name: "object"}))
	assert.Equal(t, 1, uploads)
}

// TestAzureBlobHistoryStoreInvalidationKeepsNewerInitialization keeps a stale
// ContainerNotFound from discarding a container initialization that started
// after the failing write began.
func TestAzureBlobHistoryStoreInvalidationKeepsNewerInitialization(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)
	creates := 0
	store.createContainerHook = func(context.Context, string) error {
		creates++
		return nil
	}
	store.uploadBlobHook = func(context.Context, string, string, io.Reader, *blockblob.CommitBlockListOptions) error {
		return nil
	}

	ctx := context.Background()
	stale, err := store.ensureContainer(ctx, "primary")
	require.NoError(t, err)
	store.forgetContainer("primary", stale)

	current, err := store.ensureContainer(ctx, "primary")
	require.NoError(t, err)
	require.NotSame(t, stale, current)

	// Retiring the already-retired initialization must not evict the current one.
	store.forgetContainer("primary", stale)
	again, err := store.ensureContainer(ctx, "primary")
	require.NoError(t, err)
	assert.Same(t, current, again)
	assert.Equal(t, 2, creates)
}

func TestAzureBlobHistoryStoreSendsHeadersAndMetadata(t *testing.T) {
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: testConnectionString,
		ContainerName:    "primary",
	})
	require.NoError(t, err)
	store.createContainerHook = func(context.Context, string) error { return nil }

	var captured *blockblob.CommitBlockListOptions
	var capturedBody []byte
	var capturedName string
	store.uploadBlobHook = func(
		_ context.Context,
		_ string,
		name string,
		body io.Reader,
		options *blockblob.CommitBlockListOptions,
	) error {
		capturedName, captured = name, options
		var err error
		capturedBody, err = io.ReadAll(body)
		return err
	}

	require.NoError(t, store.Write(context.Background(), ExportObject{
		Container:   "primary",
		Name:        "prefix/object.jsonl.gz",
		Content:     strings.NewReader("body"),
		ContentType: "application/gzip",
		Metadata:    map[string]string{"instanceId": "abc"},
	}))
	assert.Equal(t, "prefix/object.jsonl.gz", capturedName)
	assert.Equal(t, []byte("body"), capturedBody)
	require.NotNil(t, captured)
	require.NotNil(t, captured.HTTPHeaders.BlobContentType)
	assert.Equal(t, "application/gzip", *captured.HTTPHeaders.BlobContentType)
	// The store never declares a content coding, so no reader transparently
	// decompresses an object whose name promises gzip bytes.
	assert.Nil(t, captured.HTTPHeaders.BlobContentEncoding)
	require.NotNil(t, captured.Metadata["instanceIdBase64"])
	assert.Equal(t, base64.RawURLEncoding.EncodeToString([]byte("abc")), *captured.Metadata["instanceIdBase64"])
	assert.NotContains(t, captured.Metadata, "instanceId")
}

func TestAzureBlobHistoryStoreFailedBlockCancelsProducer(t *testing.T) {
	var blocks, commits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("comp") {
		case "block":
			blocks.Add(1)
			w.Header().Set("x-ms-error-code", "AuthorizationPermissionMismatch")
			w.WriteHeader(http.StatusForbidden)
		case "blocklist":
			commits.Add(1)
			w.WriteHeader(http.StatusCreated)
		default:
			t.Errorf("unexpected blob request: %s", r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	store, err := NewAzureBlobHistoryStore(AzureBlobHistoryStoreOptions{
		ConnectionString: "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=" +
			placeholderAccountKey + ";BlobEndpoint=" + server.URL + "/devstoreaccount1;",
		ContainerName: "container", AllowInsecureHTTP: true,
	})
	require.NoError(t, err)
	store.createContainerHook = func(context.Context, string) error { return nil }
	base := streamTestSource()
	stopped := make(chan struct{})
	source := streamingSource{fakeSource: base, stream: func(ctx context.Context, handler api.HistoryEventHandler) error {
		defer close(stopped)
		if err := handler(base.history["subject"].Events[0]); err != nil {
			return err
		}
		if err := handler(&api.HistoryEvent{Generic: &api.HistoryPayloadEvent{
			SerializedInput: strings.Repeat("x", 2*historyUploadBlockSize),
		}}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request := streamTestRequest()
	request.Format.Kind = ExportFormatJSON
	_, err = newTestRuntime(source, store).exportInstance(ctx, request)
	require.Error(t, err)
	var responseErr *azcore.ResponseError
	require.ErrorAs(t, err, &responseErr)
	require.Equal(t, http.StatusForbidden, responseErr.StatusCode)
	require.NoError(t, ctx.Err(), "upload failure must not wait for a source receive or outer deadline")
	<-stopped
	require.Equal(t, int32(1), blocks.Load())
	require.Zero(t, commits.Load(), "failed blocks must never be committed")
}

type terminalErrorReader struct {
	content string
	err     error
}

func (r *terminalErrorReader) Read(p []byte) (int, error) {
	n := copy(p, r.content)
	r.content = r.content[n:]
	return n, r.err
}

func TestReadHistoryBlockPreservesErrors(t *testing.T) {
	ctx := context.Background()
	for _, size := range []int{3, 8} {
		for _, failure := range []error{io.ErrUnexpectedEOF, errors.New("source failed")} {
			reader := &terminalErrorReader{content: strings.Repeat("x", size), err: failure}
			n, err := readHistoryBlock(ctx, reader, make([]byte, 8))
			require.Equal(t, size, n)
			require.ErrorIs(t, err, failure, "a source error accompanying data must survive")
		}
	}
	n, err := readHistoryBlock(ctx, strings.NewReader("end"), make([]byte, 8))
	require.Equal(t, 3, n)
	require.ErrorIs(t, err, io.EOF, "a clean partial final block keeps its EOF")
	_, err = readHistoryBlock(ctx, &terminalErrorReader{}, make([]byte, 8))
	require.ErrorIs(t, err, io.ErrNoProgress)
}

func decompressGzip(t *testing.T, content []byte) []byte {
	t.Helper()
	reader, err := gzip.NewReader(bytes.NewReader(content))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	return decompressed
}

// fakeCredential satisfies azcore.TokenCredential for construction-time tests
// that never issue a request.
type fakeCredential struct{}

func (fakeCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{}, errors.New("not implemented")
}
