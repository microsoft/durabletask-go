package bloberrors

import (
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
)

// NewHTTPTransport gives each store its own connection pool without relying
// on a replaceable process-wide default transport.
func NewHTTPTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// Transport redacts failures before the SDK response logger sees them.
// A per-retry policy runs too late, after that logger has already run.
type Transport struct {
	Base policy.Transporter
}

// Do leaves outgoing requests and successful downloads untouched.
func (t Transport) Do(req *http.Request) (*http.Response, error) {
	resp, err := t.Base.Do(req)
	if err != nil {
		return nil, Sanitize(err)
	}
	if resp == nil || success(req.Method, resp.StatusCode) {
		return resp, nil
	}
	if !signed(req) && !signed(resp.Request) {
		return resp, nil
	}
	body, readErr := runtime.Payload(resp)
	code := resp.Header.Get("x-ms-error-code")
	if code == "" {
		code = responseCode(body)
	}
	safe := safeResponse(resp, req, code)
	if readErr != nil {
		// Returning only the error would hide Retry-After from the SDK. Keep the
		// response and let its body-download policy report the read failure.
		unread, failed := io.Pipe()
		_ = failed.CloseWithError(Sanitize(readErr))
		safe.Body = unread
	}
	return safe, nil
}

func signed(req *http.Request) bool {
	if req == nil || req.URL == nil {
		return false
	}
	for key := range req.URL.Query() {
		if strings.EqualFold(key, "sig") {
			return true
		}
	}
	return false
}

// Match azblob's Download and Create/Upload/StageBlock/CommitBlockList clients.
// An unexpected 2xx also becomes a logged ResponseError.
func success(method string, status int) bool {
	switch method {
	case http.MethodGet:
		return status == http.StatusOK || status == http.StatusPartialContent || status == http.StatusNotModified
	case http.MethodPut:
		return status == http.StatusCreated
	default:
		return false
	}
}
