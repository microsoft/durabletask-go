package bloberrors

import (
	"net"
	"net/http"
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
	body, err := runtime.Payload(resp)
	if err != nil {
		return nil, Sanitize(err)
	}
	code := resp.Header.Get("x-ms-error-code")
	if code == "" {
		code = responseCode(body)
	}
	return safeResponse(resp, req, code), nil
}

func signed(req *http.Request) bool {
	return req != nil && req.URL != nil && req.URL.Query().Has("sig")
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
