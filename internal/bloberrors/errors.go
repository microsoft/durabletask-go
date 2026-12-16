// Package bloberrors keeps SAS credentials out of Azure Blob store failures.
package bloberrors

import (
	"cmp"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
)

// RedactSAS runs inside the SDK retry loop, before it logs transport errors
// and before it formats and logs the final response body.
type RedactSAS struct{}

// Do leaves outgoing requests and successful downloads untouched.
func (RedactSAS) Do(req *policy.Request) (*http.Response, error) {
	resp, err := req.Next()
	if err != nil {
		return resp, Sanitize(err)
	}
	if resp.StatusCode < http.StatusMultipleChoices || !req.Raw().URL.Query().Has("sig") {
		return resp, nil
	}
	code := resp.Header.Get("x-ms-error-code")
	if code == "" {
		body, err := runtime.Payload(resp)
		if err != nil {
			return nil, Sanitize(err)
		}
		code = responseCode(body)
	} else {
		runtime.Drain(resp)
	}
	return safeResponse(resp, req.Raw(), code), nil
}

// Older Storage responses can supply the error code only in the body.
// Keep it for bloberror.HasCode without forwarding the service message.
func responseCode(body []byte) string {
	type code struct {
		Code string `json:"code" xml:"Code"`
	}
	var result struct {
		code
		Error code `json:"error"`
		OData code `json:"odata.error"`
	}
	if json.Unmarshal(body, &result) == nil {
		return cmp.Or(result.Error.Code, result.OData.Code, result.Code)
	}
	var storageError code
	if xml.Unmarshal(body, &storageError) == nil {
		return strings.TrimSpace(storageError.Code)
	}
	return ""
}

var validCode = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

func safeResponse(resp *http.Response, req *http.Request, code string) *http.Response {
	endpoint := *req.URL
	endpoint.RawQuery, endpoint.Fragment, endpoint.RawFragment = "", "", ""
	endpoint.ForceQuery, endpoint.User = false, nil
	headers := make(http.Header)
	for _, key := range []string{"x-ms-request-id", "x-ms-client-request-id", "Date", "Retry-After", "Retry-After-Ms", "x-ms-retry-after-ms"} {
		if value := resp.Header.Get(key); value != "" {
			headers.Set(key, value)
		}
	}
	if validCode.MatchString(code) {
		headers.Set("x-ms-error-code", code)
	}
	return &http.Response{
		Request:    &http.Request{Method: req.Method, URL: &endpoint},
		StatusCode: resp.StatusCode,
		Status:     fmt.Sprintf("%d %s", resp.StatusCode, http.StatusText(resp.StatusCode)),
		Header:     headers,
		Body:       http.NoBody,
	}
}

// Sanitize replaces credential-bearing errors rather than wrapping them:
// durable failure details serialize each unwrapped cause separately.
func Sanitize(err error) error {
	clean, _ := sanitize(err)
	return clean
}

// Walk one layer at a time so a match in one branch never hides its siblings.
func sanitize(err error) (error, bool) {
	switch e := err.(type) { //nolint:errorlint // Inspect this node, not the first match anywhere in its tree.
	case *url.Error:
		cause, changed := sanitize(e.Err)
		endpoint := e.URL
		if i := strings.IndexAny(endpoint, "?#"); i >= 0 {
			endpoint = endpoint[:i]
		}
		if changed || endpoint != e.URL {
			return &url.Error{Op: e.Op, URL: endpoint, Err: cause}, true
		}
	case *azcore.ResponseError:
		resp := e.RawResponse
		if resp != nil && resp.Request != nil && resp.Request.URL != nil && resp.Request.URL.Query().Has("sig") {
			safe := safeResponse(resp, resp.Request, e.ErrorCode)
			return &azcore.ResponseError{
				ErrorCode:   safe.Header.Get("x-ms-error-code"),
				StatusCode:  e.StatusCode,
				RawResponse: safe,
			}, true
		}
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		var clean []error
		for i, child := range children {
			if replacement, changed := sanitize(child); changed {
				if clean == nil {
					clean = append([]error(nil), children...)
				}
				clean[i] = replacement
			}
		}
		if clean != nil {
			return errors.Join(clean...), true
		}
	case interface{ Unwrap() error }:
		if cause, changed := sanitize(e.Unwrap()); changed {
			return cause, true
		}
	}
	return err, false
}
