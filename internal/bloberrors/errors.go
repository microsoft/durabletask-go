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
	"github.com/microsoft/durabletask-go/api"
)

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
		// net/http quotes an invalid Location in plain text before CheckRedirect runs.
		if cause != nil && strings.HasPrefix(cause.Error(), "failed to parse Location header ") {
			cause, changed = errors.New("invalid redirect location"), true
		}
		endpoint := e.URL
		if i := strings.IndexAny(endpoint, "?#"); i >= 0 {
			endpoint = endpoint[:i]
		}
		if changed || endpoint != e.URL {
			return &url.Error{Op: e.Op, URL: endpoint, Err: cause}, true
		}
	case *azcore.ResponseError:
		resp := e.RawResponse
		if resp != nil && signed(resp.Request) {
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
			// The outermost wrapper's tree already answers for every wrapper below it.
			if inner, ok := cause.(*redacted); ok { //nolint:errorlint // Collapse directly nested stand-ins only.
				cause = inner.cause
			}
			return &redacted{cause: cause, orig: err}, true
		}
	}
	return err, false
}

// redacted stands in for a wrapper whose text and chain embed a signed URL.
// It answers errors.Is and the non-retriable marker from the original tree,
// which it never prints or returns. errors.As is deliberately not forwarded:
// it would hand back the unsanitized wrapper.
type redacted struct {
	cause error
	orig  error
}

func (e *redacted) Error() string { return e.cause.Error() }

func (e *redacted) Unwrap() error { return e.cause }

func (e *redacted) Is(target error) bool { return errors.Is(e.orig, target) }

func (e *redacted) NonRetriable() bool {
	marker, ok := errors.AsType[api.NonRetriable](e.orig)
	return ok && marker.NonRetriable()
}
