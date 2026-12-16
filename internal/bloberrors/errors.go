// Package bloberrors keeps SAS credentials out of Azure Blob store failures.
package bloberrors

import (
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

// Sanitize replaces credential-bearing errors rather than wrapping them:
// durable failure details serialize each unwrapped cause separately.
func Sanitize(err error) error {
	for cause := err; cause != nil; {
		requestErr, ok := errors.AsType[*url.Error](cause)
		if !ok {
			break
		}
		if i := strings.IndexAny(requestErr.URL, "?#"); i >= 0 {
			return &url.Error{
				Op:  requestErr.Op,
				URL: requestErr.URL[:i],
				Err: Sanitize(requestErr.Err),
			}
		}
		cause = requestErr.Err
	}

	responseErr, ok := errors.AsType[*azcore.ResponseError](err)
	if !ok || responseErr.RawResponse == nil {
		return err
	}
	req := responseErr.RawResponse.Request
	if req == nil || req.URL == nil || !req.URL.Query().Has("sig") {
		return err
	}
	// The SDK caches the formatted response body, which can echo the
	// signed request. Rebuild the error with only safe diagnostic fields.
	endpoint := *req.URL
	endpoint.RawQuery, endpoint.Fragment, endpoint.RawFragment = "", "", ""
	endpoint.ForceQuery, endpoint.User = false, nil
	return &azcore.ResponseError{
		ErrorCode:  responseErr.ErrorCode,
		StatusCode: responseErr.StatusCode,
		RawResponse: &http.Response{
			Request:    &http.Request{Method: req.Method, URL: &endpoint},
			StatusCode: responseErr.StatusCode,
			Status:     http.StatusText(responseErr.StatusCode),
			Body:       http.NoBody,
		},
	}
}
