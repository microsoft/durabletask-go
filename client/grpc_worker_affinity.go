package client

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/metadata"
)

const (
	// workerServicePath is the path prefix shared by every worker RPC. A cookie
	// is replayed only if its Path covers all of them.
	workerServicePath = "/TaskHubSidecarService"

	// These bounds limit what a service can make the worker replay on each RPC.
	maxAffinityCookies     = 8
	maxAffinityCookieBytes = 4096
)

type affinityCookie struct {
	pair    string // "name=value"
	expires time.Time
}

// workerAffinity holds the routing cookies that the service set in the initial
// response headers of one GetWorkItems stream. A load balancer can use such a
// cookie (for example ARRAffinity) to send follow-up calls to the instance that
// delivered a work item.
//
// The value belongs to one stream generation and is only applied to RPCs for
// work items delivered by that stream, on that generation's connections to the
// same endpoint. It is never shared with a later stream or another endpoint, so
// the Domain and Secure attributes are satisfied by construction and are not
// evaluated. Cookie names and values are never logged.
type workerAffinity struct {
	header   func() (metadata.MD, error)
	captured atomic.Bool
	cookies  atomic.Pointer[[]affinityCookie]
}

// capture stores the cookies from the stream's initial headers. Call it only
// after the stream delivered its first message: a delivered message implies the
// headers arrived, so reading them returns at once and startup never waits for
// them. Only the first call has an effect. Trailers and other RPCs are ignored.
func (a *workerAffinity) capture() {
	if a == nil || !a.captured.CompareAndSwap(false, true) {
		return
	}
	md, err := a.header()
	if err != nil {
		return
	}
	cookies := parseAffinityCookies(md.Get("set-cookie"), time.Now())
	a.cookies.Store(&cookies)
}

// outgoing returns ctx with the captured cookies attached to outgoing metadata,
// or ctx unchanged when there is nothing to send.
func (a *workerAffinity) outgoing(ctx context.Context) context.Context {
	if a == nil {
		return ctx
	}
	stored := a.cookies.Load()
	if stored == nil {
		return ctx
	}
	now := time.Now()
	pairs := make([]string, 0, len(*stored))
	for _, cookie := range *stored {
		if cookie.expires.IsZero() || cookie.expires.After(now) {
			pairs = append(pairs, cookie.pair)
		}
	}
	if len(pairs) == 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "cookie", strings.Join(pairs, "; "))
}

// parseAffinityCookies applies standard cookie handling to Set-Cookie header
// values: a later cookie replaces an earlier one with the same name, an expired
// or deleted cookie removes it, and malformed cookies or cookies whose Path does
// not cover the worker service are ignored. The count and total size are capped.
func parseAffinityCookies(values []string, now time.Time) []affinityCookie {
	var cookies []affinityCookie
	for _, value := range values {
		cookie, err := http.ParseSetCookie(value)
		if err != nil || cookie.Valid() != nil || !coversWorkerService(cookie.Path) {
			continue
		}
		name := cookie.Name + "="
		kept := cookies[:0]
		for _, existing := range cookies {
			if !strings.HasPrefix(existing.pair, name) {
				kept = append(kept, existing)
			}
		}
		cookies = kept
		expires := cookie.Expires
		if cookie.MaxAge > 0 {
			expires = now.Add(time.Duration(cookie.MaxAge) * time.Second)
		}
		if cookie.MaxAge < 0 || (cookie.MaxAge == 0 && !expires.IsZero() && !expires.After(now)) {
			continue
		}
		pair := (&http.Cookie{Name: cookie.Name, Value: cookie.Value, Quoted: cookie.Quoted}).String()
		if len(cookies) == maxAffinityCookies {
			continue
		}
		next := append(cookies, affinityCookie{pair: pair, expires: expires})
		if headerBytes(next) > maxAffinityCookieBytes {
			continue
		}
		cookies = next
	}
	return cookies
}

// headerBytes is the length of the Cookie header value for the given cookies.
func headerBytes(cookies []affinityCookie) int {
	total := 0
	for i, cookie := range cookies {
		if i > 0 {
			total += len("; ")
		}
		total += len(cookie.pair)
	}
	return total
}

// coversWorkerService reports whether a cookie Path applies to every worker RPC.
// An empty Path defaults to the path of the request that set the cookie, which
// is the service itself.
func coversWorkerService(path string) bool {
	path = strings.TrimSuffix(path, "/")
	return path == "" || path == workerServicePath
}
