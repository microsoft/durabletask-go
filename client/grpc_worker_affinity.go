package client

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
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
	name    string
	pair    string // "name=value"
	expires time.Time
}

// affinityHeaderKey carries the Cookie header value through an RPC context from
// the worker to the transport that owns the endpoint. A context value, unlike
// outgoing metadata, is never sent by a connection that does not apply it.
type affinityHeaderKey struct{}

// workerAffinity holds the routing cookies that the service set in the initial
// response headers of one GetWorkItems stream. A load balancer can use such a
// cookie to send follow-up calls to the instance that delivered a work item.
//
// The value belongs to one stream generation. It is captured only from a stream
// that runs over TLS, and the generation's transport sends it only to the
// connection that opened the stream or to a connection with the same target. It
// is never shared with a later stream or another endpoint, so the Domain and
// Secure attributes are satisfied by construction and are not evaluated. Cookie
// names and values are never logged.
type workerAffinity struct {
	stream interface {
		Header() (metadata.MD, error)
		Context() context.Context
	}
	captured atomic.Bool
	cookies  atomic.Pointer[[]affinityCookie]
}

// capture stores the cookies from the stream's initial headers. Call it only
// after the stream delivered its first message: a delivered message implies the
// headers arrived, so reading them returns at once and startup never waits for
// them. Only the first call has an effect. Trailers and other RPCs are ignored,
// and a stream that is not protected by TLS yields no cookies.
func (a *workerAffinity) capture() {
	if a == nil || !a.captured.CompareAndSwap(false, true) {
		return
	}
	if p, ok := peer.FromContext(a.stream.Context()); !ok {
		return
	} else if _, tls := p.AuthInfo.(credentials.TLSInfo); !tls {
		return
	}
	md, err := a.stream.Header()
	if err != nil {
		return
	}
	cookies := parseAffinityCookies(md.Get("set-cookie"), time.Now())
	a.cookies.Store(&cookies)
}

// outgoing returns ctx carrying the captured cookies, or ctx unchanged when
// there is nothing to send. The workerCompletionTransport of the same stream
// generation turns them into a Cookie header for the connections it trusts.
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
	return context.WithValue(ctx, affinityHeaderKey{}, strings.Join(pairs, "; "))
}

// parseAffinityCookies applies standard cookie handling to Set-Cookie header
// values: a later cookie replaces an earlier one with the same name, an expired
// or deleted cookie removes it, and malformed cookies or cookies whose Path does
// not cover the worker service are ignored. The count and total size are capped;
// a replacement that would exceed a cap is ignored and the cookie it would
// replace stays.
func parseAffinityCookies(values []string, now time.Time) []affinityCookie {
	var cookies []affinityCookie
	for _, value := range values {
		cookie, err := http.ParseSetCookie(value)
		if err != nil || cookie.Valid() != nil || !coversWorkerService(cookie.Path) {
			continue
		}
		rest := make([]affinityCookie, 0, len(cookies)+1)
		for _, existing := range cookies {
			if existing.name != cookie.Name {
				rest = append(rest, existing)
			}
		}
		expires := cookie.Expires
		if cookie.MaxAge > 0 {
			expires = now.Add(time.Duration(cookie.MaxAge) * time.Second)
		}
		if cookie.MaxAge < 0 || (cookie.MaxAge == 0 && !expires.IsZero() && !expires.After(now)) {
			cookies = rest
			continue
		}
		pair := (&http.Cookie{Name: cookie.Name, Value: cookie.Value, Quoted: cookie.Quoted}).String()
		rest = append(rest, affinityCookie{name: cookie.Name, pair: pair, expires: expires})
		if len(rest) > maxAffinityCookies || headerBytes(rest) > maxAffinityCookieBytes {
			continue
		}
		cookies = rest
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
