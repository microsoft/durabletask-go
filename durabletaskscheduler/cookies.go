package durabletaskscheduler

import (
	"context"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"sync/atomic"

	"golang.org/x/net/publicsuffix"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

// schedulerCookies belongs to one logical SDK client or worker, not a physical
// connection. Only SDK-created transports install its credentials and stats hooks.
type schedulerCookies struct {
	origin *url.URL
	jar    *cookiejar.Jar
}

type cookieRequestKey struct{}

type cookieRequest struct {
	url atomic.Pointer[url.URL]
}

func newSchedulerCookies(endpoint string) (*schedulerCookies, error) {
	origin, err := normalizeEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	jar, err := cookiejar.New(&cookiejar.Options{PublicSuffixList: publicsuffix.List})
	if err != nil {
		return nil, err
	}
	return &schedulerCookies{origin: origin, jar: jar}, nil
}

// requestHeader runs inside the actual gRPC transport, after caller interceptors
// and authority overrides. Its URL is also used to attribute response cookies.
func (c *schedulerCookies) requestHeader(ctx context.Context, uri []string) string {
	request, ok := ctx.Value(cookieRequestKey{}).(*cookieRequest)
	if !ok || len(uri) != 1 {
		return ""
	}
	info, ok := credentials.RequestInfoFromContext(ctx)
	if !ok {
		return ""
	}
	if c.origin.Scheme == "https" {
		tlsInfo, ok := info.AuthInfo.(credentials.TLSInfo)
		if !ok || !tlsInfo.State.HandshakeComplete || len(tlsInfo.State.VerifiedChains) == 0 {
			return ""
		}
	}
	audience, err := url.Parse(uri[0])
	if err != nil || audience.Scheme != "https" || audience.User != nil ||
		audience.RawQuery != "" || audience.Fragment != "" ||
		!strings.EqualFold(audience.Hostname(), c.origin.Hostname()) {
		return ""
	}
	// gRPC's credential audience always uses https and omits port 443, even
	// on plaintext transports. Cookie security comes from the configured scheme.
	port := audience.Port()
	if port == "" {
		port = "443"
	}
	originPort := c.origin.Port()
	if originPort == "" {
		originPort = "443"
		if c.origin.Scheme == "http" {
			originPort = "80"
		}
	}
	if port != originPort {
		return ""
	}
	u := *c.origin
	u.Path = info.Method
	request.url.Store(&u)

	md, _ := metadata.FromOutgoingContext(ctx)
	explicit := (&http.Request{Header: http.Header{"Cookie": md.Get("cookie")}}).Cookies()
	header := &http.Request{Header: make(http.Header)}
	for _, cookie := range c.jar.Cookies(&u) {
		overridden := false
		for _, supplied := range explicit {
			if supplied.Name == cookie.Name {
				overridden = true
				break
			}
		}
		if !overridden {
			header.AddCookie(cookie)
		}
	}
	return header.Header.Get("Cookie")
}

func (*schedulerCookies) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	// gRPC tags each attempt separately, including transparent retries.
	return context.WithValue(ctx, cookieRequestKey{}, &cookieRequest{})
}

func (c *schedulerCookies) HandleRPC(ctx context.Context, event stats.RPCStats) {
	var md metadata.MD
	switch event := event.(type) {
	case *stats.InHeader:
		md = event.Header
	case *stats.InTrailer:
		md = event.Trailer
	default:
		return
	}
	request, ok := ctx.Value(cookieRequestKey{}).(*cookieRequest)
	if !ok {
		return
	}
	u := request.url.Load()
	if u == nil {
		return
	}
	response := &http.Response{Header: http.Header{"Set-Cookie": md.Get("set-cookie")}}
	c.jar.SetCookies(u, response.Cookies())
}

func (*schedulerCookies) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (*schedulerCookies) HandleConn(context.Context, stats.ConnStats) {}
