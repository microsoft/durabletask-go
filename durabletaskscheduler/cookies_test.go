package durabletaskscheduler

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

func cookieTestContext(c *schedulerCookies, method string, secure bool) context.Context {
	ctx := c.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: method})
	info := credentials.RequestInfo{Method: method}
	if secure {
		info.AuthInfo = credentials.TLSInfo{State: tls.ConnectionState{
			HandshakeComplete: true,
			VerifiedChains:    [][]*x509.Certificate{{{}}},
		}}
	}
	return credentials.NewContextWithRequestInfo(ctx, info)
}

func cookieValues(header string) map[string]string {
	values := make(map[string]string)
	for _, cookie := range (&http.Request{Header: http.Header{"Cookie": {header}}}).Cookies() {
		values[cookie.Name] = cookie.Value
	}
	return values
}

func TestSchedulerCookiesScopeAndUpdates(t *testing.T) {
	c, err := newSchedulerCookies("https://scheduler.example.com")
	require.NoError(t, err)
	uri := []string{"https://scheduler.example.com/TaskHubSidecarService"}
	ctx := cookieTestContext(c, "/TaskHubSidecarService/Hello", true)
	require.Empty(t, c.requestHeader(ctx, uri))
	c.HandleRPC(ctx, &stats.InHeader{Header: metadata.Pairs(
		"set-cookie", "test-route=first; Path=/; Secure",
		"set-cookie", "test-default=service",
		"set-cookie", "test-method=hello; Path=/TaskHubSidecarService/Hello",
		"set-cookie", "test-other=excluded; Path=/other",
		"set-cookie", "test-foreign=excluded; Domain=other.example.com; Path=/",
		"set-cookie", "test-suffix=excluded; Domain=com; Path=/",
		"set-cookie", "test-expired=excluded; Expires=Thu, 01 Jan 1970 00:00:00 GMT; Path=/",
		"set-cookie", "test-domain=included; Domain=example.com; Path=/",
	)})
	completion := cookieTestContext(c, "/TaskHubSidecarService/CompleteActivityTask", true)
	require.Equal(t, map[string]string{
		"test-route": "first", "test-default": "service", "test-domain": "included",
	}, cookieValues(c.requestHeader(completion, uri)))
	require.Equal(t, "hello", cookieValues(c.requestHeader(ctx, uri))["test-method"])
	unrelated := cookieTestContext(c, "/OtherService/Method", true)
	require.Equal(t, map[string]string{"test-route": "first", "test-domain": "included"},
		cookieValues(c.requestHeader(unrelated, uri)))

	c.HandleRPC(completion, &stats.InTrailer{Trailer: metadata.Pairs(
		"set-cookie", "test-route=updated; Path=/; Secure",
		"set-cookie", "test-default=deleted; Max-Age=0; Path=/TaskHubSidecarService",
	)})
	require.Equal(t, map[string]string{
		"test-route": "updated", "test-domain": "included",
	}, cookieValues(c.requestHeader(completion, uri)))
	explicit := metadata.Pairs("cookie", "test-route=caller; caller-only=preserved", "authorization", "caller-auth")
	completion = metadata.NewOutgoingContext(completion, explicit)
	require.Equal(t, map[string]string{"test-domain": "included"}, cookieValues(c.requestHeader(completion, uri)))
	require.Equal(t, []string{"test-route=caller; caller-only=preserved"}, explicit.Get("cookie"))
	require.Equal(t, []string{"caller-auth"}, explicit.Get("authorization"))
}

func TestSchedulerCookiesRejectUntrustedOrigin(t *testing.T) {
	for _, tt := range []struct {
		name     string
		endpoint string
		audience string
		secure   bool
		want     map[string]string
	}{
		{"TLS origin", "https://scheduler.example.com", "https://scheduler.example.com/Service", true, map[string]string{"plain": "ok", "secure": "ok"}},
		{"TLS explicit port", "https://scheduler.example.com:8443", "https://scheduler.example.com:8443/Service", true, map[string]string{"plain": "ok", "secure": "ok"}},
		{"IPv6 origin", "https://[::1]:8443", "https://[::1]:8443/Service", true, map[string]string{"plain": "ok", "secure": "ok"}},
		{"plaintext", "http://scheduler.example.com", "https://scheduler.example.com:80/Service", false, map[string]string{"plain": "ok"}},
		{"plaintext port 443", "http://scheduler.example.com:443", "https://scheduler.example.com/Service", false, map[string]string{"plain": "ok"}},
		{"unverified TLS", "https://scheduler.example.com", "https://scheduler.example.com/Service", false, map[string]string{}},
		{"different host", "https://scheduler.example.com", "https://other.example.com/Service", true, map[string]string{}},
		{"different port", "https://scheduler.example.com", "https://scheduler.example.com:8443/Service", true, map[string]string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := newSchedulerCookies(tt.endpoint)
			require.NoError(t, err)
			c.jar.SetCookies(c.origin, []*http.Cookie{
				{Name: "plain", Value: "ok", Path: "/"},
				{Name: "secure", Value: "ok", Path: "/", Secure: true},
			})
			ctx := cookieTestContext(c, "/Service/Hello", tt.secure)
			require.Equal(t, tt.want, cookieValues(c.requestHeader(ctx, []string{tt.audience})))
			c.HandleRPC(ctx, &stats.InHeader{Header: metadata.Pairs("set-cookie", "injected=value; Path=/")})
			if len(tt.want) == 0 {
				require.Len(t, c.jar.Cookies(c.origin), 2, "foreign or unverified responses cannot update the jar")
			}
			require.Empty(t, c.requestHeader(context.Background(), []string{tt.audience}), "custom transports have no SDK request tag")
		})
	}
}
