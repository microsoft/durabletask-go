package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// newAffinityTLSHarness serves the test server over TLS with a throwaway
// self-signed certificate, so that streams count as protected.
func newAffinityTLSHarness(t *testing.T, server protos.TaskHubSidecarServiceServer) *completionTestHarness {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	certificate, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(certificate)
	serverCreds := credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}})
	harness := newCompletionTestHarness(t, server, grpc.Creds(serverCreds))
	harness.creds = credentials.NewTLS(&tls.Config{RootCAs: roots, ServerName: "localhost"})
	return harness
}

// affinityTestStream is the stream surface that workerAffinity reads.
type affinityTestStream struct {
	ctx    context.Context
	header func() (metadata.MD, error)
}

func (s affinityTestStream) Header() (metadata.MD, error) { return s.header() }
func (s affinityTestStream) Context() context.Context     { return s.ctx }

func tlsPeerContext() context.Context { return tlsPeerContextFor("") }

// tlsPeerContextFor describes a stream over a TLS connection that was verified
// for serverName.
func tlsPeerContextFor(serverName string) context.Context {
	info := credentials.TLSInfo{State: tls.ConnectionState{ServerName: serverName}}
	return peer.NewContext(context.Background(), &peer.Peer{AuthInfo: info})
}

func outgoingAffinityHeader(ctx context.Context) (string, bool) {
	header, ok := ctx.Value(affinityHeaderKey{}).(string)
	return header, ok
}

// wrappedConn is a transport that is not a *grpc.ClientConn, as a caller
// supplied wrapper would be.
type wrappedConn struct{ grpc.ClientConnInterface }

// affinityTestServer sets the configured Set-Cookie values in the initial
// headers of the nth GetWorkItems stream and records the Cookie metadata of
// every work item RPC. Cookie names and values here are synthetic.
type affinityTestServer struct {
	*completionTestServer
	streamCookies [][]string
	opened        atomic.Int32
	// holdHistory, when set, keeps the history stream of the "old" instance open
	// until it is closed, so that its work stays in flight.
	holdHistory chan struct{}
}

func newAffinityTestServer(streamCookies ...[]string) *affinityTestServer {
	return &affinityTestServer{completionTestServer: newCompletionTestServer(), streamCookies: streamCookies}
}

func (s *affinityTestServer) GetWorkItems(request *protos.GetWorkItemsRequest, stream protos.TaskHubSidecarService_GetWorkItemsServer) error {
	n := int(s.opened.Add(1)) - 1
	if n < len(s.streamCookies) && len(s.streamCookies[n]) > 0 {
		if err := stream.SetHeader(metadata.MD{"set-cookie": s.streamCookies[n]}); err != nil {
			return err
		}
	}
	return s.completionTestServer.GetWorkItems(request, stream)
}

func (s *affinityTestServer) StreamInstanceHistory(request *protos.StreamInstanceHistoryRequest, stream protos.TaskHubSidecarService_StreamInstanceHistoryServer) error {
	s.calls <- completionTestCall{
		method:    protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName,
		transport: completionTransportID(stream.Context()),
		token:     request.InstanceId,
		cookies:   incomingCookies(stream.Context()),
	}
	if s.holdHistory != nil && request.InstanceId == "old" {
		select {
		case <-s.holdHistory:
		case <-stream.Context().Done():
		}
	}
	return nil
}

func (s *affinityTestServer) CompleteOrchestratorTask(ctx context.Context, request *protos.OrchestratorResponse) (*protos.CompleteTaskResponse, error) {
	s.calls <- completionTestCall{
		method:    protos.TaskHubSidecarService_CompleteOrchestratorTask_FullMethodName,
		transport: completionTransportID(ctx),
		token:     request.CompletionToken,
		cookies:   incomingCookies(ctx),
	}
	return &protos.CompleteTaskResponse{}, nil
}

func affinityTestOrchestration(token string) fakeWorkItemResult {
	return fakeWorkItemResult{item: &protos.WorkItem{
		CompletionToken: token,
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId:               token,
			RequiresHistoryStreaming: true,
			NewEvents: []*protos.HistoryEvent{
				helpers.NewOrchestratorStartedEvent(),
				helpers.NewExecutionStartedEvent("orch", token, nil, nil, nil, nil),
			},
		}},
	}}
}

func awaitAffinityCalls(t *testing.T, server *affinityTestServer, n int) []completionTestCall {
	t.Helper()
	calls := make([]completionTestCall, 0, n)
	for len(calls) < n {
		calls = append(calls, awaitCompletionTest(t, server.calls))
	}
	return calls
}

// requireIntakeOnlyCookies checks that the history stream, which uses the
// connection that opened the work item stream, carries want, and that every
// completion and abandon call carries no cookie.
func requireIntakeOnlyCookies(t *testing.T, calls []completionTestCall, want []string) {
	t.Helper()
	history := 0
	for _, call := range calls {
		if call.method == protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName {
			history++
			require.Equal(t, want, call.cookies, call.method)
			continue
		}
		require.Empty(t, call.cookies, "call %s", call.method)
	}
	require.Positive(t, history, "no call used the intake connection")
}

// The service sets cookies in the initial stream headers. Startup does not wait
// for them: the test server only sends headers together with the first work
// item, which is after Start returns. The history stream goes over the
// connection that opened the work item stream and carries them. Completion,
// retry and abandon calls go over separate completion transports and do not.
func TestWorkerAffinityCookiesAreSentOnlyOnTheIntakeConnection(t *testing.T) {
	var attempts sync.Map
	server := newAffinityTestServer([]string{
		"test-affinity=abc123; Path=/; HttpOnly; Secure; SameSite=None",
		"test-region=east",
		"test-elsewhere=nope; Path=/elsewhere",
	})
	server.complete = func(_ context.Context, request *protos.ActivityResponse) error {
		counter, _ := attempts.LoadOrStore(request.CompletionToken, new(atomic.Int32))
		attempt := counter.(*atomic.Int32).Add(1)
		switch request.CompletionToken {
		case "retried":
			if attempt == 1 {
				return status.Error(codes.Unavailable, "test transient failure")
			}
		case "abandoned":
			return status.Error(codes.InvalidArgument, "test rejected completion")
		}
		return nil
	}
	harness := newAffinityTLSHarness(t, server)
	startCompletionTestWorker(t, harness, 3, 1000)
	stream := awaitCompletionTest(t, server.streams)

	stream.commands <- completionTestActivity("completed")
	stream.commands <- affinityTestOrchestration("orchestrated")
	stream.commands <- completionTestActivity("retried")
	stream.commands <- completionTestActivity("abandoned")
	// completed (1), orchestrated (2: history, completion), retried (2), abandoned (2)
	calls := awaitAffinityCalls(t, server, 7)
	requireIntakeOnlyCookies(t, calls, []string{"test-affinity=abc123; test-region=east"})
	methods := map[string]int{}
	for _, call := range calls {
		methods[call.method]++
	}
	require.Equal(t, 1, methods[protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName])
	require.Equal(t, 1, methods[protos.TaskHubSidecarService_CompleteOrchestratorTask_FullMethodName])
	require.Equal(t, 4, methods[protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName])
	require.Equal(t, 1, methods[protos.TaskHubSidecarService_AbandonTaskActivityWorkItem_FullMethodName])
}

func TestWorkerAffinityWithoutApplicableCookiesSendsNoCookie(t *testing.T) {
	for name, setCookies := range map[string][]string{
		"no header":        nil,
		"outside the path": {"test-affinity=abc123; Path=/elsewhere"},
		"malformed":        {"not a cookie", "=missing-name"},
		"deleted":          {"test-affinity=abc123", "test-affinity=; Max-Age=0"},
		"expired":          {"test-affinity=abc123; Expires=Mon, 02 Jan 2006 15:04:05 GMT"},
	} {
		t.Run(name, func(t *testing.T) {
			server := newAffinityTestServer(setCookies)
			harness := newAffinityTLSHarness(t, server)
			startCompletionTestWorker(t, harness, 3, 1000)
			stream := awaitCompletionTest(t, server.streams)

			stream.commands <- completionTestActivity("activity")
			stream.commands <- affinityTestOrchestration("orchestration")
			calls := awaitAffinityCalls(t, server, 3)
			for _, call := range calls {
				require.Empty(t, call.cookies, call.method)
			}
		})
	}
}

// Work from an earlier stream that is still in flight keeps that stream's
// cookie, and the newer stream's work never inherits it.
func TestWorkerAffinityCookiesStayWithTheirStreamGeneration(t *testing.T) {
	for name, tc := range map[string]struct {
		second []string
		want   []string
	}{
		"newer stream sets its own cookie": {[]string{"test-affinity=second"}, []string{"test-affinity=second"}},
		"newer stream sets no cookie":      {nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			server := newAffinityTestServer([]string{"test-affinity=first"}, tc.second)
			server.holdHistory = make(chan struct{})
			released := false
			release := func() {
				if !released {
					released = true
					close(server.holdHistory)
				}
			}
			t.Cleanup(release)
			harness := newAffinityTLSHarness(t, server)
			startCompletionTestWorker(t, harness, 3, 1000)
			first := awaitCompletionTest(t, server.streams)

			first.commands <- affinityTestOrchestration("old")
			oldCall := awaitCompletionTest(t, server.calls)
			require.Equal(t, protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName, oldCall.method)
			require.Equal(t, []string{"test-affinity=first"}, oldCall.cookies)

			// The old work item is still in flight when the second stream starts.
			first.commands <- fakeWorkItemResult{err: status.Error(codes.Unavailable, "reconnect")}
			second := awaitCompletionTest(t, server.streams)
			second.commands <- affinityTestOrchestration("new")
			newCall := awaitCompletionTest(t, server.calls)
			require.Equal(t, protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName, newCall.method)
			require.Equal(t, "new", newCall.token)
			require.Equal(t, tc.want, newCall.cookies)

			release()
			for _, call := range awaitAffinityCalls(t, server, 2) {
				require.Empty(t, call.cookies, call.method)
			}
		})
	}
}

func TestWorkerAffinityDoesNotReadHeadersUntilCapture(t *testing.T) {
	affinity := &workerAffinity{stream: affinityTestStream{ctx: tlsPeerContext(), header: func() (metadata.MD, error) {
		t.Error("headers were read before a message was received")
		return nil, nil
	}}}
	ctx := context.Background()
	require.Equal(t, ctx, affinity.outgoing(ctx))
	require.Equal(t, ctx, (*workerAffinity)(nil).outgoing(ctx))
}

func TestWorkerAffinityCapturesOnlyInitialHeaders(t *testing.T) {
	var reads atomic.Int32
	headers := metadata.Pairs("set-cookie", "test-affinity=first")
	affinity := &workerAffinity{stream: affinityTestStream{ctx: tlsPeerContext(), header: func() (metadata.MD, error) {
		reads.Add(1)
		return headers, nil
	}}}
	affinity.capture()
	headers = metadata.Pairs("set-cookie", "test-affinity=second")
	affinity.capture()
	require.EqualValues(t, 1, reads.Load())
	header, ok := outgoingAffinityHeader(affinity.outgoing(context.Background()))
	require.True(t, ok)
	require.Equal(t, "test-affinity=first", header)
}

func TestWorkerAffinityIgnoresStreamsWithoutTLS(t *testing.T) {
	for name, ctx := range map[string]context.Context{
		"no peer":            context.Background(),
		"peer without auth":  peer.NewContext(context.Background(), &peer.Peer{}),
		"non-TLS credential": peer.NewContext(context.Background(), &peer.Peer{AuthInfo: nonTLSAuthInfo{}}),
	} {
		t.Run(name, func(t *testing.T) {
			affinity := &workerAffinity{stream: affinityTestStream{ctx: ctx, header: func() (metadata.MD, error) {
				return metadata.Pairs("set-cookie", "test-affinity=abc123"), nil
			}}}
			affinity.capture()
			outgoing := context.Background()
			require.Equal(t, outgoing, affinity.outgoing(outgoing))
		})
	}
}

type nonTLSAuthInfo struct{}

func (nonTLSAuthInfo) AuthType() string { return "test" }

func TestWorkerAffinityOutgoingSkipsCookiesThatExpired(t *testing.T) {
	affinity := &workerAffinity{}
	cookies := []affinityCookie{
		{pair: "test-session=a", expires: time.Now().Add(-time.Second)},
		{pair: "test-affinity=b", expires: time.Now().Add(time.Hour)},
		{pair: "test-region=c"},
	}
	affinity.cookies.Store(&cookies)
	header, _ := outgoingAffinityHeader(affinity.outgoing(context.Background()))
	require.Equal(t, "test-affinity=b; test-region=c", header)

	cookies = []affinityCookie{{pair: "test-session=a", expires: time.Now().Add(-time.Second)}}
	affinity.cookies.Store(&cookies)
	_, ok := outgoingAffinityHeader(affinity.outgoing(context.Background()))
	require.False(t, ok)
}

// The Domain attribute is checked against the name that the TLS connection was
// verified for. The test certificate is valid for "localhost" only.
func TestWorkerAffinityHonorsCookieDomain(t *testing.T) {
	server := newAffinityTestServer([]string{
		"test-host-only=1",
		"test-same-domain=2; Domain=localhost; Secure",
		"test-leading-dot=3; Domain=.localhost",
		"test-other-domain=4; Domain=other.test",
		"test-suffix=5; Domain=host",
	})
	harness := newAffinityTLSHarness(t, server)
	startCompletionTestWorker(t, harness, 3, 1000)
	stream := awaitCompletionTest(t, server.streams)

	stream.commands <- affinityTestOrchestration("orchestration")
	requireIntakeOnlyCookies(t, awaitAffinityCalls(t, server, 2),
		[]string{"test-host-only=1; test-same-domain=2; test-leading-dot=3"})
}

func TestWorkerAffinityUsesTheVerifiedServerName(t *testing.T) {
	capture := func(host string, setCookie string) *workerAffinity {
		affinity := &workerAffinity{stream: affinityTestStream{ctx: tlsPeerContextFor(host), header: func() (metadata.MD, error) {
			return metadata.Pairs("set-cookie", setCookie), nil
		}}}
		affinity.capture()
		return affinity
	}
	header := func(affinity *workerAffinity) (string, bool) {
		return outgoingAffinityHeader(affinity.outgoing(context.Background()))
	}

	got, ok := header(capture("service.example.test", "test-affinity=abc123; Domain=example.test"))
	require.True(t, ok)
	require.Equal(t, "test-affinity=abc123", got)

	_, ok = header(capture("service.example.test", "test-affinity=abc123; Domain=other.test"))
	require.False(t, ok)

	// Without a verified name, only host-only cookies can be attributed to the endpoint.
	_, ok = header(capture("", "test-affinity=abc123; Domain=example.test"))
	require.False(t, ok)
	got, ok = header(capture("", "test-affinity=abc123"))
	require.True(t, ok)
	require.Equal(t, "test-affinity=abc123", got)
}

// A service can only direct affinity cookies to connections that are verifiably
// the endpoint that set them, over TLS.
func TestWorkerAffinityIsNotSentOverPlaintext(t *testing.T) {
	server := newAffinityTestServer([]string{"test-affinity=abc123; Secure", "test-host-only=1"})
	harness := newCompletionTestHarness(t, server)
	startCompletionTestWorker(t, harness, 3, 1000)
	stream := awaitCompletionTest(t, server.streams)

	stream.commands <- completionTestActivity("activity")
	stream.commands <- affinityTestOrchestration("orchestration")
	for _, call := range awaitAffinityCalls(t, server, 3) {
		require.Empty(t, call.cookies, call.method)
	}
}

// Target equality does not show that a completion transport reaches the same
// origin, for example when a caller supplies connections with other credentials
// or through a proxy. Completion transports never get the cookie, whether the
// caller borrowed them or a connection factory returned them.
func TestWorkerAffinityIsNotSentOnCompletionTransports(t *testing.T) {
	for name, configure := range map[string]func(*completionTestHarness){
		"factory connection to the same target": func(*completionTestHarness) {},
		"borrowed connection to the same target": func(h *completionTestHarness) {
			h.borrowed = true
		},
		"different target": func(h *completionTestHarness) { h.completionTarget = "passthrough:///other-endpoint" },
		"wrapped transport": func(h *completionTestHarness) {
			h.wrapCompletions = func(cc grpc.ClientConnInterface) grpc.ClientConnInterface { return &wrappedConn{cc} }
		},
	} {
		t.Run(name, func(t *testing.T) {
			server := newAffinityTestServer([]string{"test-affinity=abc123"})
			harness := newAffinityTLSHarness(t, server)
			configure(harness)
			startCompletionTestWorker(t, harness, 3, 1000)
			stream := awaitCompletionTest(t, server.streams)

			stream.commands <- completionTestActivity("activity")
			stream.commands <- affinityTestOrchestration("orchestration")
			calls := awaitAffinityCalls(t, server, 3)
			requireIntakeOnlyCookies(t, calls, []string{"test-affinity=abc123"})
			for _, call := range calls {
				if call.method != protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName {
					require.NotZero(t, call.transport, "completion calls use a separate transport")
				}
			}
		})
	}
}

func TestParseAffinityCookies(t *testing.T) {
	now := time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC)
	pairs := func(cookies []affinityCookie) []string {
		var out []string
		for _, cookie := range cookies {
			out = append(out, cookie.pair)
		}
		return out
	}
	many := make([]string, 0, maxAffinityCookies+2)
	var wantMany []string
	for i := 0; i < maxAffinityCookies+2; i++ {
		value := "test-" + string(rune('a'+i)) + "=1"
		many = append(many, value)
		if i < maxAffinityCookies {
			wantMany = append(wantMany, value)
		}
	}
	tests := []struct {
		name   string
		values []string
		want   []string
	}{
		{"none", nil, nil},
		{"plain", []string{"test-affinity=abc123"}, []string{"test-affinity=abc123"}},
		{"attributes are not replayed", []string{"test-affinity=abc123; Path=/; Secure; HttpOnly; SameSite=Lax"}, []string{"test-affinity=abc123"}},
		{"quoted value", []string{`test-affinity="a b"`}, []string{`test-affinity="a b"`}},
		{"service path", []string{"test-affinity=abc123; Path=/TaskHubSidecarService"}, []string{"test-affinity=abc123"}},
		{"service path with trailing slash", []string{"test-affinity=abc123; Path=/TaskHubSidecarService/"}, []string{"test-affinity=abc123"}},
		{"other path", []string{"test-affinity=abc123; Path=/Other"}, nil},
		{"path prefix of the service", []string{"test-affinity=abc123; Path=/TaskHub"}, nil},
		{"narrower path", []string{"test-affinity=abc123; Path=/TaskHubSidecarService/GetWorkItems"}, nil},
		{"malformed", []string{"", "garbage", "=value", "a b=1"}, nil},
		{"header injection", []string{"test-affinity=a\r\nCookie: other=b"}, nil},
		{"later cookie replaces earlier", []string{"test-a=1", "test-b=2", "test-a=3"}, []string{"test-b=2", "test-a=3"}},
		{"max-age zero deletes", []string{"test-a=1", "test-b=2", "test-a=; Max-Age=0"}, []string{"test-b=2"}},
		{"past expiry deletes", []string{"test-a=1", "test-a=; Expires=Mon, 02 Jan 2006 15:04:05 GMT"}, nil},
		{"past expiry is not stored", []string{"test-a=1; Expires=Mon, 02 Jan 2006 15:04:05 GMT"}, nil},
		{"future expiry", []string{"test-a=1; Expires=Fri, 02 Jan 2032 15:04:05 GMT"}, []string{"test-a=1"}},
		{"count is capped", many, wantMany},
		{"oversized cookie is skipped", []string{"test-big=" + strings.Repeat("x", maxAffinityCookieBytes), "test-a=1"}, []string{"test-a=1"}},
		{"oversized replacement keeps the existing cookie", []string{"test-a=1", "test-b=2", "test-a=" + strings.Repeat("x", maxAffinityCookieBytes)}, []string{"test-a=1", "test-b=2"}},
		{"replacement at the count cap succeeds", append(append([]string(nil), wantMany...), "test-a=9"), append(append([]string(nil), wantMany[1:]...), "test-a=9")},
		{"deletion after an oversized replacement still deletes", []string{"test-a=1", "test-a=" + strings.Repeat("x", maxAffinityCookieBytes), "test-a=; Max-Age=0"}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, pairs(parseAffinityCookies(tc.values, now, "service.example.test")))
		})
	}

	domainTests := []struct {
		name   string
		values []string
		host   string
		want   []string
	}{
		{"host-only cookie without a known host", []string{"test-a=1"}, "", []string{"test-a=1"}},
		{"same domain", []string{"test-a=1; Domain=service.example.test"}, "service.example.test", []string{"test-a=1"}},
		{"leading dot and case are ignored", []string{"test-a=1; Domain=.Example.TEST"}, "Service.Example.Test.", []string{"test-a=1"}},
		{"parent domain", []string{"test-a=1; Domain=example.test"}, "service.example.test", []string{"test-a=1"}},
		{"different domain", []string{"test-a=1; Domain=other.test"}, "service.example.test", nil},
		{"sibling domain", []string{"test-a=1; Domain=api.example.test"}, "service.example.test", nil},
		{"child domain", []string{"test-a=1; Domain=deep.service.example.test"}, "service.example.test", nil},
		{"suffix that is not a label boundary", []string{"test-a=1; Domain=ample.test"}, "service.example.test", nil},
		{"domain without a known host", []string{"test-a=1; Domain=example.test"}, "", nil},
		{"domain of an IP address host", []string{"test-a=1; Domain=0.0.1"}, "127.0.0.1", nil},
		{"same IP address", []string{"test-a=1; Domain=127.0.0.1"}, "127.0.0.1", []string{"test-a=1"}},
		{"different domain keeps the existing cookie", []string{"test-a=1", "test-a=2; Domain=other.test"}, "service.example.test", []string{"test-a=1"}},
		{"a deletion for another domain is ignored", []string{"test-a=1", "test-a=; Max-Age=0; Domain=other.test"}, "service.example.test", []string{"test-a=1"}},
		{"secure cookie", []string{"test-a=1; Secure"}, "service.example.test", []string{"test-a=1"}},
	}
	for _, tc := range domainTests {
		t.Run("domain/"+tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, pairs(parseAffinityCookies(tc.values, now, tc.host)))
		})
	}

	t.Run("max-age sets expiry", func(t *testing.T) {
		cookies := parseAffinityCookies([]string{"test-a=1; Max-Age=60"}, now, "")
		require.Len(t, cookies, 1)
		require.Equal(t, now.Add(time.Minute), cookies[0].expires)
	})
	t.Run("header size is capped", func(t *testing.T) {
		// Two cookies of half the cap plus the "; " separator exceed it by two bytes.
		value := strings.Repeat("x", maxAffinityCookieBytes/2-len("test-a="))
		cookies := parseAffinityCookies([]string{"test-a=" + value, "test-b=" + value, "test-c=1"}, now, "")
		require.Len(t, cookies, 2)
		require.Equal(t, "test-a="+value, cookies[0].pair)
		require.Equal(t, "test-c=1", cookies[1].pair)
		require.LessOrEqual(t, headerBytes(cookies), maxAffinityCookieBytes)
	})
}
