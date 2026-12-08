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

func tlsPeerContext() context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{}})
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

func requireCalls(t *testing.T, calls []completionTestCall, methods []string, cookies []string) {
	t.Helper()
	require.Len(t, calls, len(methods))
	for i, call := range calls {
		require.Equal(t, methods[i], call.method)
		require.Equal(t, cookies, call.cookies, "call %d (%s)", i, call.method)
	}
}

// The service sets cookies in the initial stream headers. Startup does not wait
// for them: the test server only sends headers together with the first work
// item, which is after Start returns.
func TestWorkerAffinityCookiesAccompanyEveryRPCForStreamWork(t *testing.T) {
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
	want := []string{"test-affinity=abc123; test-region=east"}

	stream.commands <- completionTestActivity("completed")
	requireCalls(t, awaitAffinityCalls(t, server, 1),
		[]string{protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName}, want)

	stream.commands <- affinityTestOrchestration("orchestrated")
	requireCalls(t, awaitAffinityCalls(t, server, 2), []string{
		protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName,
		protos.TaskHubSidecarService_CompleteOrchestratorTask_FullMethodName,
	}, want)

	stream.commands <- completionTestActivity("retried")
	requireCalls(t, awaitAffinityCalls(t, server, 2), []string{
		protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName,
		protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName,
	}, want)

	stream.commands <- completionTestActivity("abandoned")
	requireCalls(t, awaitAffinityCalls(t, server, 2), []string{
		protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName,
		protos.TaskHubSidecarService_AbandonTaskActivityWorkItem_FullMethodName,
	}, want)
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

// Work from an earlier stream keeps using that stream's cookie after a newer
// stream connects, and the newer stream's work never inherits it.
func TestWorkerAffinityCookiesStayWithTheirStreamGeneration(t *testing.T) {
	for name, tc := range map[string]struct {
		second []string
		want   []string
	}{
		"newer stream sets its own cookie": {[]string{"test-affinity=second"}, []string{"test-affinity=second"}},
		"newer stream sets no cookie":      {nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			var oldAttempts atomic.Int32
			server := newAffinityTestServer([]string{"test-affinity=first"}, tc.second)
			server.complete = func(ctx context.Context, request *protos.ActivityResponse) error {
				if request.CompletionToken != "old" {
					return nil
				}
				if oldAttempts.Add(1) == 1 {
					select {
					case <-release:
						return status.Error(codes.Unavailable, "test transient failure")
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return status.Error(codes.InvalidArgument, "test rejected completion")
			}
			harness := newAffinityTLSHarness(t, server)
			startCompletionTestWorker(t, harness, 3, 1000)
			first := awaitCompletionTest(t, server.streams)

			first.commands <- completionTestActivity("old")
			oldCall := awaitCompletionTest(t, server.calls)
			require.Equal(t, []string{"test-affinity=first"}, oldCall.cookies)

			first.commands <- fakeWorkItemResult{err: status.Error(codes.Unavailable, "reconnect")}
			second := awaitCompletionTest(t, server.streams)
			second.commands <- completionTestActivity("new")
			newCall := awaitCompletionTest(t, server.calls)
			require.Equal(t, "new", newCall.token)
			require.Equal(t, tc.want, newCall.cookies)

			close(release)
			retry := awaitCompletionTest(t, server.calls)
			require.Equal(t, protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName, retry.method)
			abandon := awaitCompletionTest(t, server.calls)
			require.Equal(t, protos.TaskHubSidecarService_AbandonTaskActivityWorkItem_FullMethodName, abandon.method)
			for _, call := range []completionTestCall{retry, abandon} {
				require.Equal(t, "old", call.token)
				require.Equal(t, []string{"test-affinity=first"}, call.cookies, call.method)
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

// A service can only direct affinity cookies to connections that are verifiably
// the endpoint that set them, over TLS.
func TestWorkerAffinityIsNotSentOverPlaintext(t *testing.T) {
	server := newAffinityTestServer([]string{"test-affinity=abc123"})
	harness := newCompletionTestHarness(t, server)
	startCompletionTestWorker(t, harness, 3, 1000)
	stream := awaitCompletionTest(t, server.streams)

	stream.commands <- completionTestActivity("activity")
	stream.commands <- affinityTestOrchestration("orchestration")
	for _, call := range awaitAffinityCalls(t, server, 3) {
		require.Empty(t, call.cookies, call.method)
	}
}

func TestWorkerAffinityIsNotSentToOtherEndpoints(t *testing.T) {
	for name, configure := range map[string]func(*completionTestHarness){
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
			sawIntakeCall := false
			for _, call := range awaitAffinityCalls(t, server, 3) {
				if call.method == protos.TaskHubSidecarService_StreamInstanceHistory_FullMethodName {
					// The history stream uses the intake connection that set the cookie.
					sawIntakeCall = true
					require.Equal(t, []string{"test-affinity=abc123"}, call.cookies, call.method)
					continue
				}
				require.Empty(t, call.cookies, call.method)
			}
			require.True(t, sawIntakeCall)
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
		{"attributes are not replayed", []string{"test-affinity=abc123; Domain=example.test; Path=/; Secure; HttpOnly; SameSite=Lax"}, []string{"test-affinity=abc123"}},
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
			require.Equal(t, tc.want, pairs(parseAffinityCookies(tc.values, now)))
		})
	}

	t.Run("max-age sets expiry", func(t *testing.T) {
		cookies := parseAffinityCookies([]string{"test-a=1; Max-Age=60"}, now)
		require.Len(t, cookies, 1)
		require.Equal(t, now.Add(time.Minute), cookies[0].expires)
	})
	t.Run("header size is capped", func(t *testing.T) {
		// Two cookies of half the cap plus the "; " separator exceed it by two bytes.
		value := strings.Repeat("x", maxAffinityCookieBytes/2-len("test-a="))
		cookies := parseAffinityCookies([]string{"test-a=" + value, "test-b=" + value, "test-c=1"}, now)
		require.Len(t, cookies, 2)
		require.Equal(t, "test-a="+value, cookies[0].pair)
		require.Equal(t, "test-c=1", cookies[1].pair)
		require.LessOrEqual(t, headerBytes(cookies), maxAffinityCookieBytes)
	})
}
