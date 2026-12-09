package durabletaskscheduler

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	durabletaskclient "github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/internal/inmemory"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type workerCompletionObservation struct {
	method   string
	metadata metadata.MD
	response *protos.ActivityResponse
}

type cookieObservation struct {
	method string
	peer   string
	md     metadata.MD
}

type cookieCallCredentials func(context.Context, ...string) (map[string]string, error)

func (c cookieCallCredentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return c(ctx, uri...)
}

func (cookieCallCredentials) RequireTransportSecurity() bool { return true }

type cookieTestServer struct {
	protos.UnimplementedTaskHubSidecarServiceServer
	observed         chan cookieObservation
	helloGate        chan struct{}
	disconnect       chan struct{}
	silent           bool
	retryInstance    bool
	hellos           atomic.Int32
	attempts         atomic.Int32
	instanceAttempts atomic.Int32
	serverName       atomic.Value
}

func (s *cookieTestServer) record(ctx context.Context, method string) metadata.MD {
	md, _ := metadata.FromIncomingContext(ctx)
	p, _ := peer.FromContext(ctx)
	s.observed <- cookieObservation{method: method, peer: p.Addr.String(), md: md}
	return md
}

func (s *cookieTestServer) Hello(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	md := s.record(ctx, "Hello")
	if s.helloGate != nil {
		select {
		case <-s.helloGate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	n := s.hellos.Add(1)
	header := metadata.Pairs("set-cookie", fmt.Sprintf("test-route=hello%d; Path=/; Secure", n))
	if cookieValues(strings.Join(md.Get("cookie"), "; "))["test-client"] == "" {
		header.Append("set-cookie", fmt.Sprintf("test-client=client%d; Path=/; Secure", n))
	}
	if err := grpc.SetHeader(ctx, header); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *cookieTestServer) GetWorkItems(_ *protos.GetWorkItemsRequest, stream protos.TaskHubSidecarService_GetWorkItemsServer) error {
	s.record(stream.Context(), "GetWorkItems")
	if !s.silent {
		if err := stream.SetHeader(metadata.Pairs("set-cookie", "test-stream=received; Path=/; Secure")); err != nil {
			return err
		}
		if err := stream.Send(&protos.WorkItem{
			CompletionToken: "test-token",
			Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
				Name: "echo", OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "test-instance"},
			}},
		}); err != nil {
			return err
		}
	}
	select {
	case <-s.disconnect:
		return status.Error(codes.Unavailable, "test reconnect")
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

func (s *cookieTestServer) CompleteActivityTask(ctx context.Context, _ *protos.ActivityResponse) (*protos.CompleteTaskResponse, error) {
	s.record(ctx, "CompleteActivityTask")
	switch n := s.attempts.Add(1); n % 3 {
	case 1:
		if err := grpc.SendHeader(ctx, metadata.Pairs("set-cookie", fmt.Sprintf("test-route=header%d; Path=/; Secure", n))); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "test header retry")
	case 2:
		if err := grpc.SetTrailer(ctx, metadata.Pairs("set-cookie", fmt.Sprintf("test-route=trailer%d; Path=/; Secure", n))); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "test trailer retry")
	default:
		return &protos.CompleteTaskResponse{}, nil
	}
}

func (s *cookieTestServer) GetInstance(ctx context.Context, _ *protos.GetInstanceRequest) (*protos.GetInstanceResponse, error) {
	s.record(ctx, "GetInstance")
	if s.retryInstance && s.instanceAttempts.Add(1) == 1 {
		if err := grpc.SetTrailer(ctx, metadata.Pairs(
			"set-cookie", "test-route=retry; Path=/; Secure",
			"set-cookie", "test-client=retry; Path=/; Secure",
		)); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "test credential retry")
	}
	return &protos.GetInstanceResponse{}, nil
}

func nextCookieObservation(t *testing.T, ctx context.Context, server *cookieTestServer, method string) cookieObservation {
	t.Helper()
	select {
	case observation := <-server.observed:
		require.Equal(t, method, observation.method)
		return observation
	case <-ctx.Done():
		t.Fatal("missing cookie test request")
		return cookieObservation{}
	}
}

func TestSchedulerCookieTransports(t *testing.T) {
	if os.Getenv("DTS_COOKIE_TLS_TEST") != "1" {
		command := exec.Command(os.Args[0], "-test.run=^TestSchedulerCookieTransports$", "-test.timeout=2m")
		command.Env = append(os.Environ(), "DTS_COOKIE_TLS_TEST=1")
		output, err := command.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return
	}
	t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",x509usefallbackroots=1")
	tlsConfig := audienceTestTLS()
	newServer := func(t *testing.T) (*cookieTestServer, *Options, context.Context) {
		t.Helper()
		server := &cookieTestServer{observed: make(chan cookieObservation, 64), disconnect: make(chan struct{})}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		serverTLS := tlsConfig.Clone()
		serverTLS.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			server.serverName.Store(hello.ServerName)
			return nil, nil
		}
		grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
		protos.RegisterTaskHubSidecarServiceServer(grpcServer, server)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = grpcServer.Serve(listener)
		}()
		t.Cleanup(func() {
			grpcServer.Stop()
			<-done
		})
		options := NewOptionsWithCredential("https://"+listener.Addr().String(), "cookie-test", &recordingCredential{})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancel)
		return server, options, ctx
	}

	t.Run("default worker retries and reconnect", func(t *testing.T) {
		server, options, ctx := newServer(t)
		server.helloGate = make(chan struct{})
		registry := task.NewTaskRegistry()
		require.NoError(t, registry.AddActivityN("echo", func(task.ActivityContext) (any, error) { return "done", nil }))
		worker, err := NewWorker(options, registry, nil,
			durabletaskclient.WithWorkerTransientRetryPolicy(3, time.Millisecond, time.Millisecond),
			durabletaskclient.WithWorkerReconnectBackoff(time.Millisecond, time.Millisecond))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, worker.Shutdown(ctx)) })
		started := make(chan error, 1)
		go func() { started <- worker.Start(ctx) }()
		hello := nextCookieObservation(t, ctx, server, "Hello")
		require.Empty(t, hello.md.Get("cookie"))
		select {
		case err := <-started:
			t.Fatalf("Start returned before Hello finished: %v", err)
		case observation := <-server.observed:
			t.Fatalf("request before Hello finished: %s", observation.method)
		case <-time.After(20 * time.Millisecond):
		}
		close(server.helloGate)
		require.NoError(t, <-started)
		allPeers := make(map[string]bool)
		for generation := range 2 {
			if generation > 0 {
				server.disconnect <- struct{}{}
				hello = nextCookieObservation(t, ctx, server, "Hello")
				require.Equal(t, "trailer2", cookieValues(strings.Join(hello.md.Get("cookie"), "; "))["test-route"])
			}
			allPeers[hello.peer] = true
			intake := nextCookieObservation(t, ctx, server, "GetWorkItems")
			require.Equal(t, hello.peer, intake.peer)
			intakeCookies := cookieValues(strings.Join(intake.md.Get("cookie"), "; "))
			require.Equal(t, fmt.Sprintf("hello%d", generation+1), intakeCookies["test-route"])
			require.Equal(t, "client1", intakeCookies["test-client"])
			peers := make(map[string]bool)
			for attempt := range 3 {
				completion := nextCookieObservation(t, ctx, server, "CompleteActivityTask")
				require.NotEqual(t, intake.peer, completion.peer, "completion must not use intake")
				peers[completion.peer], allPeers[completion.peer] = true, true
				cookies := cookieValues(strings.Join(completion.md.Get("cookie"), "; "))
				wantRoute := fmt.Sprintf("hello%d", generation+1)
				switch attempt {
				case 1:
					wantRoute = fmt.Sprintf("header%d", generation*3+1)
				case 2:
					wantRoute = fmt.Sprintf("trailer%d", generation*3+2)
				}
				require.Equal(t, wantRoute, cookies["test-route"])
				require.Equal(t, "received", cookies["test-stream"])
				require.Equal(t, "client1", cookies["test-client"])
				require.Equal(t, []string{"Bearer token"}, completion.md.Get("authorization"))
				require.Equal(t, intake.md.Get("workerid"), completion.md.Get("workerid"))
			}
			require.Len(t, peers, durabletaskclient.DefaultWorkerCompletionConnections)
		}
		require.Len(t, allPeers, 8, "each generation owns one intake and three completion connections")
	})

	t.Run("independent clients and authority", func(t *testing.T) {
		server, options, ctx := newServer(t)
		for i := range 2 {
			c, err := NewClient(ctx, options, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			hello := nextCookieObservation(t, ctx, server, "Hello")
			require.Empty(t, hello.md.Get("cookie"), "reusing Options must not share cookies")
			rpc := protos.NewTaskHubSidecarServiceClient(c.connection)
			_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{})
			require.NoError(t, err)
			observation := nextCookieObservation(t, ctx, server, "GetInstance")
			require.Equal(t, fmt.Sprintf("client%d", i*2+1), cookieValues(strings.Join(observation.md.Get("cookie"), "; "))["test-client"])
			_, err = rpc.Hello(ctx, &emptypb.Empty{}, grpc.CallAuthority("127.0.0.1:1"),
				grpc.PerRPCCredentials(cookieCallCredentials(func(context.Context, ...string) (map[string]string, error) {
					return nil, nil
				})))
			require.NoError(t, err)
			foreign := nextCookieObservation(t, ctx, server, "Hello")
			require.Empty(t, foreign.md.Get("cookie"), "an alternate authority must not receive SDK cookies")
			_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{})
			require.NoError(t, err)
			observation = nextCookieObservation(t, ctx, server, "GetInstance")
			require.Equal(t, fmt.Sprintf("hello%d", i*2+1), cookieValues(strings.Join(observation.md.Get("cookie"), "; "))["test-route"],
				"an alternate authority must not overwrite SDK cookies")
		}
	})

	t.Run("authority keeps only an explicit port", func(t *testing.T) {
		for _, tt := range []struct{ endpoint, authority, serverName string }{
			{"https://example.com", "example.com", "example.com"},
			{"https://example.com:8443", "example.com:8443", "example.com"},
			{"https://[::1]", "[::1]", ""},
			{"https://[::1]:8443", "[::1]:8443", ""},
		} {
			t.Run(tt.endpoint, func(t *testing.T) {
				server, options, ctx := newServer(t)
				address := strings.TrimPrefix(options.EndpointAddress, "https://")
				options.EndpointAddress = tt.endpoint
				options.dialer = func(ctx context.Context, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "tcp", address)
				}
				c, err := NewClient(ctx, options, nil)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				require.Equal(t, []string{tt.authority}, nextCookieObservation(t, ctx, server, "Hello").md.Get(":authority"))
				require.Equal(t, tt.serverName, server.serverName.Load(), "IP literals are not sent as SNI")
				_, err = protos.NewTaskHubSidecarServiceClient(c.connection).GetInstance(ctx, &protos.GetInstanceRequest{})
				require.NoError(t, err)
				observation := nextCookieObservation(t, ctx, server, "GetInstance")
				require.Equal(t, []string{tt.authority}, observation.md.Get(":authority"))
				require.Equal(t, "hello1", cookieValues(strings.Join(observation.md.Get("cookie"), "; "))["test-route"],
					"the authority must still match the cookie origin")
			})
		}
	})

	t.Run("authority host is verified", func(t *testing.T) {
		for _, endpoint := range []string{"https://wrong.example", "https://wrong.example:8443"} {
			t.Run(endpoint, func(t *testing.T) {
				server, options, ctx := newServer(t)
				address := strings.TrimPrefix(options.EndpointAddress, "https://")
				options.EndpointAddress = endpoint
				options.dialer = func(ctx context.Context, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "tcp", address)
				}
				_, err := NewClient(ctx, options, nil)
				require.ErrorContains(t, err, "not wrong.example")
				require.Equal(t, "wrong.example", server.serverName.Load())
				require.Empty(t, server.observed, "an unverified server must not receive calls")
			})
		}
	})

	t.Run("per-call credential cookie precedence", func(t *testing.T) {
		for _, tt := range []struct {
			name, method string
			interceptor  bool
		}{
			{"unary", "GetInstance", false},
			{"stream", "GetWorkItems", false},
			{"unary interceptor", "GetInstance", true},
			{"stream interceptor", "GetWorkItems", true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				server, options, ctx := newServer(t)
				supplied := map[string]string{
					"Cookie": "test-route=credential; caller-only=present", "test-credential": "preserved",
				}
				var calls atomic.Int32
				callCredentials := cookieCallCredentials(func(ctx context.Context, uri ...string) (map[string]string, error) {
					calls.Add(1)
					info, ok := credentials.RequestInfoFromContext(ctx)
					if !ok || info.Method != "/TaskHubSidecarService/"+tt.method ||
						len(uri) != 1 || uri[0] != options.EndpointAddress+"/TaskHubSidecarService" {
						return nil, fmt.Errorf("credentials must run with the actual transport context and audience")
					}
					return supplied, nil
				})
				callOptions := []grpc.CallOption{grpc.PerRPCCredentials(callCredentials)}
				if tt.interceptor {
					options.UnaryInterceptors = []grpc.UnaryClientInterceptor{
						func(ctx context.Context, method string, request, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
							if method == "/TaskHubSidecarService/"+tt.method {
								opts = append(opts, &grpc.PerRPCCredsCallOption{Creds: callCredentials})
							}
							return invoker(ctx, method, request, reply, cc, opts...)
						},
					}
					options.StreamInterceptors = []grpc.StreamClientInterceptor{
						func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
							return streamer(ctx, desc, cc, method, append(opts, grpc.PerRPCCredentials(callCredentials))...)
						},
					}
					callOptions = nil
				}
				c, err := NewClient(ctx, options, nil)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, c.Close()) })
				nextCookieObservation(t, ctx, server, "Hello")
				rpc := protos.NewTaskHubSidecarServiceClient(c.connection)
				callCtx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(ctx, "cookie", "context-only=preserved"))
				defer cancel()
				if tt.method == "GetInstance" {
					_, err = rpc.GetInstance(callCtx, &protos.GetInstanceRequest{}, callOptions...)
				} else {
					stream, streamErr := rpc.GetWorkItems(callCtx, &protos.GetWorkItemsRequest{}, callOptions...)
					require.NoError(t, streamErr)
					_, err = stream.Recv()
				}
				require.NoError(t, err)
				observation := nextCookieObservation(t, ctx, server, tt.method)
				header := strings.Join(observation.md.Get("cookie"), "; ")
				require.Equal(t, 1, strings.Count(header, "test-route="), "the jar must not duplicate the caller's cookie")
				require.Equal(t, map[string]string{
					"test-route": "credential", "test-client": "client1", "caller-only": "present", "context-only": "preserved",
				}, cookieValues(header))
				require.Equal(t, []string{"preserved"}, observation.md.Get("test-credential"))
				require.Equal(t, []string{"Bearer token"}, observation.md.Get("authorization"))
				require.EqualValues(t, 1, calls.Load(), "credentials must run once per attempt")
				require.Equal(t, map[string]string{
					"Cookie": "test-route=credential; caller-only=present", "test-credential": "preserved",
				}, supplied, "the caller's metadata map must not be modified")
			})
		}
	})

	t.Run("per-call credentials on retry", func(t *testing.T) {
		server, options, ctx := newServer(t)
		server.retryInstance = true
		c, err := NewClient(ctx, options, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		nextCookieObservation(t, ctx, server, "Hello")
		rpc := protos.NewTaskHubSidecarServiceClient(c.connection)
		var calls atomic.Int32
		callCredentials := cookieCallCredentials(func(context.Context, ...string) (map[string]string, error) {
			return map[string]string{"cookie": fmt.Sprintf("test-route=credential%d", calls.Add(1))}, nil
		})
		_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{}, grpc.PerRPCCredentials(callCredentials))
		require.NoError(t, err)
		require.EqualValues(t, 2, calls.Load(), "credentials must run exactly once on each retry attempt")
		for i, clientCookie := range []string{"client1", "retry"} {
			observation := nextCookieObservation(t, ctx, server, "GetInstance")
			header := strings.Join(observation.md.Get("cookie"), "; ")
			require.Equal(t, 1, strings.Count(header, "test-route="))
			require.Equal(t, map[string]string{
				"test-route": fmt.Sprintf("credential%d", i+1), "test-client": clientCookie,
			}, cookieValues(header))
		}
		_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{})
		require.NoError(t, err)
		observation := nextCookieObservation(t, ctx, server, "GetInstance")
		require.Equal(t, "retry", cookieValues(strings.Join(observation.md.Get("cookie"), "; "))["test-route"],
			"the jar must still receive response cookies when caller credentials override it")
	})

	t.Run("credential errors and last option", func(t *testing.T) {
		server, options, ctx := newServer(t)
		c, err := NewClient(ctx, options, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		nextCookieObservation(t, ctx, server, "Hello")
		rpc := protos.NewTaskHubSidecarServiceClient(c.connection)
		var calls atomic.Int32
		failing := grpc.PerRPCCredentials(cookieCallCredentials(func(context.Context, ...string) (map[string]string, error) {
			calls.Add(1)
			return nil, status.Error(codes.Unauthenticated, "caller credential failure")
		}))
		_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{}, failing)
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.Equal(t, "caller credential failure", status.Convert(err).Message())
		require.Empty(t, server.observed, "failed credentials must prevent the RPC")
		for _, last := range []grpc.CallOption{
			grpc.PerRPCCredentials(nil),
			grpc.PerRPCCredentials(cookieCallCredentials(func(context.Context, ...string) (map[string]string, error) {
				return nil, nil
			})),
		} {
			_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{}, failing, last)
			require.NoError(t, err)
			observation := nextCookieObservation(t, ctx, server, "GetInstance")
			cookies := cookieValues(strings.Join(observation.md.Get("cookie"), "; "))
			require.Equal(t, map[string]string{"test-route": "hello1", "test-client": "client1"}, cookies)
		}
		require.EqualValues(t, 1, calls.Load(), "only the last credential option may run")
	})

	t.Run("caller metadata and custom transports", func(t *testing.T) {
		server, options, ctx := newServer(t)
		custom, err := grpc.NewClient(strings.TrimPrefix(options.EndpointAddress, "https://"),
			grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, custom.Close()) })
		type redirectKey struct{}
		options.UnaryInterceptors = []grpc.UnaryClientInterceptor{
			func(ctx context.Context, method string, request, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				ctx = metadata.AppendToOutgoingContext(ctx, "test-interceptor", "preserved")
				if ctx.Value(redirectKey{}) == true {
					cc = custom
				}
				return invoker(ctx, method, request, reply, cc, opts...)
			},
		}
		options.StreamInterceptors = []grpc.StreamClientInterceptor{
			func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				if ctx.Value(redirectKey{}) == true {
					cc = custom
				}
				return streamer(ctx, desc, cc, method, opts...)
			},
		}
		c, err := NewClient(ctx, options, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		nextCookieObservation(t, ctx, server, "Hello")
		rpc := protos.NewTaskHubSidecarServiceClient(c.connection)
		explicit := metadata.Pairs("cookie", "test-route=caller; caller-only=present", "test-metadata", "preserved")
		callCtx := metadata.NewOutgoingContext(ctx, explicit)
		callCredentials := cookieCallCredentials(func(context.Context, ...string) (map[string]string, error) {
			return map[string]string{"cookie": "caller-credential=present", "test-credential": "preserved"}, nil
		})
		_, err = rpc.GetInstance(callCtx, &protos.GetInstanceRequest{}, grpc.PerRPCCredentials(callCredentials))
		require.NoError(t, err)
		observation := nextCookieObservation(t, ctx, server, "GetInstance")
		require.Equal(t, map[string]string{
			"test-route": "caller", "caller-only": "present", "test-client": "client1", "caller-credential": "present",
		}, cookieValues(strings.Join(observation.md.Get("cookie"), "; ")))
		require.Equal(t, 1, strings.Count(strings.Join(observation.md.Get("cookie"), "; "), "test-route="),
			"caller cookie names must not also be supplied by the jar")
		for _, key := range []string{"test-interceptor", "test-credential", "test-metadata"} {
			require.Equal(t, []string{"preserved"}, observation.md.Get(key))
		}
		require.Equal(t, []string{"Bearer token"}, observation.md.Get("authorization"))
		require.Equal(t, []string{"test-route=caller; caller-only=present"}, explicit.Get("cookie"))
		customCtx, cancel := context.WithCancel(context.WithValue(ctx, redirectKey{}, true))
		defer cancel()
		_, err = rpc.Hello(customCtx, &emptypb.Empty{}, grpc.PerRPCCredentials(callCredentials))
		require.NoError(t, err)
		observation = nextCookieObservation(t, ctx, server, "Hello")
		require.Equal(t, []string{"caller-credential=present"}, observation.md.Get("cookie"),
			"custom transports must receive only the caller's cookies")
		stream, err := rpc.GetWorkItems(customCtx, &protos.GetWorkItemsRequest{}, grpc.PerRPCCredentials(callCredentials))
		require.NoError(t, err)
		_, err = stream.Recv()
		require.NoError(t, err)
		observation = nextCookieObservation(t, ctx, server, "GetWorkItems")
		require.Equal(t, []string{"caller-credential=present"}, observation.md.Get("cookie"))
		_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{})
		require.NoError(t, err)
		observation = nextCookieObservation(t, ctx, server, "GetInstance")
		cookies := cookieValues(strings.Join(observation.md.Get("cookie"), "; "))
		require.Equal(t, map[string]string{"test-route": "hello1", "test-client": "client1"}, cookies,
			"custom transport responses must not update the SDK jar")

		ownedStream, err := rpc.GetWorkItems(ctx, &protos.GetWorkItemsRequest{}, grpc.PerRPCCredentials(callCredentials))
		require.NoError(t, err)
		_, err = ownedStream.Recv()
		require.NoError(t, err)
		nextCookieObservation(t, ctx, server, "GetWorkItems")
		inherited := ownedStream.Context()
		_, err = rpc.Hello(context.WithValue(inherited, redirectKey{}, true), &emptypb.Empty{}, grpc.PerRPCCredentials(callCredentials))
		require.NoError(t, err)
		observation = nextCookieObservation(t, ctx, server, "Hello")
		require.Equal(t, []string{"caller-credential=present"}, observation.md.Get("cookie"),
			"an inherited SDK stream context must not authorize cookies on a custom transport")
		_, err = rpc.GetInstance(inherited, &protos.GetInstanceRequest{})
		require.NoError(t, err)
		observation = nextCookieObservation(t, ctx, server, "GetInstance")
		cookies = cookieValues(strings.Join(observation.md.Get("cookie"), "; "))
		require.Equal(t, map[string]string{
			"test-route": "hello1", "test-client": "client1", "test-stream": "received",
		}, cookies, "a previous call's credentials must not suppress this call's jar")
	})

	t.Run("silent intake does not block startup", func(t *testing.T) {
		server, options, ctx := newServer(t)
		server.silent = true
		c, err := NewClient(ctx, options, nil)
		require.NoError(t, err)
		nextCookieObservation(t, ctx, server, "Hello")
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		for i := range 2 {
			worker, err := NewWorker(options, task.NewTaskRegistry(), nil)
			require.NoError(t, err)
			require.NoError(t, worker.Start(ctx))
			t.Cleanup(func() { require.NoError(t, worker.Shutdown(ctx)) })
			hello := nextCookieObservation(t, ctx, server, "Hello")
			require.Empty(t, hello.md.Get("cookie"), "workers must not share cookies with clients or other workers")
			intake := nextCookieObservation(t, ctx, server, "GetWorkItems")
			require.Equal(t, fmt.Sprintf("hello%d", i+2), cookieValues(strings.Join(intake.md.Get("cookie"), "; "))["test-route"])
		}
	})
}

func TestSchedulerCookieCredentialsRequireTLS(t *testing.T) {
	server := &cookieTestServer{observed: make(chan cookieObservation, 4)}
	listener, stop := startBufconnServer(t, server)
	t.Cleanup(stop)
	options, err := NewOptionsFromConnectionString("Endpoint=http://bufconn;TaskHub=default;Authentication=None")
	require.NoError(t, err)
	options.dialer = bufconnDialer(listener)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := NewClient(ctx, options, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	nextCookieObservation(t, ctx, server, "Hello")
	var calls atomic.Int32
	callCredentials := cookieCallCredentials(func(context.Context, ...string) (map[string]string, error) {
		calls.Add(1)
		return map[string]string{"cookie": "test-route=credential"}, nil
	})
	rpc := protos.NewTaskHubSidecarServiceClient(c.connection)
	_, err = rpc.GetInstance(ctx, &protos.GetInstanceRequest{}, grpc.PerRPCCredentials(callCredentials))
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Zero(t, calls.Load(), "secure credentials must not be evaluated on plaintext")
	require.Empty(t, server.observed, "insecure calls must not reach the server")
}

// Plaintext cookie origins match the audience gRPC derives from host:80.
func TestSchedulerPlaintextAuthorityKeepsTargetPort(t *testing.T) {
	for _, tt := range []struct{ endpoint, authority string }{
		{"http://example.com", "example.com:80"},
		{"http://example.com:8080", "example.com:8080"},
		{"http://[::1]", "[::1]:80"},
		{"http://[::1]:8080", "[::1]:8080"},
	} {
		t.Run(tt.endpoint, func(t *testing.T) {
			server := &cookieTestServer{observed: make(chan cookieObservation, 4)}
			listener, stop := startBufconnServer(t, server)
			t.Cleanup(stop)
			options, err := NewOptionsFromConnectionString("Endpoint=" + tt.endpoint + ";TaskHub=default;Authentication=None")
			require.NoError(t, err)
			options.dialer = bufconnDialer(listener)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c, err := NewClient(ctx, options, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			require.Equal(t, []string{tt.authority}, nextCookieObservation(t, ctx, server, "Hello").md.Get(":authority"))
		})
	}
}

// Client embeds *TaskHubGrpcClient: its value method set included the listener
// before DTS enabled stream recovery. Do not narrow that set to *Client.
var _ interface {
	StartWorkItemListener(context.Context, *task.TaskRegistry, ...durabletaskclient.TaskHubGrpcWorkerOption) error
} = Client{}

// Keep intake healthy. Only the first activity delivery's settlement RPCs
// fail; the in-memory service itself owns leases, redelivery and fresh tokens.
type settlementTestServer struct {
	*inmemory.Server
	completeCode  codes.Code
	abandonCode   codes.Code
	firstDelivery sync.Once
	firstToken    string
	intakes       atomic.Int32
	failedCalls   atomic.Int32
	abandons      atomic.Int32
}

func (s *settlementTestServer) GetWorkItems(req *protos.GetWorkItemsRequest, stream protos.TaskHubSidecarService_GetWorkItemsServer) error {
	s.intakes.Add(1)
	if err := stream.Send(&protos.WorkItem{Request: &protos.WorkItem_HealthPing{HealthPing: &protos.HealthPing{}}}); err != nil {
		return err
	}
	return s.Server.GetWorkItems(req, stream)
}

func (s *settlementTestServer) CompleteActivityTask(ctx context.Context, req *protos.ActivityResponse) (*protos.CompleteTaskResponse, error) {
	s.firstDelivery.Do(func() { s.firstToken = req.CompletionToken })
	if req.CompletionToken == s.firstToken {
		s.failedCalls.Add(1)
		return nil, status.Error(s.completeCode, "injected before settlement")
	}
	return s.Server.CompleteActivityTask(ctx, req)
}

func (s *settlementTestServer) AbandonTaskActivityWorkItem(ctx context.Context, req *protos.AbandonActivityTaskRequest) (*protos.AbandonActivityTaskResponse, error) {
	s.abandons.Add(1)
	if s.abandonCode == codes.OK {
		return s.Server.AbandonTaskActivityWorkItem(ctx, req)
	}
	return nil, status.Error(s.abandonCode, "injected before settlement")
}

func TestDTSWorkerRecoversUnsettledActivity(t *testing.T) {
	for _, tt := range []struct {
		name                string
		listener            bool
		complete, abandon   codes.Code
		completes, abandons int
	}{
		{name: "owned worker", complete: codes.Unavailable, abandon: codes.Unavailable, completes: 3, abandons: 3},
		{name: "borrowed listener", listener: true, complete: codes.Unavailable, abandon: codes.Unavailable, completes: 3, abandons: 3},
		{name: "confirmed abandonment", complete: codes.Unavailable, abandon: codes.OK, completes: 3, abandons: 1},
		{name: "masked completion with accepted abandon", complete: codes.NotFound, abandon: codes.OK, completes: 1, abandons: 1},
		{name: "masked completion and abandon", complete: codes.NotFound, abandon: codes.NotFound, completes: 1, abandons: 1},
		{name: "masked abandon", complete: codes.Unavailable, abandon: codes.NotFound, completes: 3, abandons: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := &settlementTestServer{Server: inmemory.NewServer(), completeCode: tt.complete, abandonCode: tt.abandon}
			defer server.Close()
			listener, stop := startBufconnServer(t, server)
			defer stop()
			options, err := NewOptionsFromConnectionString("Endpoint=http://bufconn;TaskHub=default;Authentication=None")
			require.NoError(t, err)
			options.dialer = bufconnDialer(listener)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c, err := NewClient(ctx, options, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, c.Close()) }()
			r := task.NewTaskRegistry()
			require.NoError(t, r.AddActivityN("echo", func(task.ActivityContext) (any, error) { return "done", nil }))
			require.NoError(t, r.AddOrchestratorN("run", func(ctx *task.OrchestrationContext) (any, error) {
				var output string
				err := ctx.CallActivity("echo").Await(&output)
				return output, err
			}))
			opts := []durabletaskclient.TaskHubGrpcWorkerOption{
				durabletaskclient.WithWorkerTransientRetryPolicy(3, time.Millisecond, time.Millisecond),
				durabletaskclient.WithWorkerReconnectBackoff(time.Millisecond, time.Millisecond),
			}
			if tt.listener {
				completion, err := connect(options, clientRole, "")
				require.NoError(t, err)
				defer func() { require.NoError(t, completion.Close()) }()
				opts = append(opts, durabletaskclient.WithWorkerCompletionTransports(completion))
				require.NoError(t, c.StartWorkItemListener(ctx, r, opts...))
				defer func() { require.NoError(t, c.StopWorkItemListener(context.Background())) }()
			} else {
				w, err := NewWorker(options, r, nil, opts...)
				require.NoError(t, err)
				require.NoError(t, w.Start(ctx))
				defer func() { require.NoError(t, w.Shutdown(context.Background())) }()
			}
			id, err := c.ScheduleNewOrchestration(ctx, "run")
			require.NoError(t, err)
			result, err := c.WaitForOrchestrationCompletion(ctx, id, api.WithFetchPayloads(true))
			require.NoError(t, err, "completion failures=%d, abandon calls=%d, intake streams=%d",
				server.failedCalls.Load(), server.abandons.Load(), server.intakes.Load())
			require.Equal(t, `"done"`, result.SerializedOutput)
			require.EqualValues(t, tt.completes, server.failedCalls.Load())
			require.EqualValues(t, tt.abandons, server.abandons.Load())
			if tt.abandon == codes.OK {
				require.EqualValues(t, 1, server.intakes.Load())
			} else {
				require.EqualValues(t, 2, server.intakes.Load())
			}
		})
	}
}

type workerCompletionOptionsServer struct {
	protos.UnimplementedTaskHubSidecarServiceServer
	observed   chan workerCompletionObservation
	disconnect chan struct{}
	intakes    atomic.Int32
}

func (s *workerCompletionOptionsServer) record(ctx context.Context, method string, response *protos.ActivityResponse) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.observed <- workerCompletionObservation{method: method, metadata: md, response: response}
}

func (s *workerCompletionOptionsServer) Hello(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	s.record(ctx, protos.TaskHubSidecarService_Hello_FullMethodName, nil)
	return &emptypb.Empty{}, nil
}

func (s *workerCompletionOptionsServer) GetWorkItems(request *protos.GetWorkItemsRequest, stream protos.TaskHubSidecarService_GetWorkItemsServer) error {
	s.intakes.Add(1)
	s.record(stream.Context(), protos.TaskHubSidecarService_GetWorkItems_FullMethodName, nil)
	if request.MaxConcurrentActivityWorkItems != 1000 || request.MaxConcurrentOrchestrationWorkItems != 1000 {
		return status.Error(codes.InvalidArgument, "execution limits changed")
	}
	for i := range 6 {
		if err := stream.Send(&protos.WorkItem{
			CompletionToken: "token",
			Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
				Name:                  "echo",
				TaskId:                int32(i),
				OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
			}},
		}); err != nil {
			return err
		}
	}
	select {
	case <-s.disconnect:
		return status.Error(codes.Unavailable, "test reconnect")
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

func (s *workerCompletionOptionsServer) CompleteActivityTask(ctx context.Context, response *protos.ActivityResponse) (*protos.CompleteTaskResponse, error) {
	s.record(ctx, protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName, response)
	return &protos.CompleteTaskResponse{}, nil
}

func (*workerCompletionOptionsServer) GetInstance(context.Context, *protos.GetInstanceRequest) (*protos.GetInstanceResponse, error) {
	return &protos.GetInstanceResponse{
		Exists:             true,
		OrchestrationState: &protos.OrchestrationState{Output: wrapperspb.String(strings.Repeat("x", 70*1024))},
	}, nil
}

func TestNewWorkerCompletionConnectionsPreservePreparedOptions(t *testing.T) {
	// Like the audience tests, isolate fallback roots in a subprocess instead
	// of modifying trust for other tests or installing a system certificate.
	if os.Getenv("DTS_COMPLETION_TLS_TEST") != "1" {
		command := exec.Command(os.Args[0], "-test.run=^TestNewWorkerCompletionConnectionsPreservePreparedOptions$", "-test.timeout=2m")
		command.Env = append(os.Environ(), "DTS_COMPLETION_TLS_TEST=1")
		output, err := command.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return
	}
	t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",x509usefallbackroots=1")
	server := &workerCompletionOptionsServer{
		observed:   make(chan workerCompletionObservation, 32),
		disconnect: make(chan struct{}, 1),
	}
	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(audienceTestTLS())))
	protos.RegisterTaskHubSidecarServiceServer(grpcServer, server)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = grpcServer.Serve(listener)
	}()
	defer func() {
		grpcServer.Stop()
		require.NoError(t, listener.Close())
		<-done
	}()

	credential := &recordingCredential{}
	options := NewOptionsWithCredential("https://127.0.0.1", "test-hub", credential)
	options.ResourceID = "api://completion-test/.DEFAULT/"
	options.WorkerID = "one-worker"
	options.UserAgent = "completion-test-agent"
	options.DataConverter = recreationDataConverter{}
	options.MaxReceiveMessageSize = 64 * 1024
	options.MaxSendMessageSize = 64 * 1024
	options.dialer = bufconnDialer(listener)
	connections := make(chan *grpc.ClientConn, 32)
	options.UnaryInterceptors = []grpc.UnaryClientInterceptor{
		func(ctx context.Context, method string, request, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOptions ...grpc.CallOption) error {
			connections <- cc
			return invoker(metadata.AppendToOutgoingContext(ctx, "test-unary", "preserved"), method, request, reply, cc, callOptions...)
		},
	}
	options.StreamInterceptors = []grpc.StreamClientInterceptor{
		func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, callOptions ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(metadata.AppendToOutgoingContext(ctx, "test-stream", "preserved"), desc, cc, method, callOptions...)
		},
	}
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddActivityN("echo", func(task.ActivityContext) (any, error) { return "done", nil }))
	worker, err := NewWorker(options, registry, nil,
		durabletaskclient.WithMaxConcurrentActivityWorkItems(1000),
		durabletaskclient.WithMaxConcurrentOrchestrationWorkItems(1000),
		durabletaskclient.WithWorkerReconnectBackoff(time.Millisecond, time.Millisecond))
	require.NoError(t, err)
	// A worker snapshots options once, including the credential and identity.
	options.ResourceID = "api://changed"
	options.WorkerID = "changed"
	options.UserAgent = "changed"
	options.MaxSendMessageSize = 128 * 1024
	options.UnaryInterceptors = nil
	require.Empty(t, recordedTokenOptions(credential), "authentication stays lazy before Start")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	require.NoError(t, worker.Start(ctx))
	defer func() { require.NoError(t, worker.Shutdown(ctx)) }()

	allConnections := make(map[*grpc.ClientConn]struct{})
	for generation := range 2 {
		counts := make(map[string]int)
		for range 8 {
			var observation workerCompletionObservation
			select {
			case observation = <-server.observed:
			case <-ctx.Done():
				t.Fatal("worker did not complete all test work")
			}
			counts[observation.method]++
			require.Equal(t, []string{"test-hub"}, observation.metadata.Get("taskhub"))
			require.Equal(t, []string{"one-worker"}, observation.metadata.Get("workerid"))
			require.Equal(t, []string{"completion-test-agent"}, observation.metadata.Get("x-user-agent"))
			require.Equal(t, []string{"Bearer token"}, observation.metadata.Get("authorization"))
			if observation.method == protos.TaskHubSidecarService_GetWorkItems_FullMethodName {
				require.Equal(t, []string{"preserved"}, observation.metadata.Get("test-stream"))
			} else {
				require.Equal(t, []string{"preserved"}, observation.metadata.Get("test-unary"))
			}
			if observation.response != nil {
				require.Equal(t, "recreated:done", observation.response.Result.GetValue())
			}
		}
		require.Equal(t, map[string]int{
			protos.TaskHubSidecarService_Hello_FullMethodName:                1,
			protos.TaskHubSidecarService_GetWorkItems_FullMethodName:         1,
			protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName: 6,
		}, counts)
		generationConnections := make(map[*grpc.ClientConn]struct{})
		for range 7 {
			select {
			case connection := <-connections:
				generationConnections[connection] = struct{}{}
				allConnections[connection] = struct{}{}
			case <-ctx.Done():
				t.Fatal("missing intercepted RPC")
			}
		}
		require.Len(t, generationConnections, 4, "one intake and three completion channels")
		require.Len(t, recordedTokenOptions(credential), 4*(generation+1))
		if generation == 0 {
			for connection := range generationConnections {
				client := protos.NewTaskHubSidecarServiceClient(connection)
				_, err = client.CompleteActivityTask(ctx, &protos.ActivityResponse{Result: wrapperspb.String(strings.Repeat("x", 70*1024))})
				require.Equal(t, codes.ResourceExhausted, status.Code(err), "send limits must match intake on every channel")
				_, err = client.GetInstance(ctx, &protos.GetInstanceRequest{})
				require.Equal(t, codes.ResourceExhausted, status.Code(err), "receive limits must match intake on every channel")
				<-connections
				<-connections
			}
			server.disconnect <- struct{}{}
		}
	}
	for _, recorded := range recordedTokenOptions(credential) {
		require.Equal(t, []string{"api://completion-test/.default"}, recorded.Scopes)
	}
	require.NoError(t, worker.Shutdown(ctx))
	require.EqualValues(t, 2, server.intakes.Load())
	require.Len(t, allConnections, 8)
	for connection := range allConnections {
		require.Equal(t, connectivity.Shutdown, connection.GetState(), "every owned channel must close after drain")
	}
}
