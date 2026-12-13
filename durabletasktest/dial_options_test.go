package durabletasktest_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/durabletasktest"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
)

// methods records the gRPC methods that a connection's interceptors saw.
type methods struct {
	mu   sync.Mutex
	seen []string
}

func (m *methods) add(method string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seen = append(m.seen, method)
}

func (m *methods) count(method string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, seen := range m.seen {
		if seen == method {
			n++
		}
	}
	return n
}

func (m *methods) list() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.seen)
}

// countingRegistry has a Greeting orchestration that calls a Hello activity,
// which counts its runs in ran.
func countingRegistry(t *testing.T, ran *atomic.Int32) *task.TaskRegistry {
	t.Helper()
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Hello", func(ctx task.ActivityContext) (any, error) {
		ran.Add(1)
		return "Hello!", nil
	}))
	require.NoError(t, r.AddOrchestratorN("Greeting", func(ctx *task.OrchestrationContext) (any, error) {
		var greeting string
		err := ctx.CallActivity("Hello").Await(&greeting)
		return greeting, err
	}))
	return r
}

func requireGreeting(t *testing.T, metadata *api.OrchestrationMetadata) {
	t.Helper()
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var greeting string
	require.NoError(t, metadata.ReadOutput(&greeting))
	assert.Equal(t, "Hello!", greeting)
}

func TestClientDialOptionsInterceptTheClientsCalls(t *testing.T) {
	var ran atomic.Int32
	var calls methods
	// The first start's reply is lost after the service created the instance.
	var lost atomic.Bool
	intercept := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		calls.add(method)
		err := invoker(ctx, method, req, reply, cc, opts...)
		if err == nil && method == protos.TaskHubSidecarService_StartInstance_FullMethodName && lost.CompareAndSwap(false, true) {
			return status.Error(codes.Unavailable, "reply lost")
		}
		return err
	}
	host := durabletasktest.New(t, countingRegistry(t, &ran),
		durabletasktest.WithClientDialOptions(grpc.WithChainUnaryInterceptor(intercept)))
	ctx := testContext(t)

	_, err := host.Client().ScheduleNewOrchestration(ctx, "Greeting", api.WithInstanceID("lost-reply"))
	require.Equal(t, codes.Unavailable, status.Code(err))

	// The service created the instance although its reply was lost.
	metadata, err := host.Client().WaitForOrchestrationCompletion(ctx, "lost-reply")
	require.NoError(t, err)
	requireGreeting(t, metadata)
	assert.Equal(t, int32(1), ran.Load())
	assert.Equal(t, 1, calls.count(protos.TaskHubSidecarService_StartInstance_FullMethodName))
	// The worker's calls don't use the client's dial options.
	assert.Zero(t, calls.count(protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName), calls.list())
	assert.Zero(t, calls.count(protos.TaskHubSidecarService_CompleteOrchestratorTask_FullMethodName), calls.list())
}

func TestWorkerDialOptionsInterceptTheWorkersCalls(t *testing.T) {
	var ran atomic.Int32
	var calls methods
	// The first activity completion fails before it reaches the service.
	var failed atomic.Bool
	intercept := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		calls.add(method)
		if method == protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName && failed.CompareAndSwap(false, true) {
			return status.Error(codes.Unavailable, "service unavailable")
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	host := durabletasktest.New(t, countingRegistry(t, &ran),
		durabletasktest.WithWorkerDialOptions(grpc.WithChainUnaryInterceptor(intercept)))

	// The worker retried the completion; the activity ran once.
	requireGreeting(t, run(t, host, "Greeting"))
	assert.Equal(t, int32(1), ran.Load())
	assert.Equal(t, 2, calls.count(protos.TaskHubSidecarService_CompleteActivityTask_FullMethodName))
	assert.Positive(t, calls.count(protos.TaskHubSidecarService_CompleteOrchestratorTask_FullMethodName))
	// The client's calls don't use the worker's dial options.
	assert.Zero(t, calls.count(protos.TaskHubSidecarService_StartInstance_FullMethodName), calls.list())
}

// connections counts the connections that a stats handler saw begin.
type connections struct{ begun atomic.Int32 }

func (c *connections) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }
func (c *connections) HandleRPC(context.Context, stats.RPCStats)                       {}
func (c *connections) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (c *connections) HandleConn(_ context.Context, s stats.ConnStats) {
	if _, ok := s.(*stats.ConnBegin); ok {
		c.begun.Add(1)
	}
}

// lostStream ends a work item stream as if the connection to the service had
// failed.
type lostStream struct {
	grpc.ClientStream
	cancel context.CancelFunc
}

func (s *lostStream) RecvMsg(any) error {
	s.cancel()
	return status.Error(codes.Unavailable, "stream lost")
}

func TestWorkerDialOptionsApplyToTheConnectionsOfAReconnectedWorker(t *testing.T) {
	var ran atomic.Int32
	var conns connections
	// For each work item stream that the worker opens, the number of its
	// connections that had begun by then.
	var mu sync.Mutex
	var begunAtStream []int32
	// The worker's first work item stream is lost; the worker reconnects.
	intercept := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if method != protos.TaskHubSidecarService_GetWorkItems_FullMethodName {
			return streamer(ctx, desc, cc, method, opts...)
		}
		mu.Lock()
		begunAtStream = append(begunAtStream, conns.begun.Load())
		first := len(begunAtStream) == 1
		mu.Unlock()
		if !first {
			return streamer(ctx, desc, cc, method, opts...)
		}
		ctx, cancel := context.WithCancel(ctx)
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			cancel()
			return nil, err
		}
		return &lostStream{ClientStream: stream, cancel: cancel}, nil
	}
	host := durabletasktest.New(t, countingRegistry(t, &ran), durabletasktest.WithWorkerDialOptions(
		grpc.WithChainStreamInterceptor(intercept), grpc.WithStatsHandler(&conns)))

	requireGreeting(t, run(t, host, "Greeting"))
	assert.Equal(t, int32(1), ran.Load())
	mu.Lock()
	defer mu.Unlock()
	// The worker opened its second work item stream, and every later one, on
	// new connections, which have the same dial options.
	require.GreaterOrEqual(t, len(begunAtStream), 2)
	assert.Positive(t, begunAtStream[0])
	assert.Greater(t, begunAtStream[1], begunAtStream[0])
}

func TestHostDialerTakesPrecedenceOverDialOptions(t *testing.T) {
	var ran atomic.Int32
	var dialed atomic.Int32
	unreachable := grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		dialed.Add(1)
		return nil, errors.New("unreachable")
	})
	host := durabletasktest.New(t, countingRegistry(t, &ran),
		durabletasktest.WithWorkerDialOptions(unreachable), durabletasktest.WithClientDialOptions(unreachable))

	requireGreeting(t, run(t, host, "Greeting"))
	assert.Zero(t, dialed.Load())
}
