package durabletasktest_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/durabletasktest"
	"github.com/microsoft/durabletask-go/task"
)

func greetingRegistry(t *testing.T) *task.TaskRegistry {
	t.Helper()
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Greeting", func(ctx *task.OrchestrationContext) (any, error) {
		var greeting string
		err := ctx.CallActivity("SayHello", task.WithActivityInput("listener")).Await(&greeting)
		return greeting, err
	}))
	require.NoError(t, r.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
		var name string
		if err := ctx.GetInput(&name); err != nil {
			return nil, err
		}
		return "Hello, " + name + "!", nil
	}))
	return r
}

func listenTCP(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return listener
}

// listenToClose returns a loopback listener whose Accept fails after a minute
// instead of blocking, so a test that expects the host to close the listener
// fails, rather than hangs, when the host leaves it open.
func listenToClose(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	require.NoError(t, listener.SetDeadline(time.Now().Add(time.Minute)))
	return listener
}

func TestHostServesOnTheListenerItIsGiven(t *testing.T) {
	listener := listenTCP(t)
	host := durabletasktest.New(t, greetingRegistry(t), durabletasktest.WithListener(listener))
	require.Equal(t, listener.Addr().String(), host.Address())

	// The host's own client and worker reach the service through the listener.
	metadata := run(t, host, "Greeting")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	require.Equal(t, `"Hello, listener!"`, metadata.SerializedOutput)

	// A client that the test dials itself, here with an interceptor, reaches
	// the same service, and the host's worker runs what it schedules.
	var mu sync.Mutex
	var methods []string
	conn, err := grpc.NewClient(host.Address(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			mu.Lock()
			methods = append(methods, method)
			mu.Unlock()
			return invoker(ctx, method, req, reply, cc, opts...)
		}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	own := client.NewTaskHubGrpcClient(conn, api.NewSlogLogger(slog.New(slog.DiscardHandler)))
	ctx := testContext(t)
	id, err := own.ScheduleNewOrchestration(ctx, "Greeting")
	require.NoError(t, err)
	metadata, err = own.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	require.Equal(t, `"Hello, listener!"`, metadata.SerializedOutput)
	mu.Lock()
	defer mu.Unlock()
	require.Contains(t, methods, "/TaskHubSidecarService/StartInstance")
}

func TestHostWithoutAListenerHasNoAddress(t *testing.T) {
	host := durabletasktest.New(t, greetingRegistry(t))
	require.Empty(t, host.Address())
	metadata := run(t, host, "Greeting")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
}

func TestHostClosesTheListenerItIsGiven(t *testing.T) {
	listener := listenToClose(t)
	host, err := durabletasktest.NewHost(t.Context(), greetingRegistry(t), durabletasktest.WithListener(listener))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, host.Close(ctx))
	_, err = listener.Accept()
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestNewHostClosesTheListenerWhenItFails(t *testing.T) {
	listener := listenToClose(t)
	_, err := durabletasktest.NewHost(t.Context(), greetingRegistry(t), durabletasktest.WithListener(listener),
		durabletasktest.WithWorkerOptions(client.WithWorkerCompletionConnections(0)))
	require.ErrorContains(t, err, "failed to create worker")
	_, err = listener.Accept()
	require.ErrorIs(t, err, net.ErrClosed)

	listener = listenToClose(t)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = durabletasktest.NewHost(canceled, greetingRegistry(t), durabletasktest.WithListener(listener))
	require.ErrorIs(t, err, context.Canceled)
	_, err = listener.Accept()
	require.ErrorIs(t, err, net.ErrClosed)
}

// startOutsideWorker runs a worker for registry that connects to address, as a
// worker in another process would, and stops it when the test ends.
func startOutsideWorker(t *testing.T, address string, registry *task.TaskRegistry, opts ...client.TaskHubGrpcWorkerOption) {
	t.Helper()
	factory := func(context.Context) (grpc.ClientConnInterface, io.Closer, error) {
		conn, err := grpc.NewClient(address,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))
		if err != nil {
			return nil, nil, err
		}
		return conn, conn, nil
	}
	worker, err := client.NewTaskHubGrpcWorkerWithConnectionFactory(factory, registry,
		api.NewSlogLogger(slog.New(slog.DiscardHandler)), opts...)
	require.NoError(t, err)
	require.NoError(t, worker.Start(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, worker.Shutdown(ctx))
	})
}

func TestHostWithoutARegistryServesOnlyTheService(t *testing.T) {
	host := durabletasktest.New(t, nil, durabletasktest.WithListener(listenTCP(t)))
	// The host runs no worker, so the outside worker takes every work item. A
	// worker of the host's own, which would have none of these registrations,
	// would fail some of them.
	startOutsideWorker(t, host.Address(), greetingRegistry(t))
	for range 20 {
		metadata := run(t, host, "Greeting")
		require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
		require.Equal(t, `"Hello, listener!"`, metadata.SerializedOutput)
	}
}

func TestHostWithoutARegistryNeedsAListener(t *testing.T) {
	_, err := durabletasktest.NewHost(t.Context(), nil)
	require.ErrorContains(t, err, "task registry is required")
}

func TestNewHostWithoutARegistryFailsWhenTheServiceDoesNotAnswer(t *testing.T) {
	// A host's worker fails to start when the service doesn't answer it. A
	// host without a registry runs none and sends the Hello itself: given a
	// listener that is already closed, it serves nothing, and NewHost fails
	// instead of returning it.
	listener := listenTCP(t)
	require.NoError(t, listener.Close())
	_, err := durabletasktest.NewHost(t.Context(), nil, durabletasktest.WithListener(listener))
	require.ErrorContains(t, err, "did not answer a Hello on its listener")
}

// stallingListener accepts connections but serves none of them: Accept holds
// the first connection it accepts, after calling accepted, until the listener
// is closed.
type stallingListener struct {
	net.Listener
	accepted  func()
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *stallingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.accepted()
	<-l.closed
	_ = conn.Close()
	return nil, net.ErrClosed
}

func (l *stallingListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

func TestNewHostWithoutARegistryReturnsTheContextsErrorWhenItEndsDuringTheHello(t *testing.T) {
	// The Hello's connection is accepted but never served, and the context
	// ends once it is accepted, while the Hello waits for an answer.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listener := &stallingListener{Listener: listenTCP(t), accepted: cancel, closed: make(chan struct{})}
	_, err := durabletasktest.NewHost(ctx, nil, durabletasktest.WithListener(listener))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "did not answer a Hello on its listener")
}

func TestWorkersBesideTheHostsOwnTakeTheWorkTheirFiltersSelect(t *testing.T) {
	// The orchestrator is registered only on the host's worker and the
	// activity only on the outside worker. With work-item filters on both, each
	// worker receives only the work items it has registered.
	orchestrations := task.NewTaskRegistry()
	require.NoError(t, orchestrations.AddOrchestratorN("Greeting", func(ctx *task.OrchestrationContext) (any, error) {
		var greeting string
		err := ctx.CallActivity("SayHello", task.WithActivityInput("listener")).Await(&greeting)
		return greeting, err
	}))
	activities := task.NewTaskRegistry()
	require.NoError(t, activities.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
		var name string
		if err := ctx.GetInput(&name); err != nil {
			return nil, err
		}
		return "Hello, " + name + "!", nil
	}))
	host := durabletasktest.New(t, orchestrations, durabletasktest.WithListener(listenTCP(t)),
		durabletasktest.WithWorkerOptions(client.WithAutoWorkItemFilters()))
	startOutsideWorker(t, host.Address(), activities, client.WithAutoWorkItemFilters())
	for range 20 {
		metadata := run(t, host, "Greeting")
		require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
		require.Equal(t, `"Hello, listener!"`, metadata.SerializedOutput)
	}
}

func TestNewHostRefusesAListenerItCannotDial(t *testing.T) {
	// The host dials the listener's address with a net.Dialer, which can't
	// reach a bufconn listener, so NewHost fails at once instead of waiting
	// for its context to end.
	listener := bufconn.Listen(1 << 10)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := durabletasktest.NewHost(ctx, greetingRegistry(t), durabletasktest.WithListener(listener))
	require.ErrorContains(t, err, `listener network "bufconn" is not supported`)
	_, err = listener.Dial()
	require.Error(t, err, "NewHost should close the listener that it refuses")
}

func TestWithListenerGivenTwiceUsesOnlyTheLastListener(t *testing.T) {
	first, last := listenTCP(t), listenTCP(t)
	host := durabletasktest.New(t, greetingRegistry(t), durabletasktest.WithListener(first), durabletasktest.WithListener(last))
	require.Equal(t, last.Addr().String(), host.Address())
	metadata := run(t, host, "Greeting")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	// The host neither serves on nor closes the first listener.
	require.NoError(t, first.Close())
}
