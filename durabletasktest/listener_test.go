package durabletasktest_test

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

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
	_, err := durabletasktest.NewHost(t.Context(), nil, durabletasktest.WithListener(listener))
	require.Error(t, err)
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
