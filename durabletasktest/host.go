// Package durabletasktest runs orchestrations, activities, and entities in process for tests.
//
// A [Host] starts an in-memory Durable Task service, a worker for the
// orchestrators, activities, and entities in a [task.TaskRegistry], and a client
// connected to the same service. Communication uses an in-memory gRPC
// transport, so no network ports or external services are required. A test
// that needs a network address, for a worker in another process or for its
// own client or worker with interceptors or other dial options, gives the
// host a listener with [WithListener] and connects to [Host.Address]. Given a
// listener and no registry, the host serves only the service and runs no
// worker of its own, so the workers that connect to it take all the work.
//
//	registry := task.NewTaskRegistry()
//	registry.AddOrchestratorN("Greeting", greeting)
//	registry.AddActivityN("SayHello", sayHello)
//
//	host := durabletasktest.New(t, registry)
//	id, err := host.Client().ScheduleNewOrchestration(ctx, "Greeting")
//	...
//	metadata, err := host.Client().WaitForOrchestrationCompletion(ctx, id)
//
// Orchestrations run through the same worker, executor, and client code paths
// that production workers use. To isolate an orchestrator from external
// dependencies, register stub activities in the test's registry.
//
// Timers use the Go runtime clock. Tests can use testing/synctest to
// advance timers without waiting in real time.
// Failed orchestrations can be rewound with the same history-safety limitations
// as the production worker. Rewind enqueues recovery and preserves successful
// work; outstanding timers and activities are recovered. Activities can run
// again if their results are unavailable. Purged children without retained
// results are recreated without their previous history; conflicting child IDs
// prevent rewind. Histories without a committed execution start cannot be rewound.
// Durable entities are supported, including entity critical sections:
// signals and calls to a locked entity from outside its critical section wait
// until the lock is released.
// An entity operation is dispatched in a work item with the entity's state, so
// an operation's input and the entity's state must fit together in a 4 MiB
// work item.
// SignalEntity returns an error wrapping [api.ErrInvalidArgument] if a signal
// doesn't fit with the entity's current state. Calls that don't fit when they
// are dispatched fail; signals are dropped, and the host logs a warning, which
// [New] also reports with [testing.TB.Log].
// An entity batch whose result exceeds 4 MiB isn't applied, and its calls fail
// with the non-retriable error type EntityResultTooLarge.
// Entity query pages contain at most 100 entries and 64 MiB of serialized data;
// follow the continuation token to retrieve the remaining entities.
package durabletasktest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/internal/inmemory"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
)

const bufferSize = 64 << 10

const defaultCloseTimeout = 5 * time.Second

// defaultHelloTimeout is the worker's default Hello timeout, which also bounds
// the Hello of a host that runs no worker.
const defaultHelloTimeout = 30 * time.Second

// maxReceiveMessageSize matches the default receive limit of DTS connections.
// Like them, the host's connections set no send limit.
const maxReceiveMessageSize = 64 << 20

// Option configures a [Host].
type Option func(*options)

type options struct {
	logger              api.Logger
	workerOptions       []client.TaskHubGrpcWorkerOption
	clientOptions       []client.TaskHubGrpcClientOption
	reportDroppedSignal func(message string)
	listener            net.Listener
}

// WithLogger sets the logger used by the worker, client, and in-memory
// service. The service logs a warning when it drops an entity signal. By
// default, the host discards log output.
func WithLogger(logger api.Logger) Option {
	return func(o *options) { o.logger = logger }
}

// WithWorkerOptions adds options for the host's worker, such as a data
// converter or versioning settings.
func WithWorkerOptions(opts ...client.TaskHubGrpcWorkerOption) Option {
	return func(o *options) { o.workerOptions = append(o.workerOptions, opts...) }
}

// WithClientOptions adds options for the host's client, such as a data converter.
func WithClientOptions(opts ...client.TaskHubGrpcClientOption) Option {
	return func(o *options) { o.clientOptions = append(o.clientOptions, opts...) }
}

// WithListener serves the host's in-memory service on listener instead of
// the in-memory transport, so that clients and workers outside the host can
// connect to [Host.Address]: a worker in another process, or a test's own
// client or worker with interceptors or other dial options. The host's own
// client and worker connect through the listener too: they dial its address
// with a [net.Dialer], so it must be a TCP or Unix socket listener, and
// [NewHost] returns an error for a listener of another network, such as
// bufconn's. The host takes ownership of the listener: it closes it when the
// host closes, or when [NewHost] fails. If WithListener is given more than
// once, the host uses only the last listener, and it neither serves on nor
// closes the others.
//
// Connections are plaintext gRPC, as on the in-memory transport, so bind a
// loopback address, as net.Listen("tcp", "127.0.0.1:0") does. A wildcard bind
// such as ":0" reports an address such as "[::]:port", which Go clients dial
// but clients in other SDKs and tools may not. The host's own connections
// accept responses of up to 64 MiB, as DTS connections do; a client or worker
// that a test dials itself gets gRPC's 4 MiB default unless it sets
// grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64 << 20)), so large
// responses, such as history reads, can fail on it.
//
// When [NewHost] is given a registry, the host also runs its own worker,
// which by default accepts every work item. A worker outside the host then
// competes with it, and whichever of the two lacks a work item's
// registration fails it. Either give the host a nil registry, so that it
// serves only the service and runs no worker, or give both workers work-item
// filters with [client.WithAutoWorkItemFilters], through [WithWorkerOptions]
// for the host's worker.
//
// The .NET SDK's in-process test host always serves on a local TCP port,
// which DurableTaskTestHostOptions.Port chooses, and always runs its own
// worker. This host uses the in-memory transport unless it is given a
// listener, and with a listener and no registry it serves only the service,
// as the Python SDK's create_test_backend does.
func WithListener(listener net.Listener) Option {
	return func(o *options) { o.listener = listener }
}

// Host is an in-process Durable Task service with a client and, unless it
// serves only the service, a running worker.
type Host struct {
	backend  *inmemory.Server
	server   *grpc.Server
	listener net.Listener
	// dialContext connects to listener; address is the listener's address
	// when it is not the in-memory transport.
	dialContext func(context.Context, string) (net.Conn, error)
	address     string
	clientConn  *grpc.ClientConn
	client      *client.TaskHubGrpcClient
	worker      *client.TaskHubGrpcWorker
}

// New starts a [Host] for a test and closes it when the test and its subtests finish.
// It stops the test with [testing.TB.Fatal] if the host can't start. The host
// also reports entity signals that the service drops with [testing.TB.Log].
// As with [NewHost], the registry can be nil only with [WithListener].
func New(tb testing.TB, registry *task.TaskRegistry, opts ...Option) *Host {
	tb.Helper()
	logDroppedSignals := func(o *options) {
		o.reportDroppedSignal = func(message string) { tb.Log(message) }
	}
	host, err := NewHost(tb.Context(), registry, append([]Option{logDroppedSignals}, opts...)...)
	if err != nil {
		tb.Fatalf("failed to start durable task test host: %v", err)
	}
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
		defer cancel()
		if err := host.Close(ctx); err != nil {
			tb.Errorf("failed to close durable task test host: %v", err)
		}
	})
	return host
}

// NewHost starts an in-memory service and a worker for the registry. Call
// [Host.Close] to stop it. ctx bounds startup only.
//
// The registry can be nil only with [WithListener]. The host then serves only
// the service and runs no worker: workers that connect to [Host.Address] run
// the orchestrations, activities, and entities, and [Host.Client] schedules
// and manages them. With no worker of its own, whose start fails when the
// service doesn't answer, NewHost returns only once the service answers a
// Hello on the listener.
func NewHost(ctx context.Context, registry *task.TaskRegistry, opts ...Option) (*Host, error) {
	o := options{logger: api.NewSlogLogger(slog.New(slog.DiscardHandler))}
	for _, configure := range opts {
		configure(&o)
	}
	if registry == nil && o.listener == nil {
		return nil, errors.New("task registry is required unless the host is given a listener")
	}
	if o.listener != nil {
		if network := o.listener.Addr().Network(); !dialable(network) {
			closeListener(o.listener)
			return nil, fmt.Errorf("listener network %q is not supported: the host dials the listener's address, so it must be a TCP or Unix socket listener", network)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		closeListener(o.listener)
		return nil, err
	}

	h := &Host{
		backend: inmemory.NewServer(inmemory.WithLogger(o.logger),
			inmemory.WithDroppedSignalReporter(o.reportDroppedSignal)),
		server: grpc.NewServer(inmemory.ServerOptions()...),
	}
	if o.listener != nil {
		addr := o.listener.Addr()
		h.listener, h.address = o.listener, addr.String()
		h.dialContext = func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, addr.Network(), addr.String())
		}
	} else {
		inMemory := bufconn.Listen(bufferSize)
		h.listener = inMemory
		h.dialContext = func(ctx context.Context, _ string) (net.Conn, error) { return inMemory.DialContext(ctx) }
	}
	h.backend.Register(h.server)
	go func() { _ = h.server.Serve(h.listener) }()

	var err error
	h.clientConn, err = h.dial()
	if err != nil {
		h.stop()
		return nil, err
	}
	h.client = client.NewTaskHubGrpcClient(h.clientConn, o.logger, o.clientOptions...)
	if registry == nil {
		if err := h.hello(ctx); err != nil {
			h.stop()
			return nil, err
		}
		return h, nil
	}
	if err := h.startWorker(ctx, registry, o.logger, o.workerOptions); err != nil {
		h.stop()
		return nil, err
	}
	return h, nil
}

// hello sends the service the Hello that a worker sends when it starts, for a
// host that runs no worker: a host whose service doesn't answer, such as one
// given a listener that was closed before NewHost served on it, would
// otherwise start and serve nothing. ctx and the worker's default Hello
// timeout bound it; once ctx has ended, the error wraps ctx's.
func (h *Host) hello(ctx context.Context) error {
	helloCtx, cancel := context.WithTimeout(ctx, defaultHelloTimeout)
	defer cancel()
	_, err := protos.NewTaskHubSidecarServiceClient(h.clientConn).Hello(helloCtx, &emptypb.Empty{})
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	return fmt.Errorf("the test host's service did not answer a Hello on its listener: %w", err)
}

// startWorker starts the host's worker for the registry. If it fails, it
// leaves no worker running, and the caller stops the rest of the host.
func (h *Host) startWorker(ctx context.Context, registry *task.TaskRegistry, logger api.Logger, opts []client.TaskHubGrpcWorkerOption) error {
	factory := func(context.Context) (grpc.ClientConnInterface, io.Closer, error) {
		conn, err := h.dial()
		if err != nil {
			return nil, nil, err
		}
		return conn, conn, nil
	}
	worker, err := client.NewTaskHubGrpcWorkerWithConnectionFactory(factory, registry, logger, opts...)
	if err != nil {
		return fmt.Errorf("failed to create worker: %w", err)
	}
	startupCtx, finishStartup := newStartupContext(ctx)
	startErr := worker.Start(startupCtx)
	startupErr := finishStartup()
	if startErr != nil {
		if startupErr != nil {
			startErr = startupErr
		}
		return fmt.Errorf("failed to start worker: %w", startErr)
	}
	if startupErr != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
		defer cancel()
		_ = worker.Shutdown(closeCtx)
		return fmt.Errorf("failed to start worker: %w", startupErr)
	}
	h.worker = worker
	return nil
}

// dialable reports whether the host's own client and worker, which dial the
// listener's address with a net.Dialer, can open a stream connection to an
// address of the network.
func dialable(network string) bool {
	switch network {
	case "tcp", "tcp4", "tcp6", "unix":
		return true
	}
	return false
}

type startupContext struct {
	context.Context
	done chan struct{}

	mu       sync.Mutex
	err      error
	starting bool
}

func newStartupContext(parent context.Context) (*startupContext, func() error) {
	ctx := &startupContext{
		Context:  context.WithoutCancel(parent),
		done:     make(chan struct{}),
		starting: true,
	}
	stopParentCancel := context.AfterFunc(parent, func() {
		ctx.mu.Lock()
		defer ctx.mu.Unlock()
		if ctx.starting {
			ctx.cancelLocked(parent.Err())
		}
	})
	finish := func() error {
		ctx.mu.Lock()
		defer ctx.mu.Unlock()
		stopParentCancel()
		if err := parent.Err(); err != nil {
			ctx.cancelLocked(err)
		}
		ctx.starting = false
		return ctx.err
	}
	return ctx, finish
}

func (c *startupContext) Deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (c *startupContext) Done() <-chan struct{} {
	return c.done
}

func (c *startupContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *startupContext) cancelLocked(err error) {
	if c.err != nil {
		return
	}
	if err == nil {
		err = context.Canceled
	}
	c.err = err
	close(c.done)
}

func (h *Host) dial() (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(
		"passthrough:///durabletasktest",
		grpc.WithContextDialer(h.dialContext),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxReceiveMessageSize)),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create a connection to the test host: %w", err)
	}
	return conn, nil
}

func closeListener(listener net.Listener) {
	if listener != nil {
		_ = listener.Close()
	}
}

// Client returns a client connected to the host's in-memory service.
func (h *Host) Client() *client.TaskHubGrpcClient {
	return h.client
}

// Address returns the network address of the listener given with
// [WithListener], as its Addr method reports it, or "" when the host uses
// the in-memory transport.
func (h *Host) Address() string {
	return h.address
}

// Close stops the host's worker, if it runs one, and the in-memory service,
// and closes the listener given with [WithListener]. All orchestration state
// is discarded. If ctx ends before in-flight work items of the host's worker
// finish, they are canceled.
func (h *Host) Close(ctx context.Context) error {
	var err error
	if h.worker != nil {
		err = h.worker.Shutdown(ctx)
	}
	h.stop()
	return err
}

func (h *Host) stop() {
	h.backend.Close()
	if h.clientConn != nil {
		_ = h.clientConn.Close()
	}
	h.server.Stop()
	_ = h.listener.Close()
}
