package durabletaskscheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/microsoft/durabletask-go/api"
	durabletaskclient "github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Client owns the management connection it creates.
type Client struct {
	*durabletaskclient.TaskHubGrpcClient

	connection *recreatingClientConn
	closeOnce  sync.Once
	closeErr   error
	converter  api.DataConverter
}

// NewClient creates an independently owned management connection and validates
// it with a deadline-bound Hello call.
// A nil logger uses [api.DefaultLogger]. clientOptions configure client
// behavior that Options does not cover, such as client.WithTracerProvider to
// enable client spans. Configure data conversion, large payloads, and the
// default version through Options rather than the equivalent client options;
// for example, ScheduledTasks always encodes with Options.DataConverter.
func NewClient(
	ctx context.Context,
	options *Options,
	logger api.Logger,
	clientOptions ...durabletaskclient.TaskHubGrpcClientOption,
) (*Client, error) {
	if logger == nil {
		logger = api.DefaultLogger()
	}
	prepared, err := prepareOptions(options)
	if err != nil {
		return nil, err
	}
	factory := func(ctx context.Context, _ *clientTransport) (*clientTransport, error) {
		connection, err := connect(&prepared, clientRole, "")
		if err != nil {
			return nil, err
		}
		helloCtx, cancel := context.WithTimeout(ctx, prepared.HelloTimeout)
		_, err = protos.NewTaskHubSidecarServiceClient(connection).Hello(helloCtx, &emptypb.Empty{})
		cancel()
		if err != nil {
			_ = connection.Close()
			return nil, fmt.Errorf("DTS client Hello failed: %w", err)
		}
		return &clientTransport{connection: connection, closer: connection}, nil
	}
	initial, err := factory(ctx, nil)
	if err != nil {
		return nil, err
	}
	connection := newRecreatingClientConn(
		initial,
		factory,
		prepared.ChannelRecreateFailureThreshold,
		prepared.ChannelRecreateMinInterval,
		logger,
	)
	configuredOptions := []durabletaskclient.TaskHubGrpcClientOption{
		durabletaskclient.WithLargePayloads(prepared.LargePayloads),
		durabletaskclient.WithDataConverter(prepared.DataConverter),
	}
	if prepared.Versioning != nil && prepared.Versioning.DefaultVersion != "" {
		configuredOptions = append(configuredOptions, durabletaskclient.WithDefaultVersion(prepared.Versioning.DefaultVersion))
	}
	configuredOptions = append(configuredOptions, clientOptions...)
	return &Client{
		TaskHubGrpcClient: durabletaskclient.NewTaskHubGrpcClient(connection, logger, configuredOptions...),
		connection:        connection,
		converter:         api.NormalizeDataConverter(prepared.DataConverter),
	}, nil
}

// StartWorkItemListener starts a worker borrowing the client's intake with DTS
// stream recovery enabled. Supply separate, caller-owned completion transports
// with [durabletaskclient.WithWorkerCompletionTransports].
func (c *Client) StartWorkItemListener(
	ctx context.Context,
	registry *task.TaskRegistry,
	options ...durabletaskclient.TaskHubGrpcWorkerOption,
) error {
	defaults := []durabletaskclient.TaskHubGrpcWorkerOption{durabletaskclient.WithWorkerReconnectOnUnconfirmedAbandonment(true)}
	return c.TaskHubGrpcClient.StartWorkItemListener(ctx, registry, append(defaults, options...)...)
}

func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		stopErr := c.StopWorkItemListener(shutdownCtx)
		cancel()
		c.closeErr = errors.Join(stopErr, c.connection.Close())
	})
	return c.closeErr
}
