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
// enable client spans. Data conversion always comes from Options, overriding
// client.WithDataConverter, so direct operations and ScheduledTasks encode
// payloads the same way. Large payloads and the default version set in Options
// likewise override the equivalent client options.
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
	// DTS defaults come before caller options so callers can override them.
	// Caller options come before the DTS-owned settings below so those take
	// precedence; ScheduledTasks must encode with the same converter.
	configuredOptions := []durabletaskclient.TaskHubGrpcClientOption{
		durabletaskclient.WithListenerReconnectOnUnconfirmedAbandonment(true),
	}
	configuredOptions = append(configuredOptions, clientOptions...)
	configuredOptions = append(configuredOptions, durabletaskclient.WithDataConverter(prepared.DataConverter))
	if prepared.LargePayloads != nil {
		configuredOptions = append(configuredOptions, durabletaskclient.WithLargePayloads(prepared.LargePayloads))
	}
	if prepared.Versioning != nil && prepared.Versioning.DefaultVersion != "" {
		configuredOptions = append(configuredOptions, durabletaskclient.WithDefaultVersion(prepared.Versioning.DefaultVersion))
	}
	return &Client{
		TaskHubGrpcClient: durabletaskclient.NewTaskHubGrpcClient(connection, logger, configuredOptions...),
		connection:        connection,
		converter:         api.NormalizeDataConverter(prepared.DataConverter),
	}, nil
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
