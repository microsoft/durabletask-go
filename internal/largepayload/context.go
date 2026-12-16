package largepayload

import (
	"context"

	"github.com/microsoft/durabletask-go/api"
)

type externalizationKey struct{}

// WithExternalization records on ctx the large-payload options the worker
// applies to a work item's completion. Handlers that preflight message sizes
// use them to project which payloads the completion carries inline.
func WithExternalization(ctx context.Context, options *api.LargePayloadOptions) context.Context {
	return context.WithValue(ctx, externalizationKey{}, options)
}

// ExternalizationOptions returns the options recorded by WithExternalization,
// or nil when the work item's payloads stay inline.
func ExternalizationOptions(ctx context.Context) *api.LargePayloadOptions {
	options, _ := ctx.Value(externalizationKey{}).(*api.LargePayloadOptions)
	return options
}
