package largepayload

import "context"

type externalizationKey struct{}

// WithExternalization marks ctx as belonging to a work item whose payloads the
// worker externalizes before completing it. Handlers that preflight message
// sizes use it to defer to externalization instead of rejecting large payloads.
func WithExternalization(ctx context.Context) context.Context {
	return context.WithValue(ctx, externalizationKey{}, true)
}

// ExternalizationEnabled reports whether ctx was marked by WithExternalization.
func ExternalizationEnabled(ctx context.Context) bool {
	enabled, _ := ctx.Value(externalizationKey{}).(bool)
	return enabled
}
