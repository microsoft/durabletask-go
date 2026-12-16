package largepayload

import (
	"context"

	"github.com/microsoft/durabletask-go/api"
)

// CompletionPolicy describes how the worker sends a work item's completion:
// the large-payload options it applies, if any, and the largest message it
// sends. Handlers that preflight message sizes read it from the context.
type CompletionPolicy struct {
	LargePayloads *api.LargePayloadOptions
	MaxBytes      int
}

type completionPolicyKey struct{}

// WithCompletionPolicy records policy on ctx.
func WithCompletionPolicy(ctx context.Context, policy CompletionPolicy) context.Context {
	return context.WithValue(ctx, completionPolicyKey{}, policy)
}

// CompletionPolicyFrom returns the policy recorded by WithCompletionPolicy.
func CompletionPolicyFrom(ctx context.Context) (CompletionPolicy, bool) {
	policy, ok := ctx.Value(completionPolicyKey{}).(CompletionPolicy)
	return policy, ok
}
