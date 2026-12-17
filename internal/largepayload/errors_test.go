package largepayload

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/microsoft/durabletask-go/api"
	"github.com/stretchr/testify/require"
)

func TestFailureDetailsAreCompact(t *testing.T) {
	err := fmt.Errorf("%w: %s", api.ErrLargePayloadReference, strings.Repeat("é", 4096))
	for range 31 {
		err = fmt.Errorf("wrapped: %w", err)
	}
	require.True(t, IsPermanent(err))
	details := FailureDetails(err)
	require.True(t, details.IsNonRetriable)
	require.Equal(t, "LargePayloadPermanentFailure", details.ErrorType)
	require.LessOrEqual(t, len(details.ErrorMessage), maxFailureMessageBytes)
	require.True(t, utf8.ValidString(details.ErrorMessage))
	require.Nil(t, details.InnerFailure)

	short := FailureDetails(fmt.Errorf("%w: bad \xff name", api.ErrLargePayloadReference))
	require.True(t, utf8.ValidString(short.ErrorMessage))
	require.Contains(t, short.ErrorMessage, "bad  name")

	// Cancellation wins over a permanent cause.
	require.False(t, IsPermanent(fmt.Errorf("%w: %w", api.ErrLargePayloadReference, context.Canceled)))
}
