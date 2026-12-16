package tagcodec

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Earlier releases wrote context fields as plain tags with no namespace or
// encoding marker. They must still decode.
func TestDecodeContextFieldsReadsUnmarkedTags(t *testing.T) {
	fields := DecodeContextFields(map[string]string{
		"traceparent":                "00-abc-def-01",
		"tenant":                     "contoso",
		UserTagPrefix + "owner":      "user tag",
		ContextPrefix + "reserved":   "metadata",
		ContextFieldPrefix + "scope": "namespaced",
	})

	assert.Equal(t, map[string]string{
		"traceparent": "00-abc-def-01",
		"tenant":      "contoso",
		"scope":       "namespaced",
	}, fields)
}
