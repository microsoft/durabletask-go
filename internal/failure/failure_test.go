package failure_test

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/failure"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestTaskFailedErrorConversionPreservesInnerFailure(t *testing.T) {
	inner := &api.FailureDetails{
		ErrorType:      "ActivityTaskNotFound",
		ErrorMessage:   "No activity task named 'missing' was found.",
		IsNonRetriable: true,
		Properties:     map[string]any{"attempt": float64(2)},
	}

	err := &task.TaskFailedError{
		TaskName:       "missing",
		TaskID:         7,
		FailureDetails: inner,
	}

	wire := failure.FromError(err)
	if wire.GetErrorType() != "TaskFailedException" {
		t.Fatalf("ErrorType = %q", wire.GetErrorType())
	}
	if wire.GetInnerFailure().GetErrorType() != string(inner.ErrorType) {
		t.Fatalf("inner ErrorType = %q", wire.GetInnerFailure().GetErrorType())
	}
	if !wire.GetIsNonRetriable() {
		t.Fatal("outer failure did not preserve non-retriable state")
	}

	roundTrip := failure.FromProto(wire)
	if roundTrip.InnerFailure == nil || roundTrip.InnerFailure.ErrorMessage != inner.ErrorMessage {
		t.Fatalf("round-trip failure = %#v", roundTrip)
	}
}

func TestWrappedDurableMarkersRemainVisible(t *testing.T) {
	inner := &task.VersionMismatchError{
		TaskVersion:   "2.0",
		WorkerVersion: "1.0",
		Strategy:      task.VersionMatchStrict,
	}

	wire := failure.FromError(fmt.Errorf("dispatch failed: %w", inner))
	if wire.GetErrorType() != string(api.ErrorTypeVersionMismatch) {
		t.Fatalf("ErrorType = %q", wire.GetErrorType())
	}
	if !wire.GetIsNonRetriable() {
		t.Fatal("wrapped non-retriable marker was lost")
	}
}

func TestFailurePropertiesProviderRoundTripsStructuredValues(t *testing.T) {
	when := time.Date(2026, time.August, 27, 12, 30, 0, 0, time.FixedZone("offset", -7*60*60))
	provider := api.ErrorPropertiesProviderFunc(func(error) map[string]any {
		return map[string]any{
			"attempt": 3,
			"when":    when,
			"nested":  map[string]any{"values": []any{"a", true, 4}},
		}
	})

	wire := failure.FromError(errors.New("boom"), provider)
	roundTrip := failure.FromProto(wire)
	if roundTrip.Properties["attempt"] != float64(3) {
		t.Fatalf("attempt = %#v", roundTrip.Properties["attempt"])
	}
	if got, ok := roundTrip.Properties["when"].(string); !ok || got != "dt:"+when.Format(time.RFC3339Nano) {
		t.Fatalf("when = %#v", roundTrip.Properties["when"])
	}
	nested, ok := roundTrip.Properties["nested"].(map[string]any)
	if !ok {
		t.Fatalf("nested = %#v", roundTrip.Properties["nested"])
	}
	if _, ok := nested["values"].([]any); !ok {
		t.Fatalf("nested values = %#v", nested["values"])
	}
}

func TestJoinedErrorsUseOneCauseAndAdditionalProperties(t *testing.T) {
	wire := failure.FromError(errors.Join(errors.New("primary"), errors.New("secondary")))

	if wire.GetInnerFailure().GetErrorMessage() != "primary" {
		t.Fatalf("inner failure = %#v", wire.GetInnerFailure())
	}
	additional := wire.GetProperties()["go.additionalErrors"].GetListValue()
	if additional == nil || len(additional.Values) != 1 {
		t.Fatalf("additional errors = %#v", additional)
	}
}

func TestFailurePropertiesRoundTripNilAndNestedValues(t *testing.T) {
	want := map[string]any{
		"nil":    nil,
		"nested": map[string]any{"values": []any{nil, "a", true, float64(4)}},
	}
	nested, err := structpb.NewValue(want["nested"])
	if err != nil {
		t.Fatal(err)
	}
	wire := &protos.TaskFailureDetails{
		Properties: map[string]*structpb.Value{"nil": nil, "nested": nested},
	}
	decoded := failure.FromProto(wire)
	if !reflect.DeepEqual(decoded.Properties, want) {
		t.Fatalf("decoded properties = %#v, want %#v", decoded.Properties, want)
	}
	roundTrip := failure.FromProto(failure.ToProto(decoded))
	if !reflect.DeepEqual(roundTrip.Properties, want) {
		t.Fatalf("round-trip properties = %#v, want %#v", roundTrip.Properties, want)
	}
}

func TestJoinedErrorsPromoteDurableFailure(t *testing.T) {
	taskErr := &task.TaskFailedError{
		TaskName: "activity",
		TaskID:   1,
		FailureDetails: &api.FailureDetails{
			ErrorType:      "ActivityTaskNotFound",
			ErrorMessage:   "missing",
			IsNonRetriable: true,
		},
	}

	wire := failure.FromError(errors.Join(errors.New("cleanup"), taskErr))
	if wire.GetErrorType() != "TaskFailedException" {
		t.Fatalf("failure = %#v", wire)
	}
	if wire.GetInnerFailure().GetErrorType() != "ActivityTaskNotFound" {
		t.Fatalf("durable chain = %#v", wire)
	}
}

func TestPropertiesHandleTypedNilStringer(t *testing.T) {
	var buffer *bytes.Buffer
	provider := api.ErrorPropertiesProviderFunc(func(error) map[string]any {
		return map[string]any{"buffer": buffer}
	})

	wire := failure.FromError(errors.New("boom"), provider)
	if wire.GetProperties()["buffer"].GetNullValue().String() != "NULL_VALUE" {
		t.Fatalf("buffer = %#v", wire.GetProperties()["buffer"])
	}
}

func TestPropertyBudgetAppliesAcrossFailureChain(t *testing.T) {
	properties := make(map[string]any, 100)
	for i := 0; i < 100; i++ {
		properties[fmt.Sprintf("property-%03d", i)] = "value"
	}
	provider := api.ErrorPropertiesProviderFunc(func(error) map[string]any {
		return properties
	})

	wire := failure.FromError(fmt.Errorf("outer: %w", errors.New("inner")), provider)
	propertyCount := 0
	truncationMarkers := 0
	for current := wire; current != nil; current = current.GetInnerFailure() {
		propertyCount += len(current.GetProperties())
		if current.GetProperties()["go.propertiesTruncated"].GetBoolValue() {
			truncationMarkers++
		}
	}
	if propertyCount > 65 {
		t.Fatalf("property count = %d", propertyCount)
	}
	if truncationMarkers != 1 {
		t.Fatalf("truncation markers = %d", truncationMarkers)
	}
}

type invalidUTF8PropertiesError struct{}

func (invalidUTF8PropertiesError) Error() string { return "bad body \xff\xfe" }

func (invalidUTF8PropertiesError) DurableTaskErrorType() api.ErrorType { return "Bad\xffType" }

func (invalidUTF8PropertiesError) DurableTaskStackTrace() string { return "frame \xc3" }

func (invalidUTF8PropertiesError) DurableTaskErrorProperties() map[string]any {
	return map[string]any{
		"key\xff": "value\xfe",
		"nested":  map[string]any{"inner\xff": []any{"item\xfe"}},
	}
}

func TestFromErrorReplacesInvalidUTF8(t *testing.T) {
	err := fmt.Errorf("wrapped \xff: %w", errors.Join(invalidUTF8PropertiesError{}, errors.New("other \xfe")))
	wire := failure.FromError(err)
	if _, marshalErr := proto.Marshal(wire); marshalErr != nil {
		t.Fatalf("failure details are not encodable: %v", marshalErr)
	}
	if got := wire.GetErrorMessage(); got != "wrapped \uFFFD: bad body \uFFFD\uFFFD\nother \uFFFD" {
		t.Fatalf("ErrorMessage = %q", got)
	}

	inner := wire.GetInnerFailure().GetInnerFailure()
	if inner.GetErrorType() != "Bad\uFFFDType" || inner.GetStackTrace().GetValue() != "frame \uFFFD" {
		t.Fatalf("inner failure = %v", inner)
	}
	if got := inner.GetProperties()["key\uFFFD"].GetStringValue(); got != "value\uFFFD" {
		t.Fatalf("property value = %q", got)
	}
	nested := inner.GetProperties()["nested"].GetStructValue().GetFields()["inner\uFFFD"]
	if got := nested.GetListValue().GetValues()[0].GetStringValue(); got != "item\uFFFD" {
		t.Fatalf("nested property value = %q", got)
	}

	if _, marshalErr := proto.Marshal(failure.ToProto(&api.FailureDetails{ErrorMessage: "bad \xff"})); marshalErr != nil {
		t.Fatalf("ToProto details are not encodable: %v", marshalErr)
	}
}

func TestLongInvalidUTF8IsBoundedAndValid(t *testing.T) {
	for name, message := range map[string]string{
		"invalid":        strings.Repeat("\xff", 1<<20),
		"valid then bad": strings.Repeat("é", 1<<19) + "\xff",
		"bad then valid": "\xff" + strings.Repeat("é", 1<<19),
	} {
		t.Run(name, func(t *testing.T) {
			wire := failure.FromError(errors.New(message))
			got := wire.GetErrorMessage()
			if !utf8.ValidString(got) {
				t.Fatal("ErrorMessage is not valid UTF-8")
			}
			if len(got) > 16*1024 || !strings.HasSuffix(got, "\n... truncated") {
				t.Fatalf("ErrorMessage length = %d, suffix %q", len(got), got[max(0, len(got)-20):])
			}
		})
	}

	wire := failure.ToProto(&api.FailureDetails{
		Properties: map[string]any{"large": strings.Repeat("\xff", 1<<20)},
	})
	if got := wire.GetProperties()["large"].GetStringValue(); got != "<property value truncated>" {
		t.Fatalf("large property = %q", got)
	}
}

func TestReplacedPropertyKeysDoNotOverwriteValidKeys(t *testing.T) {
	// "\x80" sorts before the U+FFFD encoding and "\xff" after it.
	for _, invalid := range []string{"\x80", "\xff"} {
		wire := failure.ToProto(&api.FailureDetails{Properties: map[string]any{
			"field\uFFFD":     "valid",
			"field" + invalid: "replaced",
			"nested": map[string]any{
				"inner\uFFFD":     "valid",
				"inner" + invalid: "replaced",
			},
		}})
		properties := wire.GetProperties()
		if got := properties["field\uFFFD"].GetStringValue(); got != "valid" {
			t.Fatalf("%q: top-level property = %q", invalid, got)
		}
		nested := properties["nested"].GetStructValue().GetFields()
		if got := nested["inner\uFFFD"].GetStringValue(); got != "valid" || len(nested) != 1 {
			t.Fatalf("%q: nested properties = %v", invalid, nested)
		}
		if !properties["go.propertiesTruncated"].GetBoolValue() {
			t.Fatalf("%q: dropped properties were not flagged: %v", invalid, properties)
		}
	}
}

func TestOversizedPropertyKeysAreDroppedAndFlagged(t *testing.T) {
	long := strings.Repeat("k", 1<<20) + "\xff"
	wire := failure.ToProto(&api.FailureDetails{Properties: map[string]any{
		"valid":  "kept",
		long:     "dropped",
		"nested": map[string]any{long: "dropped"},
	}})
	properties := wire.GetProperties()
	if got := properties["valid"].GetStringValue(); got != "kept" {
		t.Fatalf("valid property = %q", got)
	}
	if len(properties) != 3 || !properties["go.propertiesTruncated"].GetBoolValue() {
		t.Fatalf("properties = %v", properties)
	}
	if got := properties["nested"].GetStringValue(); got != "<property value truncated>" {
		t.Fatalf("nested property = %v", properties["nested"])
	}
}

type propertiesError map[string]any

func (propertiesError) Error() string { return "properties" }

func (e propertiesError) DurableTaskErrorProperties() map[string]any { return e }

func TestReplacedKeyCollisionAcrossProvidersIsFlaggedInEitherOrder(t *testing.T) {
	for name, order := range map[string][2]string{
		"error has replaced key":    {"field\xff", "field\uFFFD"},
		"provider has replaced key": {"field\uFFFD", "field\xff"},
	} {
		t.Run(name, func(t *testing.T) {
			values := map[string]string{"field\xff": "replaced", "field\uFFFD": "valid"}
			err := propertiesError{order[0]: values[order[0]]}
			provider := api.ErrorPropertiesProviderFunc(func(error) map[string]any {
				return map[string]any{order[1]: values[order[1]]}
			})
			properties := failure.FromError(err, provider).GetProperties()
			if got := properties["field\uFFFD"].GetStringValue(); got != "valid" {
				t.Fatalf("property = %q", got)
			}
			if !properties["go.propertiesTruncated"].GetBoolValue() {
				t.Fatalf("dropped property was not flagged: %v", properties)
			}
		})
	}

	// Overriding a valid key with another valid value is not a drop.
	err := propertiesError{"field": "first"}
	provider := api.ErrorPropertiesProviderFunc(func(error) map[string]any { return map[string]any{"field": "second"} })
	if properties := failure.FromError(err, provider).GetProperties(); properties["go.propertiesTruncated"] != nil {
		t.Fatalf("valid override was flagged: %v", properties)
	}
}

func TestOversizedNestedPropertyStopsConversionEarly(t *testing.T) {
	malformed := strings.Repeat("\xff", 32*1024)
	values := make([]any, 32)
	for i := range values {
		values[i] = malformed
	}
	properties := map[string]any{"values": values}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	wire := failure.ToProto(&api.FailureDetails{Properties: properties})
	runtime.ReadMemStats(&after)

	if got := wire.GetProperties()["values"].GetStringValue(); got != "<property value truncated>" {
		t.Fatalf("property = %v", wire.GetProperties()["values"])
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 1<<20 {
		t.Fatalf("allocated %d bytes converting an oversized property", allocated)
	}

	// A value just under the limit is still converted in full.
	fits := failure.ToProto(&api.FailureDetails{Properties: map[string]any{"values": []any{malformed[:1024], "ok"}}})
	if got := fits.GetProperties()["values"].GetListValue().GetValues(); len(got) != 2 || got[1].GetStringValue() != "ok" {
		t.Fatalf("fitting property = %v", got)
	}
}
