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

type malformedError struct {
	properties map[string]any
}

func (malformedError) Error() string                                  { return "bad body \xff\xfe" }
func (malformedError) DurableTaskErrorType() api.ErrorType            { return "Bad\xffType" }
func (malformedError) DurableTaskStackTrace() string                  { return "frame \xc3" }
func (err malformedError) DurableTaskErrorProperties() map[string]any { return err.properties }

func requireEncodable(t *testing.T, details *protos.TaskFailureDetails) {
	t.Helper()
	if _, err := proto.Marshal(details); err != nil {
		t.Fatalf("failure details are not encodable: %v", err)
	}
}

func TestInvalidUTF8IsReplacedInEveryField(t *testing.T) {
	err := fmt.Errorf("wrapped: %w", malformedError{properties: map[string]any{
		"key\xff": "value\xff",
		"nested":  map[string]any{"inner\xff": []any{"item\xff"}},
	}})
	details := failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
		return map[string]any{"provider": "provided\xff"}
	}))
	requireEncodable(t, details)

	if got, want := details.GetErrorMessage(), "wrapped: bad body \uFFFD\uFFFD"; got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
	inner := details.GetInnerFailure()
	if got, want := inner.GetErrorType(), "Bad\uFFFDType"; got != want {
		t.Fatalf("inner type = %q, want %q", got, want)
	}
	if got, want := inner.GetStackTrace().GetValue(), "frame \uFFFD"; got != want {
		t.Fatalf("inner stack = %q, want %q", got, want)
	}
	properties := map[string]any{}
	for key, value := range inner.GetProperties() {
		properties[key] = value.AsInterface()
	}
	want := map[string]any{
		"key\uFFFD": "value\uFFFD",
		"nested":    map[string]any{"inner\uFFFD": []any{"item\uFFFD"}},
		"provider":  "provided\uFFFD",
	}
	if !reflect.DeepEqual(properties, want) {
		t.Fatalf("properties = %#v, want %#v", properties, want)
	}

	panicDetails := failure.ToProto(&api.FailureDetails{
		ErrorType:    "Panic\xff",
		ErrorMessage: "panic: \xff",
		StackTrace:   "stack\xff",
		Properties:   map[string]any{"k\xff": "v\xff"},
	})
	requireEncodable(t, panicDetails)
	if got := panicDetails.GetErrorMessage(); got != "panic: \uFFFD" {
		t.Fatalf("ToProto message = %q", got)
	}
}

func TestLongInvalidUTF8StaysWithinLimitsAndValid(t *testing.T) {
	const marker = "\n... truncated"
	for name, message := range map[string]string{
		"all invalid":   strings.Repeat("\xff", 1<<20),
		"invalid head":  "\xff" + strings.Repeat("x", 1<<20),
		"invalid tail":  strings.Repeat("x", 1<<20) + "\xff",
		"expands":       strings.Repeat("\xff", 16*1024),
		"continuations": "a" + strings.Repeat("\x80", 1<<20),
		"split rune":    strings.Repeat("x", 16*1024-15) + "\u00e9\u00e9\u00e9" + strings.Repeat("y", 100),
	} {
		t.Run(name, func(t *testing.T) {
			details := failure.FromError(errors.New(message))
			requireEncodable(t, details)
			got := details.GetErrorMessage()
			if len(got) > 16*1024 || !utf8.ValidString(got) || !strings.HasSuffix(got, marker) {
				t.Fatalf("message has %d bytes, valid=%v, marker=%v", len(got), utf8.ValidString(got), strings.HasSuffix(got, marker))
			}
		})
	}
	short := failure.FromError(errors.New(strings.Repeat("\xff", 100))).GetErrorMessage()
	if short != strings.Repeat("\uFFFD", 100) {
		t.Fatalf("short malformed message was truncated: %q", short)
	}
}

func allocatedBytes(run func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	run()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestMalformedPropertiesHaveBoundedConversionCost(t *testing.T) {
	malformed := strings.Repeat("\xff", 32*1024)
	repeated := make([]any, 32)
	for i := range repeated {
		repeated[i] = malformed
	}
	emptyLists := make([][0]int, 1000)
	nestedEmptyLists := make([][][0]int, 1000)
	for i := range nestedEmptyLists {
		nestedEmptyLists[i] = emptyLists
	}
	collidingNested := make(map[string]any, 256)
	collidingTop := make(map[string]any, 256)
	for i := range 256 {
		key := strings.Repeat("\xff", 8190) + string([]byte{0x80 + byte(i/64), 0x80 + byte(i%64)})
		collidingNested[key] = i
		collidingTop[key] = i
	}
	// Long keys that differ only in malformed trailing bytes, so they all collide.
	collidingLong := make(map[string]any, 512)
	prefix := strings.Repeat("k", 32*1024-8)
	for i := range 512 {
		collidingLong[prefix+string([]byte{0xff, 0x80 + byte(i/64), 0x80 + byte(i%64)})] = i
	}
	secondary := errors.New("secondary")
	joined := []error{errors.New("primary")}
	for range 256 {
		joined = append(joined, secondary)
	}
	secondaryProperties := map[string]any{"x": strings.Repeat("\xff", 10000)}
	joinedProvider := api.ErrorPropertiesProviderFunc(func(err error) map[string]any {
		if err == secondary { //nolint:errorlint // Only the branch itself, not the joined error that wraps it.
			return secondaryProperties
		}
		return nil
	})
	// The budget is full, so every later property that shares a large container is skipped.
	// Each skip must not allocate in proportion to the container.
	sharedSlice := make([]string, 8000)
	sharedSlice[0] = strings.Repeat("x", 32769)
	sharedMap := make(map[string]string, 5000)
	for i := range 5000 {
		sharedMap[fmt.Sprintf("%04d", i)] = ""
	}
	sharedMap["0000"] = strings.Repeat("x", 32769)
	skippedSlices := map[string]any{"a": strings.Repeat("x", 32763), "b": strings.Repeat("x", 32763)}
	skippedMaps := map[string]any{"a": strings.Repeat("x", 32763), "b": strings.Repeat("x", 32763)}
	for i := range 1024 {
		skippedSlices[fmt.Sprintf("x%04d", i)] = sharedSlice
		skippedMaps[fmt.Sprintf("x%04d", i)] = sharedMap
	}
	toProto := func(properties map[string]any) func() *protos.TaskFailureDetails {
		return func() *protos.TaskFailureDetails {
			return failure.ToProto(&api.FailureDetails{ErrorType: "Bad", Properties: properties})
		}
	}
	for name, convert := range map[string]func() *protos.TaskFailureDetails{
		"32 malformed 32 KiB strings":    toProto(map[string]any{"values": repeated}),
		"256 colliding malformed keys":   toProto(map[string]any{"values": collidingNested}),
		"1000000 empty lists":            toProto(map[string]any{"values": make([][0]int, 1000000)}),
		"1000 lists of 1000 empty lists": toProto(map[string]any{"values": nestedEmptyLists}),
		"1000000 empty maps":             toProto(map[string]any{"values": make([]map[string]any, 1000000)}),
		"256 colliding top-level keys":   toProto(collidingTop),
		"512 colliding 32 KiB keys":      toProto(collidingLong),
		"1024 skipped large slices":      toProto(skippedSlices),
		"1024 skipped large maps":        toProto(skippedMaps),
		"256 joined malformed branches": func() *protos.TaskFailureDetails {
			return failure.FromError(errors.Join(joined...), joinedProvider)
		},
	} {
		t.Run(name, func(t *testing.T) {
			var details *protos.TaskFailureDetails
			allocated := allocatedBytes(func() {
				details = convert()
			})
			requireEncodable(t, details)
			if _, ok := details.GetProperties()["go.propertiesTruncated"]; !ok {
				t.Fatalf("expected go.propertiesTruncated, got %v", details.GetProperties())
			}
			// The bound depends on the 32 KiB property limit, not on the input size.
			if allocated > 4<<20 {
				t.Fatalf("conversion allocated %d bytes for a %d-byte failure", allocated, proto.Size(details))
			}
		})
	}
}

func TestReplacedPropertyKeysNeverOverwriteValidKeys(t *testing.T) {
	assertKept := func(t *testing.T, properties map[string]*structpb.Value, key, want string) {
		t.Helper()
		if got := properties[key].GetStringValue(); got != want {
			t.Fatalf("%q = %q, want %q (properties %v)", key, got, want, properties)
		}
		if !properties["go.propertiesTruncated"].GetBoolValue() {
			t.Fatalf("collision was not flagged: %v", properties)
		}
	}
	// "field\x80" sorts before the valid "field\uFFFD" and "field\xff" sorts after it.
	for _, malformed := range []string{"field\x80", "field\xff"} {
		t.Run(fmt.Sprintf("%q in one map", malformed), func(t *testing.T) {
			details := failure.ToProto(&api.FailureDetails{Properties: map[string]any{
				malformed: "replaced", "field\uFFFD": "valid",
			}})
			assertKept(t, details.GetProperties(), "field\uFFFD", "valid")
		})
		t.Run(fmt.Sprintf("%q in nested map", malformed), func(t *testing.T) {
			details := failure.ToProto(&api.FailureDetails{Properties: map[string]any{
				"nested": map[string]any{malformed: "replaced", "field\uFFFD": "valid"},
			}})
			nested := details.GetProperties()["nested"].GetStructValue().GetFields()
			if got := nested["field\uFFFD"].GetStringValue(); got != "valid" {
				t.Fatalf("nested = %v", nested)
			}
			if !details.GetProperties()["go.propertiesTruncated"].GetBoolValue() {
				t.Fatalf("nested collision was not flagged: %v", details.GetProperties())
			}
		})
	}
	for name, order := range map[string][2]string{
		"malformed error property, valid provider property": {"field\xff", "field\uFFFD"},
		"valid error property, malformed provider property": {"field\uFFFD", "field\xff"},
	} {
		t.Run(name, func(t *testing.T) {
			values := map[string]string{"field\xff": "replaced", "field\uFFFD": "valid"}
			err := malformedError{properties: map[string]any{order[0]: values[order[0]]}}
			details := failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
				return map[string]any{order[1]: values[order[1]]}
			}))
			requireEncodable(t, details)
			assertKept(t, details.GetProperties(), "field\uFFFD", "valid")
		})
	}
	t.Run("valid key wins when the budget runs out between spellings", func(t *testing.T) {
		// The middle key expands past the properties budget, so it can't fit on its own.
		middle := "field" + strings.Repeat("\x81", 22000)
		details := failure.ToProto(&api.FailureDetails{Properties: map[string]any{
			"field\x80": "replaced", middle: true, "field\uFFFD": "valid",
		}})
		assertKept(t, details.GetProperties(), "field\uFFFD", "valid")

		err := malformedError{properties: map[string]any{"field\x80": "replaced"}}
		details = failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
			return map[string]any{middle: true, "field\uFFFD": "valid"}
		}))
		assertKept(t, details.GetProperties(), "field\uFFFD", "valid")
	})
	t.Run("valid key that does not fit still removes the replaced value", func(t *testing.T) {
		filler := map[string]any{}
		for i := range 3 {
			filler[fmt.Sprintf("a-filler-%d", i)] = strings.Repeat("x", 20*1024)
		}
		filler["field\uFFFD"] = strings.Repeat("v", 20*1024)
		err := malformedError{properties: map[string]any{"field\x80": "replaced"}}
		details := failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
			return filler
		}))
		properties := details.GetProperties()
		if value, ok := properties["field\uFFFD"]; ok && value.GetStringValue() == "replaced" {
			t.Fatalf("valid key kept the replaced value: %v", value)
		}
		if !properties["go.propertiesTruncated"].GetBoolValue() {
			t.Fatal("collision was not flagged")
		}
	})
	t.Run("large malformed keys can still be overridden", func(t *testing.T) {
		first := strings.Repeat("a", 24*1024) + "\xff"
		second := strings.Repeat("b", 24*1024) + "\xff"
		err := malformedError{properties: map[string]any{first: "old", second: "old"}}
		details := failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
			return map[string]any{second: "new"}
		}))
		properties := details.GetProperties()
		if got := properties[strings.Repeat("b", 24*1024)+"\uFFFD"].GetStringValue(); got != "new" {
			t.Fatalf("override = %q", got)
		}
		if _, ok := properties["go.propertiesTruncated"]; ok {
			t.Fatal("override of the same key was flagged")
		}
	})
	t.Run("nested valid spelling skips replaced value before converting it", func(t *testing.T) {
		// Converted first, the replaced value would expand past the limit and replace the
		// whole property with the placeholder.
		details := failure.ToProto(&api.FailureDetails{Properties: map[string]any{
			"nested": map[string]any{"field\x80": strings.Repeat("\xff", 20*1024), "field\uFFFD": "valid"},
		}})
		nested := details.GetProperties()["nested"].GetStructValue().GetFields()
		if len(nested) != 1 || nested["field\uFFFD"].GetStringValue() != "valid" {
			t.Fatalf("nested = %v", details.GetProperties()["nested"])
		}
		if !details.GetProperties()["go.propertiesTruncated"].GetBoolValue() {
			t.Fatal("nested collision was not flagged")
		}
	})
	t.Run("valid key evicts replaced value after the allowance is exhausted", func(t *testing.T) {
		err := malformedError{properties: map[string]any{"field\x80": "replaced"}}
		details := failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
			// Converting "a" discards more than the whole allowance before the valid key is reached.
			return map[string]any{"a": strings.Repeat("\xff", 22000), "field\uFFFD": "valid"}
		}))
		requireEncodable(t, details)
		properties := details.GetProperties()
		if value, ok := properties["field\uFFFD"]; ok && value.GetStringValue() == "replaced" {
			t.Fatalf("valid key kept the replaced value: %v", properties)
		}
		if !properties["go.propertiesTruncated"].GetBoolValue() {
			t.Fatal("collision was not flagged")
		}
	})
	t.Run("valid key wins when the property count is full between spellings", func(t *testing.T) {
		provided := map[string]any{"field\uFFFD": "valid"}
		for i := range 64 {
			provided[fmt.Sprintf("a%02d", i)] = true
		}
		err := malformedError{properties: map[string]any{"field\x80": "replaced"}}
		details := failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
			return provided
		}))
		requireEncodable(t, details)
		assertKept(t, details.GetProperties(), "field\uFFFD", "valid")
	})
	t.Run("same malformed key from both providers", func(t *testing.T) {
		err := malformedError{properties: map[string]any{"field\xff": "first"}}
		details := failure.FromError(err, api.ErrorPropertiesProviderFunc(func(error) map[string]any {
			return map[string]any{"field\xff": "second"}
		}))
		properties := details.GetProperties()
		if got := properties["field\uFFFD"].GetStringValue(); got != "second" {
			t.Fatalf("provider did not override: %v", properties)
		}
		if _, ok := properties["go.propertiesTruncated"]; ok {
			t.Fatalf("override of the same key was flagged: %v", properties)
		}
	})
}

func TestPropertiesThatDoNotFitAreSkipped(t *testing.T) {
	details := failure.ToProto(&api.FailureDetails{Properties: map[string]any{
		"a-first":  strings.Repeat("x", 30*1024),
		"a-second": strings.Repeat("x", 30*1024),
		"b-large":  strings.Repeat("x", 30*1024),
		"c-small":  "kept",
	}})
	properties := details.GetProperties()
	if _, ok := properties["b-large"]; ok {
		t.Fatal("property over the remaining budget was kept")
	}
	if got := properties["c-small"].GetStringValue(); got != "kept" {
		t.Fatalf("later smaller property was not kept: %v", properties["c-small"])
	}
	if !properties["go.propertiesTruncated"].GetBoolValue() {
		t.Fatal("skipped properties were not flagged")
	}
}

func TestKeyTooLongForPlaceholderIsDropped(t *testing.T) {
	long := strings.Repeat("k", 32*1024)
	properties := failure.ToProto(&api.FailureDetails{Properties: map[string]any{long: "value", "small": "kept"}}).GetProperties()
	if _, ok := properties[long]; ok {
		t.Fatal("property over the per-property limit was kept")
	}
	if properties["small"].GetStringValue() != "kept" || !properties["go.propertiesTruncated"].GetBoolValue() {
		t.Fatalf("properties = %v", properties)
	}
}
