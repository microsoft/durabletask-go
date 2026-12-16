package failure

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/protos"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	maxErrorTypeBytes     = 1024
	maxErrorMessageBytes  = 16 * 1024
	maxStackTraceBytes    = 16 * 1024
	maxPropertyCount      = 64
	maxPropertyValueBytes = 32 * 1024
	maxPropertiesBytes    = 64 * 1024
)

const propertiesTruncatedKey = "go.propertiesTruncated"

type propertyBudget struct {
	count     int
	bytes     int
	truncated bool
}

// FromProto converts wire failure details into API-owned failure data.
func FromProto(details *protos.TaskFailureDetails) *api.FailureDetails {
	return fromProto(details, 0, new(propertyBudget))
}

func fromProto(details *protos.TaskFailureDetails, depth int, budget *propertyBudget) *api.FailureDetails {
	if details == nil {
		return nil
	}
	result := &api.FailureDetails{
		ErrorType:      api.ErrorType(truncateUTF8(details.GetErrorType(), maxErrorTypeBytes)),
		ErrorMessage:   truncateUTF8(details.GetErrorMessage(), maxErrorMessageBytes),
		IsNonRetriable: details.GetIsNonRetriable(),
		StackTrace:     truncateUTF8(details.GetStackTrace().GetValue(), maxStackTraceBytes),
	}
	if len(details.GetProperties()) > 0 {
		result.Properties = make(map[string]any, min(len(details.GetProperties()), maxPropertyCount))
		keys := make([]string, 0, len(details.GetProperties()))
		for key := range details.GetProperties() {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		truncated := false
		for _, key := range keys {
			size := len(key) + proto.Size(details.GetProperties()[key])
			if budget.count >= maxPropertyCount || budget.bytes+size > maxPropertiesBytes {
				truncated = true
				break
			}
			result.Properties[key] = details.GetProperties()[key].AsInterface()
			budget.count++
			budget.bytes += size
		}
		if truncated && !budget.truncated {
			result.Properties[propertiesTruncatedKey] = true
			budget.truncated = true
		}
	}
	if depth+1 < api.MaxFailureDetailsDepth {
		result.InnerFailure = fromProto(details.GetInnerFailure(), depth+1, budget)
	}
	return result
}

// ToProto converts API-owned failure data to its wire representation.
func ToProto(details *api.FailureDetails) *protos.TaskFailureDetails {
	return toProto(details, 0, new(propertyBudget))
}

func toProto(details *api.FailureDetails, depth int, budget *propertyBudget) *protos.TaskFailureDetails {
	if details == nil {
		return nil
	}
	result := &protos.TaskFailureDetails{
		ErrorType:      truncateUTF8(string(details.ErrorType), maxErrorTypeBytes),
		ErrorMessage:   truncateUTF8(details.ErrorMessage, maxErrorMessageBytes),
		IsNonRetriable: details.IsNonRetriable,
	}
	if stack := truncateUTF8(details.StackTrace, maxStackTraceBytes); stack != "" {
		result.StackTrace = wrapperspb.String(stack)
	}
	addProperties(result, details.Properties, budget)
	if depth+1 < api.MaxFailureDetailsDepth {
		result.InnerFailure = toProto(details.InnerFailure, depth+1, budget)
	}
	return result
}

// FromError converts a Go error into wire failure details while preserving wrapped durable failures.
func FromError(err error, providers ...api.ErrorPropertiesProvider) *protos.TaskFailureDetails {
	var provider api.ErrorPropertiesProvider
	if len(providers) > 0 {
		provider = providers[0]
	}
	return fromError(err, provider, 0, new(propertyBudget))
}

func fromError(
	err error,
	provider api.ErrorPropertiesProvider,
	depth int,
	budget *propertyBudget,
) *protos.TaskFailureDetails {
	if err == nil {
		return nil
	}
	result := &protos.TaskFailureDetails{
		ErrorType:    truncateUTF8(string(errorType(err)), maxErrorTypeBytes),
		ErrorMessage: truncateUTF8(err.Error(), maxErrorMessageBytes),
	}
	var stackProvider api.DurableTaskStackTraceProvider
	if errors.As(err, &stackProvider) {
		if stack := truncateUTF8(stackProvider.DurableTaskStackTrace(), maxStackTraceBytes); stack != "" {
			result.StackTrace = wrapperspb.String(stack)
		}
	}
	var marker api.NonRetriable
	if errors.As(err, &marker) {
		result.IsNonRetriable = marker.NonRetriable()
	}
	var propertiesProvider api.DurableTaskErrorPropertiesProvider
	if errors.As(err, &propertiesProvider) {
		addProperties(result, propertiesProvider.DurableTaskErrorProperties(), budget)
	}
	if provider != nil {
		addProperties(result, provider.ErrorProperties(err), budget)
	}
	if depth+1 >= api.MaxFailureDetailsDepth {
		return result
	}
	var detailsProvider api.DurableTaskFailureDetailsProvider
	if errors.As(err, &detailsProvider) {
		result.InnerFailure = toProto(detailsProvider.DurableTaskFailureDetails(), depth+1, budget)
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		joinedErrors := joined.Unwrap()
		primary := joinedPrimary(joinedErrors)
		if result.InnerFailure == nil && len(joinedErrors) > 0 {
			result.InnerFailure = fromError(joinedErrors[primary], provider, depth+1, budget)
		}
		if len(joinedErrors) > 1 {
			addAdditionalErrors(result, joinedErrors, primary, provider, depth+1, budget)
		}
		return result
	}
	if result.InnerFailure == nil {
		result.InnerFailure = fromError(errors.Unwrap(err), provider, depth+1, budget)
	}
	return result
}

func errorType(err error) api.ErrorType {
	var provider api.DurableTaskErrorTypeProvider
	if errors.As(err, &provider) {
		if errorType := provider.DurableTaskErrorType(); errorType != "" {
			return errorType
		}
	}
	return api.ErrorType(reflect.TypeOf(err).String())
}

func joinedPrimary(joined []error) int {
	for i, err := range joined {
		var provider api.DurableTaskFailureDetailsProvider
		if errors.As(err, &provider) {
			return i
		}
	}
	for i, err := range joined {
		var provider api.DurableTaskErrorTypeProvider
		if errors.As(err, &provider) && provider.DurableTaskErrorType() != "" {
			return i
		}
	}
	return 0
}

func addAdditionalErrors(
	details *protos.TaskFailureDetails,
	joined []error,
	primary int,
	provider api.ErrorPropertiesProvider,
	depth int,
	budget *propertyBudget,
) {
	values := make([]any, 0, len(joined)-1)
	for i, err := range joined {
		if i == primary || err == nil {
			continue
		}
		branchBudget := new(propertyBudget)
		branch := fromError(err, provider, depth, branchBudget)
		values = append(values, failureDetailsProperty(branch, 0))
	}
	if len(values) == 0 {
		return
	}
	properties := map[string]any{"go.additionalErrors": values}
	addProperties(details, properties, budget)
}

func addProperties(
	details *protos.TaskFailureDetails,
	properties map[string]any,
	budget *propertyBudget,
) {
	if len(properties) == 0 {
		return
	}
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	truncated := false
	for _, rawKey := range validKeysFirst(keys, maxPropertiesBytes) {
		key := boundedValidUTF8(rawKey, maxPropertiesBytes)
		oldValue, exists := details.GetProperties()[key]
		if exists && key != rawKey {
			// A replaced key must not overwrite a property whose key was already valid.
			truncated = true
			continue
		}
		value := valueToProto(properties[rawKey], 0, &truncated)
		size := len(key) + proto.Size(value)
		if size > maxPropertyValueBytes {
			value = structpb.NewStringValue("<property value truncated>")
			size = len(key) + proto.Size(value)
			truncated = true
		}
		oldSize := 0
		if exists {
			oldSize = len(key) + proto.Size(oldValue)
		}
		countDelta := 1
		if exists {
			countDelta = 0
		}
		if budget.count+countDelta > maxPropertyCount ||
			budget.bytes-oldSize+size > maxPropertiesBytes {
			truncated = true
			break
		}
		if details.Properties == nil {
			details.Properties = make(map[string]*structpb.Value)
		}
		details.Properties[key] = value
		budget.count += countDelta
		budget.bytes = budget.bytes - oldSize + size
	}

	if truncated && !budget.truncated {
		if details.Properties == nil {
			details.Properties = make(map[string]*structpb.Value)
		}
		details.Properties[propertiesTruncatedKey] = structpb.NewBoolValue(true)
		budget.truncated = true
	}
}

func failureDetailsProperty(details *protos.TaskFailureDetails, depth int) map[string]any {
	if details == nil || depth >= api.MaxFailureDetailsDepth {
		return nil
	}
	result := map[string]any{
		"type":    details.GetErrorType(),
		"message": details.GetErrorMessage(),
	}
	if details.GetStackTrace().GetValue() != "" {
		result["stackTrace"] = details.GetStackTrace().GetValue()
	}
	if details.GetIsNonRetriable() {
		result["isNonRetriable"] = true
	}
	if len(details.GetProperties()) > 0 {
		properties := make(map[string]any, len(details.GetProperties()))
		for key, value := range details.GetProperties() {
			properties[key] = value.AsInterface()
		}
		result["properties"] = properties
	}
	if inner := failureDetailsProperty(details.GetInnerFailure(), depth+1); inner != nil {
		result["innerFailure"] = inner
	}
	return result
}

func valueToProto(value any, depth int, dropped *bool) *structpb.Value {
	if depth >= 16 {
		return stringValue("<property nesting truncated>")
	}
	reflected := reflect.ValueOf(value)
	for reflected.IsValid() && (reflected.Kind() == reflect.Interface || reflected.Kind() == reflect.Pointer) {
		if reflected.IsNil() {
			return structpb.NewNullValue()
		}
		reflected = reflected.Elem()
	}
	switch typed := value.(type) {
	case nil:
		return structpb.NewNullValue()
	case bool:
		return structpb.NewBoolValue(typed)
	case string:
		return stringValue(typed)
	case time.Time:
		return stringValue("dt:" + typed.Format(time.RFC3339Nano))
	case fmt.Stringer:
		return stringValue(typed.String())
	}

	if !reflected.IsValid() {
		return structpb.NewNullValue()
	}
	switch reflected.Kind() {
	case reflect.Bool:
		return structpb.NewBoolValue(reflected.Bool())
	case reflect.String:
		return stringValue(reflected.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return structpb.NewNumberValue(float64(reflected.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return structpb.NewNumberValue(float64(reflected.Uint()))
	case reflect.Float32, reflect.Float64:
		number := reflected.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return stringValue(fmt.Sprint(number))
		}
		return structpb.NewNumberValue(number)
	case reflect.Map:
		if reflected.Type().Key().Kind() != reflect.String {
			return stringValue(fmt.Sprint(value))
		}
		keys := make([]string, 0, reflected.Len())
		for _, key := range reflected.MapKeys() {
			keys = append(keys, key.String())
		}
		fields := make(map[string]*structpb.Value, len(keys))
		for _, key := range validKeysFirst(keys, maxPropertyValueBytes) {
			field := boundedValidUTF8(key, maxPropertyValueBytes)
			if _, exists := fields[field]; exists {
				*dropped = true
				continue
			}
			mapKey := reflect.ValueOf(key).Convert(reflected.Type().Key())
			fields[field] = valueToProto(reflected.MapIndex(mapKey).Interface(), depth+1, dropped)
		}
		return structpb.NewStructValue(&structpb.Struct{Fields: fields})
	case reflect.Array, reflect.Slice:
		values := make([]*structpb.Value, reflected.Len())
		for i := 0; i < reflected.Len(); i++ {
			values[i] = valueToProto(reflected.Index(i).Interface(), depth+1, dropped)
		}
		return structpb.NewListValue(&structpb.ListValue{Values: values})
	default:
		return stringValue(fmt.Sprint(value))
	}
}

func stringValue(value string) *structpb.Value {
	return structpb.NewStringValue(boundedValidUTF8(value, maxPropertyValueBytes))
}

// validKeysFirst sorts keys with valid UTF-8 keys before keys that need replacement,
// so a replaced key never displaces a key that was already valid. Keys longer than limit cannot fit
// the property budget, so they are grouped with replaced keys without scanning them.
func validKeysFirst(keys []string, limit int) []string {
	valid := keys[:0:0]
	var invalid []string
	for _, key := range keys {
		if len(key) <= limit && utf8.ValidString(key) {
			valid = append(valid, key)
		} else {
			invalid = append(invalid, key)
		}
	}
	sort.Strings(valid)
	sort.Strings(invalid)
	return append(valid, invalid...)
}

// boundedValidUTF8 returns value with invalid bytes replaced, reading at most limit+1 bytes.
// A longer value still exceeds limit afterwards, so callers' size checks reject it.
func boundedValidUTF8(value string, limit int) string {
	if len(value) > limit {
		value = value[:limit+1]
	}
	result, _ := validUTF8Prefix(value, math.MaxInt)
	return result
}

// validUTF8Prefix replaces each invalid byte with U+FFFD, because protobuf string fields must be
// valid UTF-8; an unencodable failure would otherwise make its work item fail on every redelivery.
// It stops before the output would exceed limit bytes and reports whether all of value fit.
// Each input byte yields at least one output byte, so at most limit input bytes are read.
func validUTF8Prefix(value string, limit int) (string, bool) {
	if len(value) <= limit && utf8.ValidString(value) {
		return value, true
	}
	var builder strings.Builder
	builder.Grow(min(len(value), limit))
	for i := 0; i < len(value); {
		r, size := utf8.DecodeRuneInString(value[i:])
		piece := value[i : i+size]
		if r == utf8.RuneError && size == 1 {
			piece = "\uFFFD"
		}
		if builder.Len()+len(piece) > limit {
			return builder.String(), false
		}
		builder.WriteString(piece)
		i += size
	}
	return builder.String(), true
}

func truncateUTF8(value string, limit int) string {
	if result, complete := validUTF8Prefix(value, limit); complete {
		return result
	}
	const marker = "\n... truncated"
	result, _ := validUTF8Prefix(value, limit-len(marker))
	return result + marker
}
