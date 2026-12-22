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
	// discarded counts work on properties that did not reach the output: keys that were
	// dropped or skipped, and values replaced by the placeholder or left out. It is shared
	// with joined branches so that one conversion does at most maxPropertiesBytes of such work.
	discarded *int
}

func (budget *propertyBudget) sharedDiscarded() *int {
	if budget.discarded == nil {
		budget.discarded = new(int)
	}
	return budget.discarded
}

func (budget *propertyBudget) discard(n int) {
	*budget.sharedDiscarded() += n
}

func (budget *propertyBudget) discardAllowance() int {
	return maxPropertiesBytes - *budget.sharedDiscarded()
}

// replacedKeys maps each stored property key that was produced by replacing invalid UTF-8
// to the raw key it came from. It is kept per failure so that collisions are detected
// across both property providers.
type replacedKeys map[string]string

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
	addProperties(result, details.Properties, budget, replacedKeys{})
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
	replaced := replacedKeys{}
	var propertiesProvider api.DurableTaskErrorPropertiesProvider
	if errors.As(err, &propertiesProvider) {
		addProperties(result, propertiesProvider.DurableTaskErrorProperties(), budget, replaced)
	}
	if provider != nil {
		addProperties(result, provider.ErrorProperties(err), budget, replaced)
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
			addAdditionalErrors(result, joinedErrors, primary, provider, depth+1, budget, replaced)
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
	replaced replacedKeys,
) {
	const key = "go.additionalErrors"
	// The meter measures the list as it grows, so no further branches are converted once it
	// can no longer fit. addProperties then replaces the oversized list with the placeholder.
	meter := valueConverter{remaining: maxPropertyValueBytes - len(key)}
	meter.charge(minValueBytes)
	var values []any
	for i, err := range joined {
		if i == primary || err == nil {
			continue
		}
		branchBudget := &propertyBudget{discarded: budget.sharedDiscarded()}
		branch := failureDetailsProperty(fromError(err, provider, depth, branchBudget), 0)
		values = append(values, branch)
		if meter.charge(minElementFramingBytes) {
			meter.convert(branch, 1)
		}
		if meter.exhausted() {
			break
		}
	}
	if len(values) == 0 {
		return
	}
	properties := map[string]any{key: values}
	addProperties(details, properties, budget, replaced)
}

func addProperties(
	details *protos.TaskFailureDetails,
	properties map[string]any,
	budget *propertyBudget,
	replaced replacedKeys,
) {
	if len(properties) == 0 {
		return
	}
	keys := make([]string, 0, len(properties))
	for key := range properties {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	truncated := false
	for _, rawKey := range keys {
		if len(rawKey) > budget.discardAllowance() {
			// Skipped without validating or replacing the key, so many oversized or colliding
			// keys stay cheap. A valid spelling of a key stored under a replaced spelling still
			// evicts that value. The check compares only against the stored replaced keys, at most
			// maxPropertyCount of them, and compares bytes only when the lengths match.
			if evictReplaced(details, budget, replaced, rawKey) {
				budget.discard(len(rawKey))
			}
			truncated = true
			continue
		}
		key := replaceInvalidUTF8(rawKey)
		if key != rawKey {
			if _, ok := properties[key]; ok {
				// The valid spelling in the same map wins.
				budget.discard(len(rawKey))
				truncated = true
				continue
			}
		}
		oldValue, exists := details.GetProperties()[key]
		if exists {
			oldRaw, oldReplaced := replaced[key]
			if !oldReplaced {
				oldRaw = key
			}
			if oldRaw != rawKey {
				// Two spellings collided after replacement. A replaced spelling never overwrites
				// a stored key. A valid spelling removes the value stored under a replaced one,
				// even if its own value does not fit.
				truncated = true
				if key != rawKey {
					budget.discard(len(rawKey))
					continue
				}
				evictReplaced(details, budget, replaced, key)
				exists = false
			}
		}
		if !exists && budget.count >= maxPropertyCount {
			// No slot for a new key, so its value isn't converted. Overrides and evictions of
			// stored keys need no new slot, so later keys are still processed.
			budget.discard(len(rawKey))
			truncated = true
			continue
		}
		converter := valueConverter{remaining: maxPropertyValueBytes - len(key)}
		value := converter.convert(properties[rawKey], 0)
		if converter.collided {
			truncated = true
		}
		size := 0
		if !converter.exhausted() {
			size = len(key) + proto.Size(value)
		}
		if converter.exhausted() || size > maxPropertyValueBytes {
			budget.discard(converter.used)
			value = structpb.NewStringValue("<property value truncated>")
			size = len(key) + proto.Size(value)
			truncated = true
			if size > maxPropertyValueBytes {
				// The key is too long for even the placeholder.
				budget.discard(len(rawKey))
				continue
			}
		}
		oldSize := 0
		if exists {
			oldSize = len(key) + proto.Size(oldValue)
		}
		countDelta := 1
		if exists {
			countDelta = 0
		}
		if budget.bytes-oldSize+size > maxPropertiesBytes {
			// Skip a property that does not fit so that later, smaller ones are still kept.
			budget.discard(len(rawKey) + converter.used)
			truncated = true
			continue
		}
		if details.Properties == nil {
			details.Properties = make(map[string]*structpb.Value)
		}
		details.Properties[key] = value
		if key != rawKey {
			replaced[key] = rawKey
		} else {
			delete(replaced, key)
		}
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

// evictReplaced removes the value stored under key if it came from a replaced spelling, and
// reports whether it did. key must be a stored key's valid spelling for a match.
func evictReplaced(details *protos.TaskFailureDetails, budget *propertyBudget, replaced replacedKeys, key string) bool {
	for stored := range replaced {
		if len(stored) != len(key) || stored != key {
			continue
		}
		budget.count--
		budget.bytes -= len(key) + proto.Size(details.Properties[key])
		delete(details.Properties, key)
		delete(replaced, key)
		return true
	}
	return false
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

const (
	minValueBytes          = 2
	minElementFramingBytes = 2
	minFieldFramingBytes   = 4
)

// valueConverter converts a property value while charging a lower bound on its encoded size
// against the property's byte limit. Every value, including an empty container, encodes at
// least a kind tag and one more byte. A list element adds a tag and length, and a map field
// adds the tags and lengths of its entry and key plus the key bytes. Strings are charged
// their length. Once the charges exceed the limit, the value cannot fit, so conversion stops
// instead of doing work that grows with the input. Keys dropped by a collision are charged
// too, which can only stop conversion early.
type valueConverter struct {
	remaining int
	// used counts the work done: the bytes charged, plus the key lists collected for maps.
	used     int
	collided bool
}

func (c *valueConverter) exhausted() bool {
	return c.remaining < 0
}

func (c *valueConverter) charge(n int) bool {
	c.used += n
	c.remaining -= n
	return !c.exhausted()
}

// text replaces invalid UTF-8 in s. Replacement never shortens a string, so a string longer
// than the remaining budget cannot fit and is not copied.
func (c *valueConverter) text(s string) string {
	if len(s) > c.remaining {
		c.remaining = -1
		return ""
	}
	s = replaceInvalidUTF8(s)
	c.charge(len(s))
	return s
}

func (c *valueConverter) convert(value any, depth int) *structpb.Value {
	if !c.charge(minValueBytes) {
		return nil
	}
	if depth >= 16 {
		return structpb.NewStringValue(c.text("<property nesting truncated>"))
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
		return structpb.NewStringValue(c.text(typed))
	case time.Time:
		return structpb.NewStringValue("dt:" + typed.Format(time.RFC3339Nano))
	case fmt.Stringer:
		return structpb.NewStringValue(c.text(typed.String()))
	}

	if !reflected.IsValid() {
		return structpb.NewNullValue()
	}
	switch reflected.Kind() {
	case reflect.Bool:
		return structpb.NewBoolValue(reflected.Bool())
	case reflect.String:
		return structpb.NewStringValue(c.text(reflected.String()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return structpb.NewNumberValue(float64(reflected.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return structpb.NewNumberValue(float64(reflected.Uint()))
	case reflect.Float32, reflect.Float64:
		number := reflected.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return structpb.NewStringValue(fmt.Sprint(number))
		}
		return structpb.NewNumberValue(number)
	case reflect.Map:
		if reflected.Type().Key().Kind() != reflect.String {
			return structpb.NewStringValue(c.text(fmt.Sprint(value)))
		}
		if reflected.Len() > c.remaining/(minFieldFramingBytes+minValueBytes) {
			c.remaining = -1
			return nil
		}
		// Sorting needs every key before any is charged, so the key list is counted as work
		// up front. Its length is already bounded by the check above.
		c.used += reflected.Len() * (minFieldFramingBytes + minValueBytes)
		keys := make([]string, 0, reflected.Len())
		for _, key := range reflected.MapKeys() {
			keys = append(keys, key.String())
		}
		sort.Strings(keys)
		fields := make(map[string]*structpb.Value)
		for _, rawKey := range keys {
			key := c.text(rawKey)
			if c.exhausted() || !c.charge(minFieldFramingBytes) {
				return nil
			}
			if key != rawKey {
				// Distinct keys only collide after replacement. The valid spelling wins, so its
				// replaced spellings are skipped before their values are converted. Among
				// replaced spellings, the first in sorted order is kept.
				_, exists := fields[key]
				if exists || reflected.MapIndex(reflect.ValueOf(key).Convert(reflected.Type().Key())).IsValid() {
					c.collided = true
					continue
				}
			}
			mapKey := reflect.ValueOf(rawKey).Convert(reflected.Type().Key())
			field := c.convert(reflected.MapIndex(mapKey).Interface(), depth+1)
			if c.exhausted() {
				return nil
			}
			fields[key] = field
		}
		return structpb.NewStructValue(&structpb.Struct{Fields: fields})
	case reflect.Array, reflect.Slice:
		if reflected.Len() > c.remaining/(minElementFramingBytes+minValueBytes) {
			c.remaining = -1
			return nil
		}
		// Grown as elements are accepted, so a rejected element doesn't waste a full reservation.
		var values []*structpb.Value
		for i := 0; i < reflected.Len(); i++ {
			if !c.charge(minElementFramingBytes) {
				return nil
			}
			value := c.convert(reflected.Index(i).Interface(), depth+1)
			if c.exhausted() {
				return nil
			}
			values = append(values, value)
		}
		return structpb.NewListValue(&structpb.ListValue{Values: values})
	default:
		return structpb.NewStringValue(c.text(fmt.Sprint(value)))
	}
}

// truncateUTF8 caps value at limit bytes and replaces invalid UTF-8. It cuts the input to the
// limit before replacing, so the work is bounded by the limit rather than the input size.
func truncateUTF8(value string, limit int) string {
	const marker = "\n... truncated"
	truncated := len(value) > limit
	if truncated {
		value = runePrefix(value, limit-len(marker))
	}
	if !utf8.ValidString(value) {
		value = replaceInvalidUTF8(value)
		if len(value) > limit {
			truncated = true
		}
		if truncated {
			value = runePrefix(value, limit-len(marker))
		}
	}
	if truncated {
		value += marker
	}
	return value
}

// runePrefix returns at most n bytes of value without splitting a valid rune.
func runePrefix(value string, n int) string {
	if len(value) <= n {
		return value
	}
	for back := 0; n > 0 && back < utf8.UTFMax-1 && !utf8.RuneStart(value[n]); back++ {
		n--
	}
	return value[:n]
}

// replaceInvalidUTF8 replaces each byte that is not part of a valid UTF-8 sequence with U+FFFD,
// matching how range decodes a string. The result is never shorter than value.
func replaceInvalidUTF8(value string) string {
	if utf8.ValidString(value) {
		return value
	}
	var builder strings.Builder
	builder.Grow(len(value) + 2*utf8.UTFMax)
	for _, r := range value {
		builder.WriteRune(r)
	}
	return builder.String()
}
