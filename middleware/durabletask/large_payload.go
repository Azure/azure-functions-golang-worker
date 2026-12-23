package durabletask

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/microsoft/durabletask-go/api"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// WithLargePayloads enables transparent payload offloading for Functions
// execution and all management clients supplied by this middleware. Use the
// same options with WithClientLargePayloads for independently created clients.
// Options are validated and copied during construction. Nil disables offloading.
// No storage settings are inferred from AzureWebJobsStorage.
func WithLargePayloads(options *api.LargePayloadOptions) Option {
	return func(d *Durable) {
		d.largePayloads = mustNormalizeLargePayloads(options)
		d.payloadsConfigured = true
	}
}

func mustNormalizeLargePayloads(options *api.LargePayloadOptions) *api.LargePayloadOptions {
	normalized, err := api.NormalizeLargePayloadOptions(options)
	if err != nil {
		panic(fmt.Sprintf("durabletask: configure large payloads: %v", err))
	}
	return normalized
}

type payloadReference struct {
	Location string `json:"location"`
	Size     int    `json:"size"`
	SHA256   string `json:"sha256"`
}

// payloadError marks a failure to hydrate or externalize a payload while
// offloading is enabled. Like durabletask-go's worker, which abandons the work
// item on any such error, the runners answer it with a retry request and the
// host delivers the work again with backoff. Failures that are not about
// payloads stay permanent.
type payloadError struct{ err error }

func (e payloadError) Error() string { return e.err.Error() }
func (e payloadError) Unwrap() error { return e.err }

func isPayloadError(err error) bool {
	var payload payloadError
	return errors.As(err, &payload)
}

// invalidPayload is an application payload the worker refuses to send. Unlike a
// store failure it cannot succeed on redelivery, so it never becomes a payloadError.
type invalidPayload struct{ err error }

func (e invalidPayload) Error() string { return e.err.Error() }
func (e invalidPayload) Unwrap() error { return e.err }

// Functions dispatch bypasses upstream's polling worker. Its scalar codec and
// protobuf transformations are internal, so this adapter uses the public
// store/token contracts at the Functions transport boundary. Blob validation,
// credentials, compression and integrity checks remain owned by the store.
func transformPayload(ctx context.Context, options *api.LargePayloadOptions, value string, externalize bool) (string, error) {
	var store api.LargePayloadTokenStore
	if options != nil {
		store = options.TokenStore
	}
	if !externalize {
		var err error
		value, err = unwrapPayloadReference(value, store, options != nil)
		if err != nil {
			return "", err
		}
	}
	if options == nil {
		if api.IsLargePayloadReference(value) {
			return "", fmt.Errorf("%w: payload reference requires configured large payloads", api.ErrFeatureNotSupported)
		}
		return value, nil
	}
	if externalize {
		if err := validateOutgoingPayload(value); err != nil {
			return "", invalidPayload{err}
		}
	}
	if store != nil && store.IsLargePayloadToken(value) {
		if validator, ok := store.(api.LargePayloadTokenValidator); ok {
			if err := validator.ValidateLargePayloadToken(value); err != nil {
				return "", err
			}
		}
		if externalize {
			return value, nil
		}
		raw, err := store.ResolveToken(ctx, value)
		if err != nil {
			return "", fmt.Errorf("resolve large payload token: %w", err)
		}
		if len(raw) > options.MaxPayloadBytes {
			return "", api.ErrLargePayloadTooLarge
		}
		return string(raw), nil
	}
	if strings.HasPrefix(value, api.AzureBlobPayloadReferencePrefixV1) ||
		strings.HasPrefix(value, api.AzureBlobPayloadReferencePrefixV2) {
		return "", fmt.Errorf("%w: Azure Blob token requires a compatible token store", api.ErrFeatureNotSupported)
	}
	if strings.HasPrefix(value, api.DurableTaskPayloadReferencePrefix) {
		descriptor, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(value, api.DurableTaskPayloadReferencePrefix))
		if err != nil {
			return "", fmt.Errorf("%w: invalid base64 descriptor", api.ErrLargePayloadReference)
		}
		var ref payloadReference
		if err := json.Unmarshal(descriptor, &ref); err != nil {
			return "", fmt.Errorf("%w: invalid JSON descriptor", api.ErrLargePayloadReference)
		}
		expected, err := hex.DecodeString(ref.SHA256)
		if strings.TrimSpace(ref.Location) == "" || ref.Size < 0 || ref.Size > options.MaxPayloadBytes ||
			err != nil || len(expected) != sha256.Size {
			return "", fmt.Errorf("%w: invalid location, size or digest", api.ErrLargePayloadReference)
		}
		if externalize {
			return value, nil
		}
		raw, err := options.Resolver.Resolve(ctx, ref.Location)
		if err != nil {
			return "", fmt.Errorf("resolve large payload: %w", err)
		}
		actual := sha256.Sum256(raw)
		if len(raw) != ref.Size || subtle.ConstantTimeCompare(actual[:], expected) != 1 {
			return "", api.ErrLargePayloadIntegrity
		}
		return string(raw), nil
	}
	if !externalize {
		return value, nil
	}
	if len(value) > options.MaxPayloadBytes {
		return "", api.ErrLargePayloadTooLarge
	}
	inclusive, ok := options.Store.(api.InclusiveLargePayloadThreshold)
	if len(value) < options.ThresholdBytes || (len(value) == options.ThresholdBytes &&
		(!ok || !inclusive.UsesInclusiveLargePayloadThreshold())) {
		return value, nil
	}
	if store != nil {
		token, err := store.StoreToken(ctx, []byte(value))
		if err != nil {
			return "", fmt.Errorf("store large payload token: %w", err)
		}
		if strings.TrimSpace(token) == "" {
			return "", fmt.Errorf("large payload store returned an empty token")
		}
		return token, nil
	}
	location, err := options.Store.Store(ctx, []byte(value))
	if err != nil {
		return "", fmt.Errorf("store large payload: %w", err)
	}
	if strings.TrimSpace(location) == "" {
		return "", fmt.Errorf("large payload store returned an empty location")
	}
	digest := sha256.Sum256([]byte(value))
	descriptor, err := json.Marshal(payloadReference{location, len(value), hex.EncodeToString(digest[:])})
	if err != nil {
		return "", fmt.Errorf("encode large payload reference: %w", err)
	}
	return api.DurableTaskPayloadReferencePrefix + base64.RawURLEncoding.EncodeToString(descriptor), nil
}

// Only application payload wrappers are transformed. Identity, names, failure
// messages, entity properties and arbitrary application JSON are not traversed.
// Keys are upstream message names; fields mirror its transport codec.
var payloadFields = map[protoreflect.Name][]protoreflect.Name{
	"ExecutionStartedEvent":                  {"input"},
	"ExecutionCompletedEvent":                {"result"},
	"ExecutionTerminatedEvent":               {"input"},
	"TaskScheduledEvent":                     {"input"},
	"TaskCompletedEvent":                     {"result"},
	"SubOrchestrationInstanceCreatedEvent":   {"input"},
	"SubOrchestrationInstanceCompletedEvent": {"result"},
	"EventSentEvent":                         {"input"},
	"EventRaisedEvent":                       {"input"},
	"GenericEvent":                           {"data"},
	"ContinueAsNewEvent":                     {"input"},
	"ExecutionSuspendedEvent":                {"input"},
	"ExecutionResumedEvent":                  {"input"},
	"ExecutionRewoundEvent":                  {"input"},
	"EntityOperationSignaledEvent":           {"input"},
	"EntityOperationCalledEvent":             {"input"},
	"EntityOperationCompletedEvent":          {"output"},
	"OrchestrationState":                     {"input", "output", "customStatus"},
	"OrchestratorResponse":                   {"customStatus"},
	"ScheduleTaskAction":                     {"input"},
	"CreateSubOrchestrationAction":           {"input"},
	"SendEventAction":                        {"data"},
	"CompleteOrchestrationAction":            {"result"},
	"TerminateOrchestrationAction":           {"reason"},
	"EntityBatchRequest":                     {"entityState"},
	"OperationRequest":                       {"input"},
	"EntityBatchResult":                      {"entityState"},
	"OperationResultSuccess":                 {"result"},
	"SendSignalAction":                       {"input"},
	"StartNewOrchestrationAction":            {"input"},
	"CreateInstanceRequest":                  {"input"},
	"RaiseEventRequest":                      {"input"},
	"TerminateRequest":                       {"output"},
	"SignalEntityRequest":                    {"input"},
	"EntityMetadata":                         {"serializedState"},
}

// maxConcurrentPayloadOperations caps simultaneous store requests for one
// message tree, matching upstream's bounded transport transformation.
const maxConcurrentPayloadOperations = 8

func transformPayloadMessage(ctx context.Context, options *api.LargePayloadOptions, message protoreflect.Message, externalize bool) error {
	return transformPayloadMessages(ctx, options, []protoreflect.Message{message}, externalize)
}

// transformPayloadMessages transforms every payload field of messages with
// bounded concurrency so a replayed history does not fetch blobs one by one.
// Results are applied only after all succeed, and the failure of the earliest
// field in message order is returned, which keeps errors deterministic.
func transformPayloadMessages(ctx context.Context, options *api.LargePayloadOptions, messages []protoreflect.Message, externalize bool) error {
	var fields []payloadField
	for _, message := range messages {
		var err error
		if fields, err = collectPayloadFields(fields, message); err != nil {
			return err
		}
	}
	return transformFields(ctx, options, fields, externalize)
}

// replayOnlyPayloads are history payloads that replay never reads. Upstream
// matches scheduled work to the orchestrator's calls by name and version only.
var replayOnlyPayloads = map[protoreflect.Name]bool{
	"TaskScheduledEvent":                   true,
	"SubOrchestrationInstanceCreatedEvent": true,
}

// hydrateHistory resolves the payloads that replaying past and new events
// consumes. The input of past scheduling events stays unresolved, unless a
// rewind is requested, because upstream then copies past events into new
// history, where an unresolved reference would be written back as data.
func hydrateHistory(ctx context.Context, options *api.LargePayloadOptions, past, next []protoreflect.Message) error {
	rewind := false
	for _, event := range next {
		rewind = rewind || eventFieldName(event) == "executionRewound"
	}
	var fields []payloadField
	for _, event := range past {
		var err error
		if fields, err = collectPayloadFields(fields, event); err != nil {
			return err
		}
	}
	if options != nil && !rewind {
		kept := fields[:0]
		for _, field := range fields {
			if !replayOnlyPayloads[field.message.Descriptor().Name()] {
				kept = append(kept, field)
			}
		}
		fields = kept
	}
	for _, event := range next {
		var err error
		if fields, err = collectPayloadFields(fields, event); err != nil {
			return err
		}
	}
	return transformFields(ctx, options, fields, false)
}

func transformFields(ctx context.Context, options *api.LargePayloadOptions, fields []payloadField, externalize bool) error {
	var store api.LargePayloadTokenStore
	if options != nil {
		store = options.TokenStore
	}
	values := make([]string, len(fields))
	errs := make([]error, len(fields))
	transform := func(i int) {
		// Store, resolver and token store are caller supplied, and a pooled
		// goroutine is outside the invocation's panic recovery.
		defer func() {
			if r := recover(); r != nil {
				errs[i] = fmt.Errorf("durabletask: payload store panic: %v", r)
			}
		}()
		values[i], errs[i] = transformPayload(ctx, options, fields[i].value(), externalize)
		if errs[i] == nil && externalize {
			values[i], errs[i] = wrapPayloadReference(values[i], store)
		}
	}
	if options == nil {
		// Without offloading there is no store I/O to overlap, only reference
		// detection, so replay does not pay for goroutines on every history.
		for i := range fields {
			transform(i)
		}
	} else {
		var workers sync.WaitGroup
		slots := make(chan struct{}, maxConcurrentPayloadOperations)
		for i := range fields {
			slots <- struct{}{}
			workers.Go(func() {
				defer func() { <-slots }()
				transform(i)
			})
		}
		workers.Wait()
	}
	for i, field := range fields {
		if errs[i] != nil {
			var invalid invalidPayload
			if options == nil || errors.As(errs[i], &invalid) {
				return field.wrap(errs[i])
			}
			return payloadError{field.wrap(errs[i])}
		}
	}
	for i, field := range fields {
		field.set(values[i])
	}
	return nil
}

// rewritePayloadFields sequentially replaces each payload field of message with
// the transform's result. It is for cheap, CPU-only wire adaptation.
func rewritePayloadFields(message protoreflect.Message, transform func(string) (string, error)) error {
	fields, err := collectPayloadFields(nil, message)
	if err != nil {
		return err
	}
	for _, field := range fields {
		value, err := transform(field.value())
		if err != nil {
			return field.wrap(err)
		}
		field.set(value)
	}
	return nil
}

// payloadField is one populated StringValue payload inside a message tree.
type payloadField struct {
	message protoreflect.Message
	field   protoreflect.FieldDescriptor
}

func (f payloadField) wrapper() protoreflect.Message { return f.message.Get(f.field).Message() }

func (f payloadField) valueField() protoreflect.FieldDescriptor {
	return f.wrapper().Descriptor().Fields().ByName("value")
}

func (f payloadField) value() string { return f.wrapper().Get(f.valueField()).String() }

func (f payloadField) set(value string) {
	f.wrapper().Set(f.valueField(), protoreflect.ValueOfString(value))
}

func (f payloadField) wrap(err error) error {
	return fmt.Errorf("durabletask: transform %s.%s: %w", f.message.Descriptor().Name(), f.field.Name(), err)
}

func collectPayloadFields(fields []payloadField, message protoreflect.Message) ([]payloadField, error) {
	for _, name := range payloadFields[message.Descriptor().Name()] {
		field := message.Descriptor().Fields().ByName(name)
		if field == nil || field.Message() == nil || field.Message().FullName() != "google.protobuf.StringValue" {
			return nil, fmt.Errorf("durabletask: upstream payload field %s.%s is not a string wrapper", message.Descriptor().FullName(), name)
		}
		if message.Has(field) {
			fields = append(fields, payloadField{message, field})
		}
	}
	var err error
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Kind() != protoreflect.MessageKind || field.IsMap() ||
			field.Message().FullName() == "google.protobuf.StringValue" {
			return true
		}
		if field.IsList() {
			list := value.List()
			for i := 0; i < list.Len() && err == nil; i++ {
				fields, err = collectPayloadFields(fields, list.Get(i).Message())
			}
		} else {
			fields, err = collectPayloadFields(fields, value.Message())
		}
		return err == nil
	})
	return fields, err
}