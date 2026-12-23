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
		d.payloadReadOnly = false
	}
}

// WithLargePayloadReads enables only the reading half of payload offloading.
// Existing references are resolved for execution and management clients, but
// new payloads are sent inline, so a value above the threshold or the cap is
// no longer offloaded or rejected for size. Reserved Functions envelopes are
// still rejected in application data. Use it to deploy readers before enabling
// writes with WithLargePayloads, and to turn writes off without orphaning
// references that are still in history. The last of the two options wins.
func WithLargePayloadReads(options *api.LargePayloadOptions) Option {
	return func(d *Durable) {
		d.largePayloads = mustNormalizeLargePayloads(options)
		d.payloadsConfigured = true
		d.payloadReadOnly = d.largePayloads != nil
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

// retryablePayloadError marks a payload store or resolver failure that a later
// attempt can recover from, so the runners ask the host to retry the work item
// instead of failing the instance. [storageFailure] decides which errors are
// retryable.
type retryablePayloadError struct{ err error }

func (e retryablePayloadError) Error() string { return e.err.Error() }
func (e retryablePayloadError) Unwrap() error { return e.err }

func isRetryablePayloadError(err error) bool {
	var retryable retryablePayloadError
	return errors.As(err, &retryable)
}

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
			return "", err
		}
	}
	ctx, cancel := storageContext(ctx)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return "", storageFailure(ctx, err)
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
		raw, err := fetch(ctx, options.MaxPayloadBytes, func(ctx context.Context) ([]byte, error) {
			return store.ResolveToken(ctx, value)
		})
		if err != nil {
			return "", fmt.Errorf("resolve large payload token: %w", storageFailure(ctx, err))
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
		raw, err := fetch(ctx, ref.Size, func(ctx context.Context) ([]byte, error) {
			return options.Resolver.Resolve(ctx, ref.Location)
		})
		if err != nil {
			return "", fmt.Errorf("resolve large payload: %w", storageFailure(ctx, err))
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
			return "", fmt.Errorf("store large payload token: %w", storageFailure(ctx, err))
		}
		if strings.TrimSpace(token) == "" {
			return "", fmt.Errorf("large payload store returned an empty token")
		}
		return token, nil
	}
	location, err := options.Store.Store(ctx, []byte(value))
	if err != nil {
		return "", fmt.Errorf("store large payload: %w", storageFailure(ctx, err))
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

// validatePayloadMessage rejects outgoing payloads that could not be read back,
// without changing them.
func validatePayloadMessage(message protoreflect.Message) error {
	return rewritePayloadFields(message, func(value string) (string, error) {
		return value, validateOutgoingPayload(value)
	})
}

// offloadPayloadMessage prepares an outgoing message. Without write access it
// only rejects what could not be read back, because new payloads stay inline.
func offloadPayloadMessage(ctx context.Context, options *api.LargePayloadOptions, message protoreflect.Message) error {
	if readOnlyPayloads(ctx) {
		return validatePayloadMessage(message)
	}
	startWriting(ctx)
	return transformPayloadMessage(ctx, options, message, true)
}

// offloadPayload is the scalar counterpart of [offloadPayloadMessage].
func offloadPayload(ctx context.Context, options *api.LargePayloadOptions, value string) (string, error) {
	if readOnlyPayloads(ctx) {
		return value, validateOutgoingPayload(value)
	}
	startWriting(ctx)
	return transformPayload(ctx, options, value, true)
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
	schedule:
		for i := range fields {
			// An expired turn deadline stops new reads, and the unstarted
			// fields report why.
			if err := stopScheduling(ctx); err != nil {
				for j := i; j < len(fields); j++ {
					errs[j] = storageFailure(ctx, err)
				}
				break schedule
			}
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
			return field.wrap(errs[i])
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