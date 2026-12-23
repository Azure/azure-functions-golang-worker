package durabletask

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/payload"
	"github.com/microsoft/durabletask-go/task"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// offloaded stores value and returns the envelope the host would carry.
func offloaded(t *testing.T, options *api.LargePayloadOptions, value string) string {
	t.Helper()
	token, err := transformPayload(t.Context(), options, value, true)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := wrapPayloadReference(token, options.TokenStore)
	if err != nil {
		t.Fatal(err)
	}
	return envelope
}

func quoted(size int) string { return `"` + strings.Repeat("x", size-2) + `"` }

func countingOptions(t *testing.T) (*api.LargePayloadOptions, *atomic.Int32) {
	t.Helper()
	options := memoryPayloadOptions(t)
	scenario := *options
	store := options.Resolver
	var calls atomic.Int32
	scenario.Resolver = scriptedResolver{func(ctx context.Context, token string) ([]byte, error) {
		calls.Add(1)
		return store.Resolve(ctx, token)
	}}
	return &scenario, &calls
}

func TestPayloadPolicyValidation(t *testing.T) {
	options := memoryPayloadOptions(t)
	if policy, err := newPayloadPolicy(nil, false, LargePayloadLimits{MaxTurnBytes: -1}); policy != nil || err != nil {
		t.Fatalf("disabled payloads must ignore limits: %v, %v", policy, err)
	}
	for name, limits := range map[string]LargePayloadLimits{
		"negative timeout":     {TurnTimeout: -1},
		"negative turn":        {MaxTurnBytes: -1},
		"negative worker":      {MaxWorkerBytes: -1},
		"turn below payload":   {MaxTurnBytes: int64(options.MaxPayloadBytes) - 1},
		"worker below turn":    {MaxTurnBytes: 2048, MaxWorkerBytes: 2047},
		"worker without headroom": {MaxTurnBytes: 1024, MaxWorkerBytes: 1024},
		"worker below payload": {MaxWorkerBytes: 1},
	} {
		if _, err := newPayloadPolicy(options, false, limits); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{})
	if err != nil || policy.timeout != defaultPayloadTurnTimeout ||
		policy.maxTurnBytes != defaultPayloadTurnBytes || !policy.worker.TryAcquire(defaultPayloadWorkerBytes) {
		t.Fatalf("defaults = %+v, %v", policy, err)
	}
}

func TestPayloadTurnByteLimitIsPermanentAndExactlyInclusive(t *testing.T) {
	options := memoryPayloadOptions(t)
	envelopes := []string{
		offloaded(t, options, quoted(600)), offloaded(t, options, quoted(600)), offloaded(t, options, quoted(100)),
	}
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{MaxTurnBytes: 1200, MaxWorkerBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := policy.begin(t.Context())
	for i := range 2 {
		if _, err := transformPayload(ctx, options, envelopes[i], false); err != nil {
			t.Fatalf("hydration %d at the limit: %v", i, err)
		}
	}
	_, err = transformPayload(ctx, options, envelopes[2], false)
	if !errors.Is(err, api.ErrLargePayloadTooLarge) || isRetryablePayloadError(err) {
		t.Fatalf("hydration above the limit = %v", err)
	}
	finish()
	if !policy.worker.TryAcquire(4096) {
		t.Fatal("finishing the turn did not return its bytes to the worker")
	}
	policy.worker.Release(4096)
	ctx, finish = policy.begin(t.Context())
	defer finish()
	if _, err := transformPayload(ctx, options, envelopes[0], false); err != nil {
		t.Fatalf("a new turn starts with an empty budget: %v", err)
	}
}

func TestPayloadWorkerBudgetWaitsUntilTurnDeadline(t *testing.T) {
	options := memoryPayloadOptions(t)
	held, waiting := offloaded(t, options, quoted(1000)), offloaded(t, options, quoted(100))
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{
		TurnTimeout: 150 * time.Millisecond, MaxTurnBytes: 1024, MaxWorkerBytes: 2048,
	})
	if err != nil {
		t.Fatal(err)
	}
	first, finishFirst := policy.begin(t.Context())
	if _, err := transformPayload(first, options, held, false); err != nil {
		t.Fatal(err)
	}
	filler, finishFiller := policy.begin(t.Context())
	defer finishFiller()
	if _, err := transformPayload(filler, options, held, false); err != nil {
		t.Fatal(err)
	}
	second, finishSecond := policy.begin(t.Context())
	defer finishSecond()
	start := time.Now()
	_, err = transformPayload(second, options, waiting, false)
	if !errors.Is(err, context.DeadlineExceeded) || !isRetryablePayloadError(err) {
		t.Fatalf("exhausted worker budget = %v", err)
	}
	if time.Since(start) < 100*time.Millisecond {
		t.Fatalf("returned after %v instead of waiting for capacity", time.Since(start))
	}
	finishFirst()
	third, finishThird := policy.begin(t.Context())
	defer finishThird()
	if _, err := transformPayload(third, options, waiting, false); err != nil {
		t.Fatalf("released capacity was not reusable: %v", err)
	}
}

// Every native token read reserves MaxPayloadBytes because its size is unknown,
// so an invocation must be able to read many tokens one after another within
// the smallest accepted worker budget.
func TestPayloadTokenReadsFitTheSmallestAcceptedWorkerBudget(t *testing.T) {
	store := &urlPayloadStore{MemoryStore: payload.NewMemoryStore()}
	options, err := api.NormalizeLargePayloadOptions(&api.LargePayloadOptions{
		Store: store, Resolver: store, TokenStore: store, ThresholdBytes: 8, MaxPayloadBytes: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{
		TurnTimeout: time.Minute, MaxTurnBytes: 1024, MaxWorkerBytes: 2048,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := policy.begin(t.Context())
	defer finish()
	for i := range 8 {
		token, err := store.StoreToken(ctx, []byte(quoted(100)))
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := transformPayload(ctx, options, token, false)
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("token read %d: %v", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("token read %d waited for bytes its own invocation holds", i)
		}
	}
}

func TestPayloadTurnDeadlineStopsScheduling(t *testing.T) {
	options, calls := countingOptions(t)
	message, _ := externalizedActions(t, options, 5)
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{TurnTimeout: time.Nanosecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := policy.begin(t.Context())
	defer finish()
	time.Sleep(time.Millisecond)
	err = transformPayloadMessages(ctx, options, []protoreflect.Message{message.ProtoReflect()}, false)
	if !errors.Is(err, context.DeadlineExceeded) || !isRetryablePayloadError(err) || calls.Load() != 0 {
		t.Fatalf("expired turn: error=%v resolves=%d", err, calls.Load())
	}
}

// Activities and entities spend their own time between hydrating the input and
// writing the result, and that time must not consume the write-back deadline.
func TestPayloadWriteDeadlineStartsAfterUserCode(t *testing.T) {
	options := memoryPayloadOptions(t)
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{TurnTimeout: 40 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := policy.begin(t.Context())
	defer finish()
	time.Sleep(80 * time.Millisecond)
	large := strings.Repeat("z", 64)
	token, err := offloadPayload(ctx, options, large)
	if err != nil || token == large {
		t.Fatalf("result written after slow user code: %q, %v", token, err)
	}
	time.Sleep(80 * time.Millisecond)
	if err := transformPayloadMessages(ctx, options, nil, false); err != nil {
		t.Fatalf("empty transform after the deadline: %v", err)
	}
	_, err = transformPayload(ctx, options, offloaded(t, options, quoted(100)), false)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a read past the write deadline = %v", err)
	}
}

func TestPayloadWorkerBytesReleasedWhenResolverPanics(t *testing.T) {
	options := memoryPayloadOptions(t)
	envelope := offloaded(t, options, quoted(100))
	scenario := *options
	scenario.Resolver = scriptedResolver{func(context.Context, string) ([]byte, error) { panic("resolver bug") }}
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{MaxTurnBytes: 2048, MaxWorkerBytes: 3072})
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := policy.begin(t.Context())
	defer finish()
	func() {
		defer func() { _ = recover() }()
		_, _ = transformPayload(ctx, &scenario, envelope, false)
	}()
	if !policy.worker.TryAcquire(3072) {
		t.Fatal("a panicking resolver kept its reservation")
	}
}

// A management client taken from an invocation's context is not an invocation
// read and must not be charged to its limits.
func TestManagementReadsIgnoreTheInvocationTurn(t *testing.T) {
	options := memoryPayloadOptions(t)
	message, _ := externalizedActions(t, options, 2)
	control, _ := externalizedActions(t, options, 2)
	policy, err := newPayloadPolicy(options, false, LargePayloadLimits{TurnTimeout: time.Nanosecond, MaxTurnBytes: int64(options.MaxPayloadBytes)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := policy.begin(t.Context())
	defer finish()
	time.Sleep(time.Millisecond)
	connection := functionsPayloadConnection{readOptions: options}
	if err := connection.receive(ctx, message); err != nil {
		t.Fatalf("management read inside an expired turn: %v", err)
	}
	if err := transformPayloadMessage(ctx, options, control.ProtoReflect(), false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("control: invocation read in the same turn = %v", err)
	}
}
func TestPayloadStorageErrorClassesAtTheRunner(t *testing.T) {
	options := memoryPayloadOptions(t)
	input := offloaded(t, options, quoted(100))
	for _, test := range []struct {
		name      string
		err       error
		retryable bool
	}{
		{"throttled", &azcore.ResponseError{StatusCode: http.StatusTooManyRequests}, true},
		{"unavailable", &azcore.ResponseError{StatusCode: http.StatusServiceUnavailable}, true},
		{"unauthorized", &azcore.ResponseError{StatusCode: http.StatusUnauthorized}, false},
		{"forbidden", &azcore.ResponseError{StatusCode: http.StatusForbidden}, false},
		{"missing", &azcore.ResponseError{StatusCode: http.StatusNotFound}, false},
		{"bad credential", nonRetriableError{}, false},
		{"corrupt", api.ErrLargePayloadIntegrity, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			scenario := *options
			scenario.Resolver = failingPayloadStore{resolveErr: test.err}
			d := Middleware(WithLargePayloads(&scenario))
			d.Orchestrator("flow", func(*task.OrchestrationContext) (any, error) { return nil, nil })
			encoded := base64.StdEncoding.EncodeToString(encodeOrchestratorRequest("instance", nil, [][]byte{
				orchestratorStartedEvent(t), executionStartedEvent(t, "instance", "flow", input),
			}))
			result, err := d.runner.loadAndRun(t.Context(), encoded)
			if test.retryable {
				if err != nil || !decodedResponseFlag(t, result, "OrchestratorResponse", "requiresHistory") {
					t.Fatalf("temporary failure: result error %v", err)
				}
				return
			}
			if !errors.Is(err, test.err) {
				t.Fatalf("lasting failure = %v, want %v", err, test.err)
			}
		})
	}
}

func TestPayloadTurnLimitFailsOrchestrationPermanently(t *testing.T) {
	options := memoryPayloadOptions(t)
	started := offloaded(t, options, quoted(600))
	raised := offloaded(t, options, quoted(600))
	d := Middleware(WithLargePayloads(options), WithLargePayloadLimits(LargePayloadLimits{MaxTurnBytes: 1024}))
	d.Orchestrator("flow", func(*task.OrchestrationContext) (any, error) { return nil, nil })
	encoded := base64.StdEncoding.EncodeToString(encodeOrchestratorRequest("instance",
		[][]byte{orchestratorStartedEvent(t), executionStartedEvent(t, "instance", "flow", started)},
		[][]byte{marshalHistoryEvent(t, map[string]any{"eventRaised": map[string]any{"name": "go", "input": raised}})}))
	if _, err := d.runner.loadAndRun(t.Context(), encoded); !errors.Is(err, api.ErrLargePayloadTooLarge) {
		t.Fatalf("turn over its byte limit = %v", err)
	}
}

// Replay matches scheduled work to the orchestrator's calls by name and version
// and never reads the scheduling input, so past scheduling inputs stay stored.
func TestHydrateHistorySkipsOnlyUnreadPastInputs(t *testing.T) {
	options, calls := countingOptions(t)
	envelope := func() string { return offloaded(t, options, quoted(100)) }
	scheduledInput, subInput, result, raised := envelope(), envelope(), envelope(), envelope()
	past := func() []protoreflect.Message {
		return []protoreflect.Message{
			historyEventFromJSON(t, map[string]any{"eventId": 1, "taskScheduled": map[string]any{"name": "work", "input": scheduledInput}}),
			historyEventFromJSON(t, map[string]any{"eventId": 2, "subOrchestrationInstanceCreated": map[string]any{"name": "sub", "instanceId": "s", "input": subInput}}),
			historyEventFromJSON(t, map[string]any{"taskCompleted": map[string]any{"taskScheduledId": 1, "result": result}}),
		}
	}
	input := func(event protoreflect.Message, kind, name protoreflect.Name) string {
		return historyStringWrapper(historyEventPayload(event, kind), name)
	}

	events, next := past(), []protoreflect.Message{
		historyEventFromJSON(t, map[string]any{"eventRaised": map[string]any{"name": "go", "input": raised}}),
	}
	calls.Store(0)
	if err := hydrateHistory(t.Context(), options, events, next); err != nil {
		t.Fatal(err)
	}
	if input(events[0], "taskScheduled", "input") != scheduledInput || input(events[1], "subOrchestrationInstanceCreated", "input") != subInput {
		t.Fatal("unread scheduling inputs were hydrated")
	}
	if input(events[2], "taskCompleted", "result") != quoted(100) || input(next[0], "eventRaised", "input") != quoted(100) || calls.Load() != 2 {
		t.Fatalf("consumed payloads: resolves=%d", calls.Load())
	}

	// A rewind copies past events into the new history, where an unresolved
	// reference would be written back as application data.
	events, next = past(), []protoreflect.Message{
		historyEventFromJSON(t, map[string]any{"executionRewound": map[string]any{"reason": "retry"}}),
	}
	calls.Store(0)
	if err := hydrateHistory(t.Context(), options, events, next); err != nil {
		t.Fatal(err)
	}
	if input(events[0], "taskScheduled", "input") != quoted(100) || calls.Load() != 3 {
		t.Fatalf("rewind must hydrate everything: resolves=%d", calls.Load())
	}

	// Disabled payloads still reject reserved references in every event.
	if err := hydrateHistory(t.Context(), nil, past(), nil); !errors.Is(err, api.ErrFeatureNotSupported) &&
		!errors.Is(err, api.ErrLargePayloadReference) {
		t.Fatalf("disabled hydration accepted a reference: %v", err)
	}
}

func TestReadOnlyPayloadsResolveButNeverWrite(t *testing.T) {
	options := memoryPayloadOptions(t)
	input := offloaded(t, options, quoted(100))
	scenario := *options
	scenario.Store = failingPayloadStore{storeErr: errors.New("writes must stay off")}
	output := strings.Repeat("y", 64)

	d := Middleware(WithLargePayloadReads(&scenario),
		WithActivity("echo", func(_ context.Context, in string) (string, error) { return output, nil }))
	d.Orchestrator("flow", func(*task.OrchestrationContext) (any, error) { return output, nil })
	encoded := base64.StdEncoding.EncodeToString(encodeOrchestratorRequest("instance", nil, [][]byte{
		orchestratorStartedEvent(t), executionStartedEvent(t, "instance", "flow", input),
	}))
	result, err := d.runner.loadAndRun(t.Context(), encoded)
	if err != nil {
		t.Fatalf("orchestration: %v", err)
	}
	raw, _ := base64.StdEncoding.DecodeString(result)
	response := newProto(t, "OrchestratorResponse")
	if err := proto.Unmarshal(raw, response); err != nil {
		t.Fatal(err)
	}
	wire, _ := protojson.Marshal(response)
	if !strings.Contains(string(wire), output) || strings.Contains(string(wire), payloadEnvelopeKey) {
		t.Fatalf("orchestration output was not sent inline: %s", wire)
	}

	var activity func(context.Context, []byte) (any, error)
	for _, provided := range d.ProvidedFunctions() {
		if fn, ok := provided.Func.(func(context.Context, []byte) (any, error)); ok {
			activity = fn
		}
	}
	got, err := activity(t.Context(), []byte(`"in"`))
	if err != nil {
		t.Fatalf("activity: %v", err)
	}
	if encodedOutput, _ := json.Marshal(got); string(encodedOutput) != `"`+output+`"` && string(got.(string)) != output {
		t.Fatalf("activity output = %#v", got)
	}

	// Reserved envelopes could not be read back and stay rejected.
	reserved := `{"$durabletaskPayload":{"version":1,"reference":"x"}}`
	ctx, finish := d.payloads.begin(t.Context())
	defer finish()
	if _, err := offloadPayload(ctx, &scenario, reserved); !errors.Is(err, api.ErrLargePayloadReference) {
		t.Fatalf("reserved envelope = %v", err)
	}
	if got, err := offloadPayload(ctx, &scenario, output); err != nil || got != output {
		t.Fatalf("read-only offload = %q, %v", got, err)
	}

	// Existing references still resolve.
	if got, err := transformPayload(ctx, &scenario, input, false); err != nil || got != quoted(100) {
		t.Fatalf("read-only hydration = %q, %v", got, err)
	}
}

func TestReadOnlyPayloadsConfiguration(t *testing.T) {
	options := memoryPayloadOptions(t)
	if d := Middleware(WithLargePayloadReads(options)); !d.payloads.readOnly {
		t.Fatal("WithLargePayloadReads did not select read-only mode")
	}
	if d := Middleware(WithLargePayloadReads(options), WithLargePayloads(options)); d.payloads.readOnly {
		t.Fatal("WithLargePayloads after reads did not restore writes")
	}
	if d := Middleware(WithLargePayloadReads(nil)); d.payloads != nil || d.payloadReadOnly {
		t.Fatal("disabled payloads must ignore read-only mode")
	}
	client := NewClient(&payloadConnection{}, WithClientLargePayloadReads(options))
	if d := Middleware(WithClient(client)); !d.payloads.readOnly {
		t.Fatal("middleware did not inherit the client's read-only mode")
	}
}

func TestReadOnlyManagementClient(t *testing.T) {
	options := memoryPayloadOptions(t)
	connection := &payloadConnection{}
	client := NewClient(connection, WithClientLargePayloadReads(options))
	large := quoted(200)
	if _, err := client.ScheduleNewOrchestration(t.Context(), "echo", api.WithRawInput(large)); err != nil {
		t.Fatal(err)
	}
	if connection.input != large {
		t.Fatalf("read-only client offloaded its input: %q", connection.input)
	}
	reserved := `{"$durabletaskPayload":{"version":1,"reference":"x"}}`
	if _, err := client.ScheduleNewOrchestration(t.Context(), "echo", api.WithRawInput(reserved)); !errors.Is(err, api.ErrLargePayloadReference) {
		t.Fatalf("reserved input = %v", err)
	}
	connection.input = offloaded(t, options, large)
	metadata, err := client.FetchOrchestrationMetadata(t.Context(), "id", api.WithFetchPayloads(true))
	if err != nil || metadata.SerializedOutput != large {
		t.Fatalf("read-only hydration = %#v, %v", metadata, err)
	}
}

func activityAdapter(t *testing.T, d *Durable) func(context.Context, []byte) (any, error) {
	t.Helper()
	for _, provided := range d.ProvidedFunctions() {
		if fn, ok := provided.Func.(func(context.Context, []byte) (any, error)); ok {
			return fn
		}
	}
	t.Fatal("no activity adapter registered")
	return nil
}

// A corrupt payload cannot become valid by trying again, so every runner must
// fail it instead of asking the host to deliver the work again.
func TestCorruptPayloadsFailPermanentlyInEveryRunner(t *testing.T) {
	options := memoryPayloadOptions(t)
	input := offloaded(t, options, quoted(100))
	corrupt := *options
	corrupt.Resolver = scriptedResolver{func(context.Context, string) ([]byte, error) {
		return []byte(quoted(100)[:99] + `y`), nil
	}}
	truncated := *options
	truncated.Resolver = scriptedResolver{func(context.Context, string) ([]byte, error) { return []byte(`"x"`), nil }}
	for name, scenario := range map[string]*api.LargePayloadOptions{"altered": &corrupt, "truncated": &truncated} {
		t.Run(name, func(t *testing.T) {
			d := Middleware(WithLargePayloads(scenario),
				WithActivity("work", func(context.Context, string) (string, error) { return "", nil }))
			d.Orchestrator("flow", func(*task.OrchestrationContext) (any, error) { return nil, nil })
			d.Entity("echo", func(*task.EntityContext) (any, error) { return nil, nil })

			history := base64.StdEncoding.EncodeToString(encodeOrchestratorRequest("instance", nil, [][]byte{
				orchestratorStartedEvent(t), executionStartedEvent(t, "instance", "flow", input),
			}))
			if _, err := d.runner.loadAndRun(t.Context(), history); !errors.Is(err, api.ErrLargePayloadIntegrity) {
				t.Errorf("orchestration = %v", err)
			}
			batch := marshalEntityBatch(t, map[string]any{
				"instanceId": "@echo@key",
				"operations": []any{map[string]any{"operation": "echo", "requestId": "75c3c988-b119-46da-b267-6f1b9d7ac930", "input": input}},
			})
			result, err := runEntityBatch(t.Context(), d.registry, batch, scenario)
			if !errors.Is(err, api.ErrLargePayloadIntegrity) {
				t.Errorf("entity = %q, %v", result, err)
			}
			if _, err := activityAdapter(t, d)(t.Context(), []byte(input)); !errors.Is(err, api.ErrLargePayloadIntegrity) {
				t.Errorf("activity = %v", err)
			}
		})
	}
}

// A nil result is sent as no value, so it must stay one however small the
// threshold is, with offloading on or off.
func TestNilActivityOutputIsUnchangedByOffloading(t *testing.T) {
	type result struct{ Name string }
	smallest := *memoryPayloadOptions(t)
	smallest.ThresholdBytes = 1
	for name, fn := range map[string]any{
		"nil pointer":   func(context.Context) (*result, error) { return nil, nil },
		"nil interface": func(context.Context) (any, error) { return nil, nil },
	} {
		t.Run(name, func(t *testing.T) {
			var outputs []any
			for _, option := range []Option{nil, WithLargePayloads(&smallest)} {
				options := []Option{WithActivity("work", fn)}
				if option != nil {
					options = append(options, option)
				}
				got, err := activityAdapter(t, Middleware(options...))(t.Context(), nil)
				if err != nil {
					t.Fatal(err)
				}
				outputs = append(outputs, got)
			}
			if _, isRaw := outputs[1].(json.RawMessage); isRaw || !reflect.DeepEqual(outputs[0], outputs[1]) {
				t.Fatalf("output without offloading %#v, with offloading %#v", outputs[0], outputs[1])
			}
		})
	}
}

type queryConnection struct{ states []map[string]any }

func (c queryConnection) Invoke(_ context.Context, _ string, _, reply any, _ ...grpc.CallOption) error {
	raw, err := json.Marshal(map[string]any{"orchestrationState": c.states})
	if err != nil {
		return err
	}
	return protojson.Unmarshal(raw, reply.(proto.Message))
}

func (queryConnection) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("stream not expected")
}

// Upstream filters query results by tag after receiving them, so a read-only
// client must not read the payloads of instances the filter excludes.
func TestReadOnlyQueryHydratesOnlyTheMatchingInstances(t *testing.T) {
	options := memoryPayloadOptions(t)
	var reads atomic.Int32
	scenario := *options
	scenario.Resolver = scriptedResolver{func(ctx context.Context, location string) ([]byte, error) {
		reads.Add(1)
		return options.Resolver.Resolve(ctx, location)
	}}
	state := func(id, tag, input, output string) map[string]any {
		return map[string]any{
			"instanceId": id, "name": "echo", "tags": map[string]string{"env": tag},
			"createdTimestamp": "2026-01-01T00:00:00Z", "lastUpdatedTimestamp": "2026-01-01T00:00:00Z",
			"input": input, "output": output,
		}
	}
	matching, excluded := quoted(200), quoted(300)
	client := NewClient(queryConnection{states: []map[string]any{
		state("keep", "prod", `"small"`, offloaded(t, options, matching)),
		state("skip", "dev", offloaded(t, options, excluded), offloaded(t, options, excluded)),
	}}, WithClientLargePayloadReads(&scenario))

	result, err := client.QueryInstances(t.Context(), api.OrchestrationQuery{Tags: map[string]string{"env": "prod"}})
	if err != nil || len(result.Orchestrations) != 1 {
		t.Fatalf("query = %+v, %v", result, err)
	}
	if got := result.Orchestrations[0]; got.SerializedInput != `"small"` || got.SerializedOutput != matching {
		t.Fatalf("matching instance = %+v", got)
	}
	if reads.Load() != 1 {
		t.Fatalf("read %d payloads, want only the matching instance's", reads.Load())
	}

	failing := scenario
	failing.Resolver = scriptedResolver{func(context.Context, string) ([]byte, error) { return nil, errors.New("resolver down") }}
	client = NewClient(client.connection, WithClientLargePayloadReads(&failing))
	if _, err := client.QueryInstances(t.Context(), api.OrchestrationQuery{Tags: map[string]string{"env": "prod"}}); err == nil {
		t.Fatal("an unreadable matching payload was ignored")
	}
}
