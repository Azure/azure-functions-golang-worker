package durabletask

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/task"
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

// Like durabletask-go's worker, the orchestration and entity runners ask the
// host to deliver the work again when a payload fails its integrity check, and
// an activity reports it as its failure.
func TestCorruptPayloadsInEveryRunner(t *testing.T) {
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
			if result, err := d.runner.loadAndRun(t.Context(), history); err != nil ||
				!decodedResponseFlag(t, result, "OrchestratorResponse", "requiresHistory") {
				t.Errorf("orchestration = %q, %v", result, err)
			}
			batch := marshalEntityBatch(t, map[string]any{
				"instanceId": "@echo@key",
				"operations": []any{map[string]any{"operation": "echo", "requestId": "75c3c988-b119-46da-b267-6f1b9d7ac930", "input": input}},
			})
			result, err := runEntityBatch(t.Context(), d.registry, batch, scenario)
			if err != nil || !decodedResponseFlag(t, result, "EntityBatchResult", "requiresState") {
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
