package durabletask

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/task"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestRunEntityBatch_PreservesOrderedStateAndResults(t *testing.T) {
	d := Middleware()
	d.Entity("counter", func(ctx *task.EntityContext) (any, error) {
		var increment int
		if err := ctx.GetInput(&increment); err != nil {
			return nil, err
		}
		count := 0
		if ctx.HasState() {
			if err := ctx.GetState(&count); err != nil {
				return nil, err
			}
		}
		count += increment
		if err := ctx.SetState(count); err != nil {
			return nil, err
		}
		return count, nil
	})

	encoded := marshalEntityBatch(t, map[string]any{
		"instanceId":  "@counter@key",
		"entityState": "5",
		"operations": []any{
			map[string]any{"operation": "add", "requestId": "75c3c988-b119-46da-b267-6f1b9d7ac930", "input": "2"},
			map[string]any{"operation": "add", "requestId": "30b57099-4f46-4875-963a-813de87aa6e7", "input": "3"},
		},
	})

	result := runAndDecodeEntityBatch(t, d.registry, encoded)
	if got, want := entityResultStrings(t, result), []string{"7", "10"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("ordered operation results = %v, want %v", got, want)
	}
	if got := entityStringField(t, result, "entityState"); got != "10" {
		t.Fatalf("final entity state = %q, want 10", got)
	}
}

func TestRunEntityBatch_DistinguishesAbsentAndPresentEmptyState(t *testing.T) {
	d := Middleware(WithEntity("presence", func(ctx *task.EntityContext) (any, error) {
		return ctx.HasState(), nil
	}))

	for _, test := range []struct {
		name        string
		include     bool
		state       string
		wantPresent bool
	}{
		{name: "absent", include: false, wantPresent: false},
		{name: "present empty", include: true, state: "", wantPresent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := map[string]any{
				"instanceId": "@presence@key",
				"operations": []any{
					map[string]any{"operation": "exists", "requestId": "4a4e598b-7c35-482b-a8a0-64b0a0541dfc"},
				},
			}
			if test.include {
				request["entityState"] = test.state
			}
			result := runAndDecodeEntityBatch(t, d.registry, marshalEntityBatch(t, request))
			if got := entityResultStrings(t, result); len(got) != 1 || got[0] != fmt.Sprint(test.wantPresent) {
				t.Fatalf("HasState result = %v, want %t", got, test.wantPresent)
			}
			if got := entityStringField(t, result, "entityState"); got != test.state {
				t.Fatalf("entity state = %q, want %q", got, test.state)
			}
		})
	}
}

func TestRunEntityBatch_DeletesStateAndRollsBackFailedOperation(t *testing.T) {
	d := Middleware(WithEntity("counter", func(ctx *task.EntityContext) (any, error) {
		switch ctx.Operation {
		case "fail":
			if err := ctx.SetState(99); err != nil {
				return nil, err
			}
			return nil, errors.New("expected operation failure")
		case "increment":
			var count int
			if err := ctx.GetState(&count); err != nil {
				return nil, err
			}
			count++
			if err := ctx.SetState(count); err != nil {
				return nil, err
			}
			return count, nil
		case "delete":
			ctx.DeleteState()
			return nil, nil
		default:
			return nil, fmt.Errorf("unexpected operation %q", ctx.Operation)
		}
	}))

	result := runAndDecodeEntityBatch(t, d.registry, marshalEntityBatch(t, map[string]any{
		"instanceId":  "@counter@key",
		"entityState": "4",
		"operations": []any{
			map[string]any{"operation": "fail", "requestId": "13d9439f-a16b-4ce2-88f2-5ad755d2e06a"},
			map[string]any{"operation": "increment", "requestId": "f069ed40-f5b0-465e-a555-a98691f39a3f"},
		},
	}))
	if got := entityFailureCount(t, result); got != 1 {
		t.Fatalf("failed operation count = %d, want 1", got)
	}
	if got := entityStringField(t, result, "entityState"); got != "5" {
		t.Fatalf("state after rollback and next operation = %q, want 5", got)
	}

	result = runAndDecodeEntityBatch(t, d.registry, marshalEntityBatch(t, map[string]any{
		"instanceId":  "@counter@key",
		"entityState": "5",
		"operations": []any{
			map[string]any{"operation": "delete", "requestId": "116a6b59-1fd4-4b31-b4b8-c7ec18948903"},
		},
	}))
	if hasEntityField(result, "entityState") {
		t.Fatalf("deleted state is still present: %v", result)
	}
}

func TestRunEntityBatch_EmitsImmediateAndScheduledSignals(t *testing.T) {
	scheduled := time.Date(2027, time.January, 2, 3, 4, 5, 0, time.UTC)
	d := Middleware(WithEntity("counter", func(ctx *task.EntityContext) (any, error) {
		id := api.NewEntityID("counter", "destination")
		if err := ctx.SignalEntity(id, "immediate", 1); err != nil {
			return nil, err
		}
		if err := ctx.SignalEntityAt(id, scheduled, "scheduled", 2); err != nil {
			return nil, err
		}
		return nil, nil
	}))

	result := runAndDecodeEntityBatch(t, d.registry, marshalEntityBatch(t, map[string]any{
		"instanceId": "@counter@source",
		"operations": []any{
			map[string]any{"operation": "emit", "requestId": "9efbc536-1075-4d24-a29c-d1accfbdc683"},
		},
	}))
	actions := entityListField(t, result, "actions")
	if actions.Len() != 2 {
		t.Fatalf("action count = %d, want 2", actions.Len())
	}
	for i := 0; i < actions.Len(); i++ {
		action := actions.Get(i).Message()
		oneof := action.Descriptor().Oneofs().ByName("operationActionType")
		if oneof == nil || action.WhichOneof(oneof).Name() != "sendSignal" {
			t.Fatalf("action %d is not a signal: %v", i, action)
		}
	}
}

func TestRunEntityBatch_RejectsMalformedAndUnsupportedRequests(t *testing.T) {
	d := Middleware(WithEntity("counter", func(*task.EntityContext) (any, error) { return nil, nil }))
	for _, test := range []struct {
		name    string
		encoded string
		want    string
	}{
		{name: "invalid base64", encoded: "!", want: "base64"},
		{name: "invalid protobuf", encoded: base64.StdEncoding.EncodeToString([]byte{0xff}), want: "parse Functions entity batch request"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := runEntityBatch(context.Background(), d.registry, test.encoded); err == nil || !contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want containing %q", err, test.want)
			}
		})
	}

	request := map[string]any{
		"instanceId": "@counter@key",
		"properties": map[string]any{"RollbackEntityOperationsOnExceptions": false},
	}
	if _, err := runEntityBatch(context.Background(), d.registry, marshalEntityBatch(t, request)); err == nil || !contains(err.Error(), "does not support") {
		t.Fatalf("rollback=false error = %v, want explicit unsupported error", err)
	}

	request["properties"] = map[string]any{"IncludeState": false}
	result := runAndDecodeEntityBatch(t, d.registry, marshalEntityBatch(t, request))
	if !entityBoolField(t, result, "requiresState") {
		t.Fatal("IncludeState=false must return RequiresState")
	}
}

type reflectedCounterState struct {
	Value int `json:"value"`
}

type reflectedCounter struct {
	task.EntityObjectBase[reflectedCounterState]
	closed *bool
}

func (c *reflectedCounter) Add(n int) int {
	c.State().Value += n
	return c.State().Value
}

func (c *reflectedCounter) CloseEntityBatch(context.Context) error {
	*c.closed = true
	return nil
}

func TestEntityFactorySupportsReflectedObjectsAndCleanup(t *testing.T) {
	closed := false
	d := Middleware(WithEntityFactory("Counter", task.NewEntityObjectFactory[reflectedCounterState, *reflectedCounter](
		func(factoryCtx task.EntityFactoryContext) (*reflectedCounter, error) {
			if factoryCtx.ID.Name != "counter" || factoryCtx.ID.Key != "key" {
				t.Fatalf("factory entity ID = %v", factoryCtx.ID)
			}
			return &reflectedCounter{closed: &closed}, nil
		},
	)))

	// Operation and entity names are matched case-insensitively.
	encoded := marshalEntityBatch(t, map[string]any{
		"instanceId": "@counter@key",
		"operations": []any{
			map[string]any{"operation": "add", "requestId": "9f9b09b2-adf8-4ca4-8a80-443574cb04ac", "input": "2"},
			map[string]any{"operation": "ADD", "requestId": "e84081e1-b653-48ed-af1c-9aac92acbba0", "input": "3"},
		},
	})
	result := runAndDecodeEntityBatch(t, d.registry, encoded)
	if got, want := entityResultStrings(t, result), []string{"2", "5"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("reflected operation results = %v, want %v", got, want)
	}
	if got := entityStringField(t, result, "entityState"); got != `{"value":5}` {
		t.Fatalf("final entity state = %q", got)
	}
	if !closed {
		t.Fatal("batch Close was not called")
	}
}
// Entity and orchestrator names, or any durable function names differing only by
// case, clash in the Functions host index even though they use different
// triggers. The host would reject the whole app, so registration must refuse them.
func TestRegistrationRejectsNameClashAcrossTriggersIgnoringCase(t *testing.T) {
	orchestrator := func(*task.OrchestrationContext) (any, error) { return nil, nil }
	entity := func(*task.EntityContext) (any, error) { return nil, nil }
	factory := func(task.EntityFactoryContext) (task.EntityBatch, error) {
		return task.EntityBatch{Entity: entity}, nil
	}
	activity := func(context.Context) error { return nil }
	register := map[string]func(*Durable, string){
		"orchestrator":   func(d *Durable, n string) { d.Orchestrator(n, orchestrator) },
		"activity":       func(d *Durable, n string) { d.Activity(n, activity) },
		"entity":         func(d *Durable, n string) { d.Entity(n, entity) },
		"entity factory": func(d *Durable, n string) { d.EntityFactory(n, factory) },
	}
	for firstKind, first := range register {
		for secondKind, second := range register {
			t.Run(firstKind+" then "+secondKind, func(t *testing.T) {
				d := Middleware()
				first(d, "Counter")
				defer func() {
					msg, _ := recover().(string)
					if !strings.Contains(msg, "unique across orchestrators, activities, and entities") {
						t.Fatalf("panic = %q, want a function name clash error", msg)
					}
					if len(d.ProvidedFunctions()) != 1 {
						t.Fatalf("provided %d functions, want only the first", len(d.ProvidedFunctions()))
					}
				}()
				second(d, "counter")
			})
		}
	}
}

func TestEntityRegistrationRejectsInvalidInput(t *testing.T) {
	handler := func(*task.EntityContext) (any, error) { return nil, nil }
	factory := func(task.EntityFactoryContext) (task.EntityBatch, error) {
		return task.EntityBatch{Entity: handler}, nil
	}
	cases := []struct {
		name     string
		register func(*Durable)
	}{
		{"nil entity", func(d *Durable) { d.Entity("Nil", nil) }},
		{"nil factory", func(d *Durable) { d.EntityFactory("Nil", nil) }},
		{"empty name", func(d *Durable) { d.Entity("", handler) }},
		{"at sign in name", func(d *Durable) { d.Entity("a@b", handler) }},
		{"wildcard entity", func(d *Durable) { d.Entity("*", handler) }},
		{"wildcard factory", func(d *Durable) { d.EntityFactory("*", factory) }},
		{"case-insensitive duplicate", func(d *Durable) {
			d.Entity("Dup", handler)
			d.EntityFactory("dUP", factory)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if _, ok := recover().(string); !ok {
					t.Fatal("expected a string panic")
				}
			}()
			tc.register(Middleware())
		})
	}
}

// The Functions host never reports whether an operation was a signal or a call.
func TestRunEntityBatch_IsSignalIsAlwaysFalse(t *testing.T) {
	var seen []bool
	d := Middleware(WithEntity("Probe", func(ctx *task.EntityContext) (any, error) {
		seen = append(seen, ctx.IsSignal)
		return nil, nil
	}))
	encoded := marshalEntityBatch(t, map[string]any{
		"instanceId": "@probe@key",
		"operations": []any{
			map[string]any{"operation": "a", "requestId": "9f9b09b2-adf8-4ca4-8a80-443574cb04ac"},
			map[string]any{"operation": "b", "requestId": "e84081e1-b653-48ed-af1c-9aac92acbba0"},
		},
	})
	runAndDecodeEntityBatch(t, d.registry, encoded)
	if len(seen) != 2 || seen[0] || seen[1] {
		t.Fatalf("IsSignal values = %v, want [false false]", seen)
	}
}

type invocationKey struct{}

type recordingLogHandler struct {
	contexts *[]context.Context
}

func (h recordingLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h recordingLogHandler) Handle(ctx context.Context, _ slog.Record) error {
	*h.contexts = append(*h.contexts, ctx)
	return nil
}

func (h recordingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h recordingLogHandler) WithGroup(string) slog.Handler { return h }

// Upstream's entity logger is not bound to the invocation context, so the runner
// must bind it for invocation IDs and trace correlation.
func TestRunEntityBatch_LoggerCarriesInvocationContext(t *testing.T) {
	var contexts []context.Context
	previous := slog.Default()
	slog.SetDefault(slog.New(recordingLogHandler{contexts: &contexts}))
	defer slog.SetDefault(previous)

	d := Middleware(WithEntity("logger", func(ctx *task.EntityContext) (any, error) {
		ctx.Logger().Info("from entity")
		return nil, nil
	}))
	encoded := marshalEntityBatch(t, map[string]any{
		"instanceId": "@logger@key",
		"operations": []any{
			map[string]any{"operation": "log", "requestId": "0c0c3a54-8e61-43c5-8d3d-0a46f5c2a3a4"},
		},
	})
	invocation := context.WithValue(context.Background(), invocationKey{}, "invocation")
	result, err := runEntityBatch(invocation, d.registry, encoded)
	if err != nil {
		t.Fatalf("run entity batch: %v", err)
	}
	if result == "" {
		t.Fatal("empty entity batch result")
	}
	for _, logged := range contexts {
		if logged.Value(invocationKey{}) == "invocation" {
			return
		}
	}
	t.Fatalf("no entity log record carried the invocation context (%d records)", len(contexts))
}

func marshalEntityBatch(t *testing.T, request map[string]any) string {
	t.Helper()
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	message := newProto(t, "EntityBatchRequest")
	if err := protojson.Unmarshal(raw, message); err != nil {
		t.Fatalf("build entity batch: %v", err)
	}
	encoded, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(encoded)
}

func runAndDecodeEntityBatch(t *testing.T, registry *task.TaskRegistry, encoded string) protoreflect.Message {
	t.Helper()
	result, err := runEntityBatch(context.Background(), registry, encoded)
	if err != nil {
		t.Fatalf("run entity batch: %v", err)
	}
	raw, err := base64.StdEncoding.DecodeString(result)
	if err != nil {
		t.Fatal(err)
	}
	message := newProto(t, "EntityBatchResult")
	if err := proto.Unmarshal(raw, message); err != nil {
		t.Fatalf("decode entity result: %v", err)
	}
	return message.ProtoReflect()
}

func entityResultStrings(t *testing.T, result protoreflect.Message) []string {
	t.Helper()
	results := entityListField(t, result, "results")
	values := make([]string, results.Len())
	for i := 0; i < results.Len(); i++ {
		success := results.Get(i).Message().Get(
			results.Get(i).Message().Descriptor().Fields().ByName("success"),
		).Message()
		wrapper := success.Get(success.Descriptor().Fields().ByName("result")).Message()
		values[i] = wrapper.Get(wrapper.Descriptor().Fields().ByName("value")).String()
	}
	return values
}

func entityFailureCount(t *testing.T, result protoreflect.Message) int {
	t.Helper()
	results := entityListField(t, result, "results")
	count := 0
	for i := 0; i < results.Len(); i++ {
		oneof := results.Get(i).Message().Descriptor().Oneofs().ByName("resultType")
		if results.Get(i).Message().WhichOneof(oneof).Name() == "failure" {
			count++
		}
	}
	return count
}

func entityStringField(t *testing.T, message protoreflect.Message, name protoreflect.Name) string {
	t.Helper()
	field := message.Descriptor().Fields().ByName(name)
	if field == nil || !message.Has(field) {
		return ""
	}
	return message.Get(field).Message().Get(
		message.Get(field).Message().Descriptor().Fields().ByName("value"),
	).String()
}

func entityBoolField(t *testing.T, message protoreflect.Message, name protoreflect.Name) bool {
	t.Helper()
	field := message.Descriptor().Fields().ByName(name)
	return field != nil && message.Get(field).Bool()
}

func entityListField(t *testing.T, message protoreflect.Message, name protoreflect.Name) protoreflect.List {
	t.Helper()
	field := message.Descriptor().Fields().ByName(name)
	if field == nil || !field.IsList() {
		t.Fatalf("protobuf field %q is not a list", name)
	}
	return message.Get(field).List()
}

func hasEntityField(message protoreflect.Message, name protoreflect.Name) bool {
	field := message.Descriptor().Fields().ByName(name)
	return field != nil && message.Has(field)
}

func contains(value, part string) bool {
	return strings.Contains(value, part)
}
