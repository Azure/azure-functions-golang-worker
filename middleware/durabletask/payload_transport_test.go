package durabletask

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/payload"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type urlPayloadStore struct {
	*payload.MemoryStore
	value []byte
}

const customPayloadURL = "https://payload.example.test/opaque-token"

func (s *urlPayloadStore) StoreToken(_ context.Context, value []byte) (string, error) {
	s.value = append([]byte(nil), value...)
	return customPayloadURL, nil
}

func (s *urlPayloadStore) ResolveToken(_ context.Context, _ string) ([]byte, error) {
	return s.value, nil
}

func (*urlPayloadStore) IsLargePayloadToken(value string) bool { return value == customPayloadURL }

func TestFunctionsCustomPayloadTokens(t *testing.T) {
	store := &urlPayloadStore{MemoryStore: payload.NewMemoryStore()}
	options := mustNormalizeLargePayloads(&api.LargePayloadOptions{
		Store: store, Resolver: store, TokenStore: store, ThresholdBytes: 8, MaxPayloadBytes: 1024,
	})
	for _, value := range []string{`"long application string"`, `{"value":"long application object"}`} {
		connection := &payloadConnection{}
		client := NewClient(connection, WithClientLargePayloads(options))
		if _, err := client.ScheduleNewOrchestration(t.Context(), "echo", api.WithRawInput(value)); err != nil {
			t.Fatal(err)
		}
		var wire map[string]functionsPayloadReference
		if err := json.Unmarshal([]byte(connection.input), &wire); err != nil ||
			wire[payloadEnvelopeKey].Reference != customPayloadURL || wire[payloadEnvelopeKey].Version != 1 {
			t.Fatalf("custom management token was not enveloped: %q, %v", connection.input, err)
		}
		got, err := transformPayload(t.Context(), options, connection.input, false)
		if err != nil || got != value {
			t.Fatalf("execution hydration = %q, %v; want %q", got, err, value)
		}
		if _, err := transformPayload(t.Context(), memoryPayloadOptions(t), connection.input, false); !errors.Is(err, api.ErrLargePayloadReference) {
			t.Fatalf("unrecognized custom envelope = %v", err)
		}
		result := newProto(t, "ExecutionCompletedEvent")
		setStringWrapper(result.ProtoReflect(), "result", value)
		if err := transformPayloadMessage(t.Context(), options, result.ProtoReflect(), true); err != nil {
			t.Fatal(err)
		}
		resultWire := stringWrapperField(result.ProtoReflect(), "result")
		if resultWire != connection.input {
			t.Fatalf("execution envelope %q differs from management %q", resultWire, connection.input)
		}
		underlying := &payloadTestStream{received: result}
		stream := functionsPayloadStream{
			ClientStream: underlying,
			connection:   functionsPayloadConnection{tokenStore: store},
		}
		request := newProto(t, "CreateInstanceRequest")
		setStringWrapper(request.ProtoReflect(), "input", customPayloadURL)
		if err := stream.SendMsg(request); err != nil {
			t.Fatal(err)
		}
		if got := stringWrapperField(underlying.sent.ProtoReflect(), "input"); got != resultWire {
			t.Fatalf("streamed outgoing custom token = %q; want %q", got, resultWire)
		}
		received := newProto(t, "ExecutionCompletedEvent")
		if err := stream.RecvMsg(received); err != nil {
			t.Fatal(err)
		}
		if got := stringWrapperField(received.ProtoReflect(), "result"); got != customPayloadURL {
			t.Fatalf("streamed custom token = %q", got)
		}
		metadata, err := client.FetchOrchestrationMetadata(t.Context(), "id", api.WithFetchPayloads(true))
		if err != nil || metadata.SerializedOutput != value {
			t.Fatalf("management hydration = %#v, %v", metadata, err)
		}
	}
	literal := `"` + customPayloadURL + `"`
	if got, err := wrapPayloadReference(literal, store); err != nil || got != literal {
		t.Fatalf("quoted application URL changed: %q, %v", got, err)
	}
}

func TestFunctionsPayloadEnvelopeAndCollisions(t *testing.T) {
	options := memoryPayloadOptions(t)
	value := `"application string"`
	token, err := transformPayload(t.Context(), options, value, true)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := wrapPayloadReference(token, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid([]byte(envelope)) || envelope[0] != '{' {
		t.Fatalf("reference is not a JSON object: %q", envelope)
	}
	hydrated, err := transformPayload(t.Context(), options, envelope, false)
	if err != nil || hydrated != value {
		t.Fatalf("envelope hydration=%q error=%v", hydrated, err)
	}
	if _, err := transformPayload(t.Context(), nil, envelope, false); !errors.Is(err, api.ErrFeatureNotSupported) {
		t.Fatalf("disabled envelope error=%v", err)
	}
	for _, malformed := range []string{
		`{"$durabletaskPayload":null}`,
		`{"$durabletaskPayload":"blob:v2:value"}`,
		`{"$durabletaskPayload":{"version":2,"reference":"blob:v2:value"}}`,
		`{"$durabletaskPayload":{"version":1,"reference":"ordinary value"}}`,
		`{"$durabletaskPayload":{"version":1,"reference":"blob:v2:value","unknown":1}}`,
		`{"$durabletaskPayload":{"Version":1,"Reference":"blob:v2:value"}}`,
		`{"$durabletaskPayload":{"version":1,"reference":"blob:v2:value"},"extra":true}`,
	} {
		if _, err := transformPayload(t.Context(), options, malformed, false); !errors.Is(err, api.ErrLargePayloadReference) {
			t.Fatalf("malformed envelope %s: %v", malformed, err)
		}
	}
	// All top-level uses of the reserved key are rejected as application
	// output, even a structurally valid envelope. This is not heuristic hydration.
	for _, collision := range []string{envelope, `{"$durabletaskPayload":"application object"}`} {
		for _, threshold := range []int{8, 1024} {
			copy := *options
			copy.ThresholdBytes = threshold
			if _, err := transformPayload(t.Context(), &copy, collision, true); !errors.Is(err, api.ErrLargePayloadReference) {
				t.Fatalf("output collision at threshold %d: %v", threshold, err)
			}
		}
	}
	for _, ordinary := range []string{
		`"blob:v2:literal application string"`,
		`"{\"$durabletaskPayload\":\"literal string\"}"`,
		`{"nested":{"$durabletaskPayload":"ordinary nested object"}}`,
	} {
		wire, err := wrapPayloadReference(ordinary, nil)
		if err != nil || wire != ordinary {
			t.Fatalf("ordinary JSON changed: %q %v", wire, err)
		}
	}
	client := NewClient(&payloadConnection{}, WithClientLargePayloads(options))
	if _, err := client.ScheduleNewOrchestration(t.Context(), "echo",
		api.WithInput(json.RawMessage(envelope))); !errors.Is(err, api.ErrLargePayloadReference) {
		t.Fatalf("management application collision=%v", err)
	}
	disabledConnection := &payloadConnection{}
	disabledClient := NewClient(disabledConnection)
	applicationObject := json.RawMessage(`{"$durabletaskPayload":"application object"}`)
	if _, err := disabledClient.ScheduleNewOrchestration(t.Context(), "echo", api.WithInput(applicationObject)); err != nil {
		t.Fatalf("disabled client changed application object behavior: %v", err)
	}
	if disabledConnection.input != string(applicationObject) {
		t.Fatalf("disabled management input=%q", disabledConnection.input)
	}
	if got, err := transformPayload(t.Context(), nil, string(applicationObject), true); err != nil || got != string(applicationObject) {
		t.Fatalf("disabled execution output=%q error=%v", got, err)
	}
}

type payloadTestStream struct {
	grpc.ClientStream
	sent     proto.Message
	received proto.Message
}

func (s *payloadTestStream) Context() context.Context { return context.Background() }

func (s *payloadTestStream) SendMsg(message any) error {
	s.sent = message.(proto.Message)
	return nil
}

func (s *payloadTestStream) RecvMsg(message any) error {
	proto.Merge(message.(proto.Message), s.received)
	return nil
}

func TestFunctionsPayloadStreamingManagement(t *testing.T) {
	token := "blob:v2:https://account.blob.core.windows.net/durabletask-payloads/payload"
	request := newProto(t, "CreateInstanceRequest")
	setStringWrapper(request.ProtoReflect(), "input", token)
	envelope, err := wrapPayloadReference(token, nil)
	if err != nil {
		t.Fatal(err)
	}
	event := newProto(t, "HistoryEvent")
	raw, _ := json.Marshal(map[string]any{
		"eventId": 1, "executionStarted": map[string]any{"name": "echo", "input": envelope},
	})
	if err := protojson.Unmarshal(raw, event); err != nil {
		t.Fatal(err)
	}
	underlying := &payloadTestStream{received: event}
	stream := functionsPayloadStream{ClientStream: underlying}
	if err := stream.SendMsg(request); err != nil {
		t.Fatal(err)
	}
	if got := stringWrapperField(underlying.sent.ProtoReflect(), "input"); got != envelope {
		t.Fatalf("streamed input=%q", got)
	}
	if got := stringWrapperField(request.ProtoReflect(), "input"); got != token {
		t.Fatal("stream send modified caller request")
	}
	result := newProto(t, "HistoryEvent")
	if err := stream.RecvMsg(result); err != nil {
		t.Fatal(err)
	}
	field := result.ProtoReflect().Descriptor().Fields().ByName("executionStarted")
	if got := stringWrapperField(result.ProtoReflect().Get(field).Message(), "input"); got != token {
		t.Fatalf("streamed response=%q", got)
	}
}

type rejectedPayloadConnection struct{ grpc.ClientConnInterface }

func (rejectedPayloadConnection) Invoke(context.Context, string, any, any, ...grpc.CallOption) error {
	return context.Canceled
}

func TestFunctionsPayloadConnectionPreservesRPCFailure(t *testing.T) {
	connection := functionsPayloadConnection{ClientConnInterface: rejectedPayloadConnection{}}
	if err := connection.Invoke(t.Context(), "test", newProto(t, "CreateInstanceRequest"),
		newProto(t, "CreateInstanceResponse")); !errors.Is(err, context.Canceled) {
		t.Fatalf("RPC failure=%v", err)
	}
}

func TestDisabledPayloadsKeepInlineObjectsWithReservedKey(t *testing.T) {
	for _, value := range []string{
		`{"$durabletaskPayload":"application object"}`,
		`{"$durabletaskPayload":{"version":2,"reference":"blob:v2:value"}}`,
		`{"$durabletaskPayload":{"version":1,"reference":"ordinary value"},"extra":true}`,
		`{"$durabletaskPayload":{"Version":1,"Reference":"blob:v2:value"}}`,
	} {
		got, err := transformPayload(t.Context(), nil, value, false)
		if err != nil || got != value {
			t.Fatalf("disabled inline %s = %q, %v", value, got, err)
		}
		if _, err := transformPayload(t.Context(), memoryPayloadOptions(t), value, false); !errors.Is(err, api.ErrLargePayloadReference) {
			t.Fatalf("enabled malformed %s: %v", value, err)
		}
		reply := newProto(t, "CreateInstanceRequest")
		setStringWrapper(reply.ProtoReflect(), "input", value)
		if err := transformPayloadWireMessage(reply.ProtoReflect(), false, nil, false); err != nil {
			t.Fatalf("disabled wire %s: %v", value, err)
		}
	}
}

func TestFunctionsPayloadRawManagementRejectsInvalidUTF8(t *testing.T) {
	invalid := `"` + strings.Repeat("a", 256) + "\xff\""
	for _, threshold := range []int{8, 128, 1024} {
		options := memoryPayloadOptions(t)
		options.ThresholdBytes = threshold
		client := NewClient(rejectedPayloadConnection{}, WithClientLargePayloads(options))
		for name, call := range map[string]func() error{
			"schedule": func() error {
				_, err := client.ScheduleNewOrchestration(t.Context(), "echo", api.WithRawInput(invalid))
				return err
			},
			"event": func() error {
				return client.RaiseEvent(t.Context(), "id", "event", api.WithRawEventData(invalid))
			},
			"terminate": func() error {
				return client.TerminateOrchestration(t.Context(), "id", api.WithRawOutput(invalid))
			},
			"signal": func() error {
				return client.SignalEntity(t.Context(), api.NewEntityID("echo", "key"), "echo", api.WithRawSignalInput(invalid))
			},
		} {
			if err := call(); err == nil || !strings.Contains(err.Error(), "not valid UTF-8") {
				t.Fatalf("%s threshold=%d error=%v", name, threshold, err)
			}
		}
	}
}

func TestFunctionsPayloadRawManagementCollision(t *testing.T) {
	for _, threshold := range []int{8, 1024} {
		options := memoryPayloadOptions(t)
		options.ThresholdBytes = threshold
		client := NewClient(rejectedPayloadConnection{}, WithClientLargePayloads(options))
		for _, input := range []string{
			`{"$durabletaskPayload":{"version":1,"reference":"blob:v2:https://account.blob.core.windows.net/durabletask-payloads/blob"}}`,
			`{"$durabletaskPayload":"malformed application object"}`,
		} {
			for name, call := range map[string]func() error{
				"schedule": func() error {
					_, err := client.ScheduleNewOrchestration(t.Context(), "echo", api.WithRawInput(input))
					return err
				},
				"event": func() error {
					return client.RaiseEvent(t.Context(), "id", "event", api.WithRawEventData(input))
				},
				"terminate": func() error {
					return client.TerminateOrchestration(t.Context(), "id", api.WithRawOutput(input))
				},
				"signal": func() error {
					return client.SignalEntity(t.Context(), api.NewEntityID("echo", "key"), "echo", api.WithRawSignalInput(input))
				},
			} {
				if err := call(); !errors.Is(err, api.ErrLargePayloadReference) {
					t.Fatalf("%s threshold=%d collision=%s error=%v", name, threshold, input, err)
				}
			}
			// Raw JSON strings containing the reserved key remain user strings.
			literal, _ := json.Marshal(`{"$durabletaskPayload":"literal string"}`)
			if _, err := client.ScheduleNewOrchestration(t.Context(), "echo", api.WithRawInput(string(literal))); err == nil || !strings.Contains(err.Error(), "context canceled") {
				t.Fatalf("literal string rejected before RPC: %v", err)
			}
			disabled := NewClient(rejectedPayloadConnection{})
			if _, err := disabled.ScheduleNewOrchestration(t.Context(), "echo",
				api.WithRawInput(`{"$durabletaskPayload":"application object"}`)); err == nil || !strings.Contains(err.Error(), "context canceled") {
				t.Fatalf("disabled raw object changed: %v", err)
			}
		}
		// Validation observes the final request once, preserving option override
		// semantics rather than rejecting an intermediate value replaced by a caller.
		client = NewClient(rejectedPayloadConnection{}, WithClientLargePayloads(memoryPayloadOptions(t)))
		if _, err := client.ScheduleNewOrchestration(t.Context(), "echo",
			api.WithRawInput(`{"$durabletaskPayload":"intermediate"}`),
			api.WithRawInput(`"`+strings.Repeat("x", 100)+`"`)); err == nil || !strings.Contains(err.Error(), "context canceled") {
			t.Fatalf("final raw input override: %v", err)
		}
		if _, err := client.ScheduleNewOrchestration(t.Context(), "echo",
			api.WithInput(map[string]any{"$durabletaskPayload": "intermediate"}),
			api.WithInput("safe")); err == nil || !strings.Contains(err.Error(), "context canceled") {
			t.Fatalf("final typed input override: %v", err)
		}
		if err := client.RaiseEvent(t.Context(), "id", "event",
			api.WithEventPayload(map[string]any{"$durabletaskPayload": "intermediate"}),
			api.WithEventPayload("safe")); err == nil || !strings.Contains(err.Error(), "context canceled") {
			t.Fatalf("final typed event override: %v", err)
		}
		if _, err := client.ScheduleNewOrchestration(t.Context(), "echo",
			api.WithInput("safe"),
			api.WithInput(map[string]any{"$durabletaskPayload": "final"})); !errors.Is(err, api.ErrLargePayloadReference) {
			t.Fatalf("final typed collision: %v", err)
		}
	}
}

// waitPayloadConnection answers the upstream wait RPCs with an instance whose
// input is payloadValue, after failing the first failures calls with failure.
type waitPayloadConnection struct {
	payloadValue string
	failure      error
	failures     int
	calls        int
}

func (c *waitPayloadConnection) Invoke(_ context.Context, _ string, _ any, reply any, _ ...grpc.CallOption) error {
	c.calls++
	if c.calls <= c.failures {
		return c.failure
	}
	raw, err := json.Marshal(map[string]any{
		"exists": true,
		"orchestrationState": map[string]any{
			"instanceId": "test-instance", "name": "echo", "orchestrationStatus": "ORCHESTRATION_STATUS_COMPLETED",
			"createdTimestamp": "2026-01-01T00:00:00Z", "lastUpdatedTimestamp": "2026-01-01T00:00:00Z",
			"input": c.payloadValue, "output": c.payloadValue,
		},
	})
	if err != nil {
		return err
	}
	return protojson.Unmarshal(raw, reply.(proto.Message))
}

func (*waitPayloadConnection) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, errors.New("stream not expected")
}

// TestWaitMethodsDoNotRetryPayloadErrors covers errors that persist across
// fetches. The upstream wait loops retry codes.Unknown until the context ends,
// so a payload error must reach the caller on the first response.
func TestWaitMethodsDoNotRetryPayloadErrors(t *testing.T) {
	options := memoryPayloadOptions(t)
	token, err := transformPayload(t.Context(), options, `"a long application value"`, true)
	if err != nil {
		t.Fatal(err)
	}
	reference, err := wrapPayloadReference(token, nil)
	if err != nil {
		t.Fatal(err)
	}
	failingStore, err := api.NormalizeLargePayloadOptions(&api.LargePayloadOptions{
		Store:           payload.NewMemoryStore(),
		Resolver:        failingPayloadStore{resolveErr: errors.New("storage account denied the read")},
		ThresholdBytes:  8,
		MaxPayloadBytes: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		options *api.LargePayloadOptions
		value   string
		want    string
	}{
		"malformed envelope": {options: options, value: `{"$durabletaskPayload":{"version":2,"reference":"x"}}`, want: "malformed Functions payload envelope"},
		"blob read failure":  {options: failingStore, value: reference, want: "storage account denied the read"},
	} {
		for method, wait := range map[string]func(*Client, context.Context) error{
			"start": func(c *Client, ctx context.Context) error {
				_, err := c.WaitForOrchestrationStart(ctx, "id", api.WithFetchPayloads(true))
				return err
			},
			"completion": func(c *Client, ctx context.Context) error {
				_, err := c.WaitForOrchestrationCompletion(ctx, "id", api.WithFetchPayloads(true))
				return err
			},
		} {
			t.Run(name+"/"+method, func(t *testing.T) {
				connection := &waitPayloadConnection{payloadValue: test.value}
				client := NewClient(connection, WithClientLargePayloads(test.options))
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				started := time.Now()
				err := wait(client, ctx)
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("error = %v, want text %q", err, test.want)
				}
				if ctx.Err() != nil || time.Since(started) > 5*time.Second {
					t.Fatalf("wait kept retrying for %s: %v", time.Since(started), err)
				}
				if connection.calls != 1 {
					t.Fatalf("wait fetched the instance %d times, want 1", connection.calls)
				}
			})
		}
	}
}

func TestWaitMethodsStillRetryTransientRPCErrors(t *testing.T) {
	options := memoryPayloadOptions(t)
	for method, wait := range map[string]func(*Client, context.Context) (*api.OrchestrationMetadata, error){
		"start": func(c *Client, ctx context.Context) (*api.OrchestrationMetadata, error) {
			return c.WaitForOrchestrationStart(ctx, "id")
		},
		"completion": func(c *Client, ctx context.Context) (*api.OrchestrationMetadata, error) {
			return c.WaitForOrchestrationCompletion(ctx, "id")
		},
	} {
		t.Run(method, func(t *testing.T) {
			connection := &waitPayloadConnection{
				payloadValue: `"inline"`,
				failure:      status.Error(codes.Unavailable, "backend restarting"),
				failures:     1,
			}
			client := NewClient(connection, WithClientLargePayloads(options))
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			metadata, err := wait(client, ctx)
			if err != nil || metadata == nil {
				t.Fatalf("wait = %v, %v", metadata, err)
			}
			if connection.calls != 2 {
				t.Fatalf("calls = %d, want the failed call and one retry", connection.calls)
			}
		})
	}
}
