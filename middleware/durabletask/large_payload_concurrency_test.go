package durabletask

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type scriptedResolver struct {
	resolve func(ctx context.Context, token string) ([]byte, error)
}

func (r scriptedResolver) Resolve(ctx context.Context, token string) ([]byte, error) {
	return r.resolve(ctx, token)
}

// externalizedActions returns an orchestrator response whose count schedule
// actions all carry an offloaded input, plus each reference's store location
// in message order.
func externalizedActions(t *testing.T, options *api.LargePayloadOptions, count int) (proto.Message, []string) {
	t.Helper()
	actions := make([]string, count)
	for i := range actions {
		actions[i] = fmt.Sprintf(`{"id":%d,"scheduleTask":{"name":"work","input":"%s"}}`, i, strings.Repeat(string(rune('a'+i)), 32))
	}
	message := newProto(t, "OrchestratorResponse")
	if err := protojson.Unmarshal([]byte(`{"actions":[`+strings.Join(actions, ",")+`]}`), message); err != nil {
		t.Fatal(err)
	}
	if err := transformPayloadMessage(t.Context(), options, message.ProtoReflect(), true); err != nil {
		t.Fatal(err)
	}
	collected, err := collectPayloadFields(nil, message.ProtoReflect())
	if err != nil {
		t.Fatal(err)
	}
	tokens := make([]string, len(collected))
	for i, field := range collected {
		token, err := unwrapPayloadReference(field.value(), options.TokenStore, true)
		if err != nil {
			t.Fatal(err)
		}
		descriptor, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, api.DurableTaskPayloadReferencePrefix))
		if err != nil {
			t.Fatal(err)
		}
		var ref payloadReference
		if err := json.Unmarshal(descriptor, &ref); err != nil {
			t.Fatal(err)
		}
		tokens[i] = ref.Location
	}
	return message, tokens
}

func TestLargePayloadMessageTransformIsBoundedAndConcurrent(t *testing.T) {
	options := memoryPayloadOptions(t)
	message, _ := externalizedActions(t, options, 3*maxConcurrentPayloadOperations)
	store := options.Resolver

	var inflight, peak atomic.Int32
	reached := make(chan struct{})
	var once sync.Once
	options.Resolver = scriptedResolver{func(ctx context.Context, token string) ([]byte, error) {
		current := inflight.Add(1)
		defer inflight.Add(-1)
		for {
			seen := peak.Load()
			if current <= seen || peak.CompareAndSwap(seen, current) {
				break
			}
		}
		if current == maxConcurrentPayloadOperations {
			once.Do(func() { close(reached) })
		}
		// Waiting for a full set of concurrent resolutions fails a sequential
		// implementation, and the pool size keeps the peak at the limit.
		select {
		case <-reached:
		case <-time.After(5 * time.Second):
			return nil, errors.New("payload operations did not run concurrently")
		}
		return store.Resolve(ctx, token)
	}}
	if err := transformPayloadMessage(t.Context(), options, message.ProtoReflect(), false); err != nil {
		t.Fatal(err)
	}
	if got := peak.Load(); got != maxConcurrentPayloadOperations {
		t.Fatalf("peak concurrency=%d, want %d", got, maxConcurrentPayloadOperations)
	}
	wire, _ := protojson.Marshal(message)
	if strings.Contains(string(wire), "durabletaskPayload") {
		t.Fatalf("references remained: %s", wire)
	}
}

func TestLargePayloadMessageTransformReportsEarliestFieldAndKeepsMessage(t *testing.T) {
	options := memoryPayloadOptions(t)
	message, tokens := externalizedActions(t, options, 3)
	before := proto.Clone(message)
	store := options.Resolver

	first, later := errors.New("first failure"), errors.New("later failure")
	laterReturned := make(chan struct{})
	options.Resolver = scriptedResolver{func(ctx context.Context, location string) ([]byte, error) {
		switch location {
		case tokens[1]:
			select {
			case <-laterReturned:
			case <-time.After(5 * time.Second):
			}
			return nil, first
		case tokens[2]:
			defer close(laterReturned)
			return nil, later
		}
		return store.Resolve(ctx, location)
	}}
	err := transformPayloadMessage(t.Context(), options, message.ProtoReflect(), false)
	if !errors.Is(err, first) || errors.Is(err, later) {
		t.Fatalf("error=%v, want the earliest field's failure", err)
	}
	if !proto.Equal(message, before) {
		t.Fatal("failed transform partially modified the message")
	}
}

func TestLargePayloadMessageTransformHonorsCancellation(t *testing.T) {
	options := memoryPayloadOptions(t)
	message, _ := externalizedActions(t, options, 3)
	before := proto.Clone(message)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := transformPayloadMessage(ctx, options, message.ProtoReflect(), false); !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v, want context.Canceled", err)
	}
	if !proto.Equal(message, before) {
		t.Fatal("cancelled transform modified the message")
	}
}

func TestLargePayloadMessageTransformConvertsStorePanicsToErrors(t *testing.T) {
	options := memoryPayloadOptions(t)
	message, _ := externalizedActions(t, options, 3)
	before := proto.Clone(message)
	options.Resolver = scriptedResolver{func(context.Context, string) ([]byte, error) { panic("boom") }}
	err := transformPayloadMessage(t.Context(), options, message.ProtoReflect(), false)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("error=%v, want the recovered panic", err)
	}
	if !proto.Equal(message, before) {
		t.Fatal("failed transform modified the message")
	}
}

func TestLargePayloadMiddlewareRejectsClientWithoutConnection(t *testing.T) {
	handBuilt := &Client{}
	if d := Middleware(WithClient(handBuilt), WithLargePayloads(nil)); d.client != handBuilt {
		t.Fatal("disabling payloads replaced a hand-built client")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("enabling payloads on a client without a connection did not fail at registration")
		}
	}()
	Middleware(WithClient(handBuilt), WithLargePayloads(memoryPayloadOptions(t)))
}

func TestEnvelopeObjectSkipsPayloadsThatCannotCarryTheKey(t *testing.T) {
	for _, value := range []string{"", "[1]", `"text"`, "null", `{"a":1}`, strings.Repeat("1", 1<<16), `{"$durabletaskPayload"`} {
		if object, ok := envelopeObject(value); ok || object != nil {
			t.Errorf("envelopeObject(%.24q) parsed a payload without the key", value)
		}
	}
	for _, value := range []string{" \n{\"$durabletaskPayload\":1}", `{"\u0024durabletaskPayload":1}`} {
		if object, ok := envelopeObject(value); !ok || len(object) != 1 {
			t.Errorf("envelopeObject(%q) = %v %t", value, object, ok)
		}
	}
	for _, value := range []string{`{"\u0024durabletaskPayload":{"version":1,"reference":"blob:v2:x"}}`, `{"$durabletaskPayload":1}`} {
		if err := rejectPayloadEnvelope(value); !errors.Is(err, api.ErrLargePayloadReference) {
			t.Errorf("rejectPayloadEnvelope(%q)=%v", value, err)
		}
	}
}
