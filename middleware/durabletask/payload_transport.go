package durabletask

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/microsoft/durabletask-go/api"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Functions parses activity inputs as JSON before dispatch. Its Azure Storage
// backend also treats any raw absolute URI as a backend-owned message reference.
// A reserved JSON object transports the upstream token without either ambiguity.
// A plain JSON string cannot do this without colliding with application strings.
const payloadEnvelopeKey = "$durabletaskPayload"

type functionsPayloadReference struct {
	Version   int    `json:"version"`
	Reference string `json:"reference"`
}

// envelopeObject parses value when it is a JSON object that could carry the
// reserved envelope key. Cheap checks keep large application payloads from
// being scanned only to be passed through. The escape check covers keys
// written with a \u sequence, which JSON decodes to the same name.
func envelopeObject(value string) (map[string]json.RawMessage, bool) {
	if trimmed := strings.TrimLeft(value, " \t\r\n"); !strings.HasPrefix(trimmed, "{") {
		return nil, false
	}
	if !strings.Contains(value, payloadEnvelopeKey) && !strings.Contains(value, `\u`) {
		return nil, false
	}
	var object map[string]json.RawMessage
	return object, json.Unmarshal([]byte(value), &object) == nil && object != nil
}

// validateOutgoingPayload rejects text that protobuf would refuse inline. A
// stored reference would otherwise hide invalid UTF-8, and JSON decoding after
// hydration would silently replace it with U+FFFD.
func validateOutgoingPayload(value string) error {
	if !utf8.ValidString(value) {
		return errors.New("durabletask: payload is not valid UTF-8")
	}
	return rejectPayloadEnvelope(value)
}

func rejectPayloadEnvelope(value string) error {
	if object, ok := envelopeObject(value); ok {
		if _, present := object[payloadEnvelopeKey]; present {
			return fmt.Errorf("%w: %s is reserved for Functions payload references", api.ErrLargePayloadReference, payloadEnvelopeKey)
		}
	}
	return nil
}

func isPayloadReference(value string, store api.LargePayloadTokenStore) bool {
	return api.IsLargePayloadReference(value) || (store != nil && store.IsLargePayloadToken(value))
}

func wrapPayloadReference(value string, store api.LargePayloadTokenStore) (string, error) {
	if !isPayloadReference(value, store) {
		return value, nil
	}
	raw, err := json.Marshal(map[string]functionsPayloadReference{payloadEnvelopeKey: {Version: 1, Reference: value}})
	if err != nil {
		return "", fmt.Errorf("durabletask: encode Functions payload reference: %w", err)
	}
	return string(raw), nil
}

// exactReferenceKeys rejects spellings such as "Version" that encoding/json
// would otherwise match to the struct fields case-insensitively.
func exactReferenceKeys(raw json.RawMessage) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	_, hasVersion := fields["version"]
	_, hasReference := fields["reference"]
	return len(fields) == 2 && hasVersion && hasReference
}

// strict distinguishes enabled offloading, where the key is reserved and any
// malformed envelope is an error, from disabled offloading, where only a
// genuine reference is recognized and other objects remain application data.
func unwrapPayloadReference(value string, store api.LargePayloadTokenStore, strict bool) (string, error) {
	object, ok := envelopeObject(value)
	raw, present := object[payloadEnvelopeKey]
	if !ok || !present {
		return value, nil
	}
	var reference functionsPayloadReference
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if len(object) != 1 || decoder.Decode(&reference) != nil || !exactReferenceKeys(raw) ||
		reference.Version != 1 || !isPayloadReference(reference.Reference, store) {
		if !strict {
			return value, nil
		}
		return "", fmt.Errorf("%w: malformed Functions payload envelope", api.ErrLargePayloadReference)
	}
	return reference.Reference, nil
}

// payloadConnection adapts only protobuf application-payload fields. Upstream
// management methods retain ownership of serialization, offloading, hydration
// and their errors. The borrowed underlying connection is never closed here.
// With readOptions set, upstream offloading is off and this adapter instead
// resolves references in responses, leaving new payloads inline.
type functionsPayloadConnection struct {
	grpc.ClientConnInterface
	tokenStore  api.LargePayloadTokenStore
	strict      bool
	readOptions *api.LargePayloadOptions
}

func (c functionsPayloadConnection) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	request, ok := args.(proto.Message)
	if !ok {
		return fmt.Errorf("durabletask: management request %T is not protobuf", args)
	}
	if c.readOptions != nil {
		if err := validatePayloadMessage(request.ProtoReflect()); err != nil {
			return err
		}
	} else {
		request = proto.Clone(request)
		if err := transformPayloadWireMessage(request.ProtoReflect(), true, c.tokenStore, c.strict); err != nil {
			return err
		}
	}
	if err := c.ClientConnInterface.Invoke(ctx, method, request, reply, opts...); err != nil {
		return err
	}
	response, ok := reply.(proto.Message)
	if !ok {
		return fmt.Errorf("durabletask: management response %T is not protobuf", reply)
	}
	return c.receive(ctx, response)
}

func (c functionsPayloadConnection) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	stream, err := c.ClientConnInterface.NewStream(ctx, desc, method, opts...)
	if err != nil {
		return nil, err
	}
	return functionsPayloadStream{ClientStream: stream, connection: c}, nil
}

// receive converts the application payloads of an incoming message.
func (c functionsPayloadConnection) receive(ctx context.Context, response proto.Message) error {
	// Upstream filters query results by tag after receiving them. Leaving these
	// untouched lets Client.QueryInstances hydrate only the matches.
	if c.readOptions != nil {
		if response.ProtoReflect().Descriptor().Name() == "QueryInstancesResponse" {
			return nil
		}
		return transformPayloadMessage(withoutPayloadTurn(ctx), c.readOptions, response.ProtoReflect(), false)
	}
	return transformPayloadWireMessage(response.ProtoReflect(), false, c.tokenStore, c.strict)
}

type functionsPayloadStream struct {
	grpc.ClientStream
	connection functionsPayloadConnection
}

func (s functionsPayloadStream) SendMsg(message any) error {
	if s.connection.readOptions != nil {
		request, ok := message.(proto.Message)
		if !ok {
			return fmt.Errorf("durabletask: streamed management request %T is not protobuf", message)
		}
		if err := validatePayloadMessage(request.ProtoReflect()); err != nil {
			return err
		}
		return s.ClientStream.SendMsg(message)
	}
	request, ok := message.(proto.Message)
	if !ok {
		return fmt.Errorf("durabletask: streamed management request %T is not protobuf", message)
	}
	request = proto.Clone(request)
	if err := transformPayloadWireMessage(request.ProtoReflect(), true, s.connection.tokenStore, s.connection.strict); err != nil {
		return err
	}
	return s.ClientStream.SendMsg(request)
}

func (s functionsPayloadStream) RecvMsg(message any) error {
	if err := s.ClientStream.RecvMsg(message); err != nil {
		return err
	}
	response, ok := message.(proto.Message)
	if !ok {
		return fmt.Errorf("durabletask: streamed management response %T is not protobuf", message)
	}
	return s.connection.receive(s.ClientStream.Context(), response)
}

func transformPayloadWireMessage(message protoreflect.Message, outgoing bool, store api.LargePayloadTokenStore, strict bool) error {
	return rewritePayloadFields(message, func(value string) (string, error) {
		if outgoing {
			return wrapPayloadReference(value, store)
		}
		return unwrapPayloadReference(value, store, strict)
	})
}
