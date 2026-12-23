package durabletask

import (
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/microsoft/durabletask-go/api"
)

var payloadFuzzSeeds = []string{
	"", "null", `""`, "plain text", `"a string"`, `{"a":1}`, strings.Repeat("x", 8), strings.Repeat("x", 9),
	strings.Repeat("é", 600), `{"$durabletaskPayload":{"version":1,"reference":"blob:v2:x"}}`,
	`{"$durabletaskPayload":{"version":1}}`, `{"\u0024durabletaskPayload":{}}`, `{"$durabletaskPayload":null}`,
	`blob:v2:https://example.com/c/b`, `durabletask-payload:v1:AAAA`, `{"nested":{"$durabletaskPayload":1}}`,
}

// FuzzLargePayloadRoundTrip checks the Functions transport for arbitrary
// application text: it is either rejected explicitly or offloaded by size and
// hydrated back to exactly the same value through the envelope.
func FuzzLargePayloadRoundTrip(f *testing.F) {
	for _, seed := range payloadFuzzSeeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		options := memoryPayloadOptions(t) // threshold 8, cap 1024
		stored, err := transformPayload(t.Context(), options, value, true)

		switch {
		case !utf8.ValidString(value):
			if err == nil || !strings.Contains(err.Error(), "not valid UTF-8") {
				t.Fatalf("invalid UTF-8 %q: error=%v", value, err)
			}
			return
		case rejectPayloadEnvelope(value) != nil:
			if !errors.Is(err, api.ErrLargePayloadReference) {
				t.Fatalf("reserved key %q: error=%v, want ErrLargePayloadReference", value, err)
			}
			return
		case api.IsLargePayloadReference(value):
			// Looks like a native reference rather than application data.
			return
		case len(value) > options.MaxPayloadBytes:
			if !errors.Is(err, api.ErrLargePayloadTooLarge) {
				t.Fatalf("%d bytes: error=%v, want ErrLargePayloadTooLarge", len(value), err)
			}
			return
		case err != nil:
			t.Fatalf("externalize %q: %v", value, err)
		}

		if offloaded := api.IsLargePayloadReference(stored); offloaded != (len(value) > options.ThresholdBytes) {
			t.Fatalf("%d bytes: offloaded=%t, threshold %d", len(value), offloaded, options.ThresholdBytes)
		}
		wire, err := wrapPayloadReference(stored, options.TokenStore)
		if err != nil {
			t.Fatal(err)
		}
		if (wire != stored) != api.IsLargePayloadReference(stored) {
			t.Fatalf("wire %q for stored %q: only references may be wrapped", wire, stored)
		}
		hydrated, err := transformPayload(t.Context(), options, wire, false)
		if err != nil || hydrated != value {
			t.Fatalf("round trip of %q gave %q, error %v", value, hydrated, err)
		}
	})
}

// FuzzUnwrapPayloadReference checks the envelope decoder never panics and
// never changes a value unless it is a genuine envelope.
func FuzzUnwrapPayloadReference(f *testing.F) {
	for _, seed := range payloadFuzzSeeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, value string) {
		if !utf8.ValidString(value) {
			t.Skip("protobuf strings, and so payload tokens, are valid UTF-8")
		}
		for _, strict := range []bool{false, true} {
			got, err := unwrapPayloadReference(value, nil, strict)
			if err == nil && got != value && !api.IsLargePayloadReference(got) {
				t.Fatalf("strict=%t: %q unwrapped to non-reference %q", strict, value, got)
			}
			if !strict && err != nil {
				t.Fatalf("disabled mode rejected application value %q: %v", value, err)
			}
		}
		if wrapped, err := wrapPayloadReference(value, nil); err != nil {
			t.Fatal(err)
		} else if api.IsLargePayloadReference(value) {
			if got, err := unwrapPayloadReference(wrapped, nil, true); err != nil || got != value {
				t.Fatalf("wrap/unwrap of reference %q gave %q, error %v", value, got, err)
			}
		} else if wrapped != value {
			t.Fatalf("wrap changed non-reference %q to %q", value, wrapped)
		}
	})
}
