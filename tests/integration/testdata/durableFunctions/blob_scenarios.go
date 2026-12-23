package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/azure/azure-functions-golang-worker/middleware/durabletask"
	"github.com/azure/azure-functions-golang-worker/sdk"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/task"
)

// generateRequest asks an activity to produce a string of Size characters.
type generateRequest struct {
	Size int `json:"size"`
}

type fanOutRequest struct {
	Count int `json:"count"`
	Size  int `json:"size"`
}

// registerBlobScenarios adds the boundary scenarios used by the extended
// offloading tests. Every route takes the request body as the raw JSON
// payload so tests control the exact serialized size.
func registerBlobScenarios(app *sdk.App, durable *durabletask.Durable) {
	durable.Orchestrator("BlobEcho", BlobEcho)
	durable.Orchestrator("BlobGenerate", BlobGenerate)
	durable.Orchestrator("BlobLargeInput", BlobLargeInput)
	durable.Orchestrator("BlobFanOut", BlobFanOut)
	durable.Activity("BlobAnyEcho", BlobAnyEcho)
	durable.Activity("BlobGenerateString", BlobGenerateString)
	durable.Orchestrator("BlobBytes", BlobBytes)
	durable.Activity("BlobGenerateBytes", BlobGenerateBytes)
	durable.Activity("BlobGenerateNamedBytes", BlobGenerateNamedBytes)

	startRaw := func(name, route, orchestration string) {
		app.HTTP(name, func(w http.ResponseWriter, r *http.Request) {
			client, ok := durabletask.ClientFromContext(r.Context())
			if !ok {
				http.Error(w, "durable client unavailable", http.StatusInternalServerError)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			id, err := client.ScheduleNewOrchestration(r.Context(), orchestration, api.WithRawInput(string(body)))
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]string{"id": string(id)})
		}, sdk.WithMethods("post"), sdk.WithRoute(route), sdk.WithAuth("anonymous"), durabletask.ClientInput())
	}
	startRaw("StartBlobEcho", "blob-offloading/echo", "BlobEcho")
	startRaw("StartBlobGenerate", "blob-offloading/generate", "BlobGenerate")
	startRaw("StartBlobLargeInput", "blob-offloading/large-input", "BlobLargeInput")
	startRaw("StartBlobFanOut", "blob-offloading/fanout", "BlobFanOut")
	startRaw("StartBlobBytes", "blob-offloading/bytes", "BlobBytes")

	// The host's status payload omits failure details on the Durable Task
	// Scheduler, so the failure text is read through the management client.
	// Backends that report failures in the status output have no details and
	// return an empty body.
	app.HTTP("BlobFailure", func(w http.ResponseWriter, r *http.Request) {
		client, ok := durabletask.ClientFromContext(r.Context())
		if !ok {
			http.Error(w, "durable client unavailable", http.StatusInternalServerError)
			return
		}
		meta, err := client.FetchOrchestrationMetadata(r.Context(), api.InstanceID(instanceIDFromPath(r, "blob-failure")))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if meta.FailureDetails != nil {
			fmt.Fprint(w, meta.FailureDetails.ErrorMessage)
		}
	}, sdk.WithMethods("get"), sdk.WithRoute("blob-failure/{id}"), sdk.WithAuth("anonymous"), durabletask.ClientInput())

	app.HTTP("BlobEntityRoundTrip", func(w http.ResponseWriter, r *http.Request) {
		client, ok := durabletask.ClientFromContext(r.Context())
		if !ok {
			http.Error(w, "durable client unavailable", http.StatusInternalServerError)
			return
		}
		var input largePayload
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			http.Error(w, "invalid payload: "+err.Error(), http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		id := api.NewEntityID("payload", fmt.Sprintf("client-%d", time.Now().UnixNano()))
		if err := client.SignalEntity(ctx, id, "set", api.WithSignalInput(input)); err != nil {
			http.Error(w, "signal entity: "+err.Error(), http.StatusInternalServerError)
			return
		}
		for {
			metadata, err := client.GetEntity(ctx, id)
			if err != nil {
				http.Error(w, "get entity: "+err.Error(), http.StatusInternalServerError)
				return
			}
			if metadata != nil && metadata.HasState {
				var state largePayload
				if err := metadata.ReadState(&state); err != nil {
					http.Error(w, "read entity state: "+err.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(state)
				return
			}
			select {
			case <-ctx.Done():
				http.Error(w, "timed out waiting for entity state", http.StatusGatewayTimeout)
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}, sdk.WithMethods("post"), sdk.WithRoute("blob-offloading/entity"), sdk.WithAuth("anonymous"), durabletask.ClientInput())
}

// BlobEcho sends its input through an activity and returns the result, so
// the orchestration input, activity input, activity output and orchestration
// output all carry the same application value.
func BlobEcho(ctx *task.OrchestrationContext) (any, error) {
	var input any
	if err := ctx.GetInput(&input); err != nil {
		return nil, err
	}
	var output any
	if err := ctx.CallActivity("BlobAnyEcho", task.WithActivityInput(input)).Await(&output); err != nil {
		return nil, err
	}
	return output, nil
}

// BlobGenerate returns the length of a string produced by an activity.
func BlobGenerate(ctx *task.OrchestrationContext) (any, error) {
	var request generateRequest
	if err := ctx.GetInput(&request); err != nil {
		return nil, err
	}
	var generated string
	if err := ctx.CallActivity("BlobGenerateString", task.WithActivityInput(request)).Await(&generated); err != nil {
		return nil, err
	}
	return len(generated), nil
}

// BlobLargeInput builds a large activity input itself, so the first blob write
// happens when the worker offloads this orchestration's own turn.
func BlobLargeInput(ctx *task.OrchestrationContext) (any, error) {
	var request generateRequest
	if err := ctx.GetInput(&request); err != nil {
		return nil, err
	}
	var echoed string
	if err := ctx.CallActivity("BlobAnyEcho", task.WithActivityInput(strings.Repeat("a", request.Size))).Await(&echoed); err != nil {
		return nil, err
	}
	return len(echoed), nil
}

// BlobFanOut runs Count concurrent activities that each return Size characters.
func BlobFanOut(ctx *task.OrchestrationContext) (any, error) {
	var request fanOutRequest
	if err := ctx.GetInput(&request); err != nil {
		return nil, err
	}
	tasks := make([]task.Task, request.Count)
	for i := range tasks {
		tasks[i] = ctx.CallActivity("BlobGenerateString",
			task.WithActivityInput(generateRequest{Size: request.Size + i}))
	}
	total := 0
	for i, t := range tasks {
		var generated string
		if err := t.Await(&generated); err != nil {
			return nil, err
		}
		if len(generated) != request.Size+i {
			return nil, fmt.Errorf("activity %d returned %d characters, want %d", i, len(generated), request.Size+i)
		}
		total += len(generated)
	}
	return total, nil
}

// namedBytes is a byte slice with its own type, which the worker treats like
// []byte.
type namedBytes []byte

// bytesRequest names the activity to call and how many bytes it returns.
type bytesRequest struct {
	Size     int    `json:"size"`
	Activity string `json:"activity"`
}

// BytesShape reports how an activity's byte result decoded in the
// orchestration. Each field is a fact about the value, not the value, so the
// reports for different sizes can be compared.
type BytesShape struct {
	AsBytesError   string `json:"asBytesError"`
	AsBytesMatches bool   `json:"asBytesMatches"`
	AsStringError  string `json:"asStringError"`
	// StringIsBase64 is true when the value decoded as a string is the base64
	// text of the bytes, which is how encoding/json writes a byte slice.
	StringIsBase64 bool   `json:"stringIsBase64"`
	AsAnyKind      string `json:"asAnyKind"`
}

func bytesPattern(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return b
}

// BlobBytes calls an activity that returns bytes and reports the shape in
// which the orchestration receives them.
func BlobBytes(ctx *task.OrchestrationContext) (any, error) {
	var request bytesRequest
	if err := ctx.GetInput(&request); err != nil {
		return nil, err
	}
	result := ctx.CallActivity(request.Activity, task.WithActivityInput(generateRequest{Size: request.Size}))
	want := bytesPattern(request.Size)
	var shape BytesShape

	var asBytes []byte
	if err := result.Await(&asBytes); err != nil {
		shape.AsBytesError = err.Error()
	} else {
		shape.AsBytesMatches = bytes.Equal(asBytes, want)
	}
	var asString string
	if err := result.Await(&asString); err != nil {
		shape.AsStringError = err.Error()
	} else {
		shape.StringIsBase64 = asString == base64.StdEncoding.EncodeToString(want)
	}
	var asAny any
	if err := result.Await(&asAny); err != nil {
		shape.AsAnyKind = "error: " + err.Error()
	} else {
		shape.AsAnyKind = fmt.Sprintf("%T", asAny)
	}
	return shape, nil
}

func BlobGenerateBytes(_ context.Context, request generateRequest) ([]byte, error) {
	return bytesPattern(request.Size), nil
}

func BlobGenerateNamedBytes(_ context.Context, request generateRequest) (namedBytes, error) {
	return namedBytes(bytesPattern(request.Size)), nil
}

func BlobAnyEcho(_ context.Context, input any) (any, error) {
	return input, nil
}

func BlobGenerateString(_ context.Context, request generateRequest) (string, error) {
	if request.Size < 0 {
		return "", errors.New("size must not be negative")
	}
	return strings.Repeat("g", request.Size), nil
}
