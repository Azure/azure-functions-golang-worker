package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

const (
	// Defaults of the upstream AzureBlobStore: payloads of at least this many
	// serialized bytes are offloaded, payloads above the cap are rejected.
	blobThresholdBytes = 256 * 1024
	blobCapBytes       = 10 * 1024 * 1024

	reservedKeyPayload = `{"$durabletaskPayload":{"version":1,"reference":"blob:v2:x"}}`
)

type blobTokenStats struct {
	TokenCount       int `json:"tokenCount"`
	NativeTokenCount int `json:"nativeTokenCount"`
	InjectedFailures int `json:"injectedFailures"`
}

func (a *durableApp) blobTokenStats() blobTokenStats {
	a.t.Helper()
	resp, err := durableHTTPClient.Get(a.baseURL + "/api/blob-offloading/tokens")
	if err != nil {
		a.t.Fatalf("GET token stats: %v", err)
	}
	defer resp.Body.Close()
	body := readAll(a.t, resp.Body)
	var stats blobTokenStats
	if resp.StatusCode != http.StatusOK || json.Unmarshal(body, &stats) != nil {
		a.t.Fatalf("token stats: status %d body %s", resp.StatusCode, body)
	}
	return stats
}

// postRaw sends the exact request body bytes, so tests control the serialized
// size of a payload.
func (a *durableApp) postRaw(path string, body []byte) (int, []byte) {
	a.t.Helper()
	resp, err := durableHTTPClient.Post(a.baseURL+path, "application/json", bytes.NewReader(body))
	if err != nil {
		a.t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	return resp.StatusCode, readAll(a.t, resp.Body)
}

func (a *durableApp) scheduleRaw(path string, body []byte) string {
	a.t.Helper()
	status, response := a.postRaw(path, body)
	if status != http.StatusAccepted {
		a.t.Fatalf("POST %s: expected status 202, got %d: %.300s", path, status, response)
	}
	var started struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(response, &started); err != nil || started.ID == "" {
		a.t.Fatalf("POST %s returned %q: %v", path, response, err)
	}
	return started.ID
}

// waitForFailure waits for a Failed orchestration, which waitForStatus treats
// as a test failure.
func (a *durableApp) waitForFailure(instanceID string) orchestrationStatus {
	a.t.Helper()
	deadline := time.Now().Add(durableCompleteTimeout)
	for {
		status := a.status(instanceID)
		if status.RuntimeStatus == "Failed" {
			return status
		}
		if status.RuntimeStatus == "Completed" || status.RuntimeStatus == "Terminated" || time.Now().After(deadline) {
			a.t.Fatalf("orchestration %s ended as %q, want Failed", instanceID, status.RuntimeStatus)
		}
		time.Sleep(durablePollInterval)
	}
}

// jsonStringOfSize returns a JSON string literal of exactly size serialized
// UTF-8 bytes, quotes included. When multibyte is set it mixes in two-byte
// runes so the size is not the rune count.
func jsonStringOfSize(t *testing.T, size int, multibyte bool) ([]byte, string) {
	t.Helper()
	inner := size - 2
	var value string
	if multibyte {
		value = strings.Repeat("é", inner/2) + strings.Repeat("a", inner%2)
	} else {
		value = strings.Repeat("a", inner)
	}
	encoded, err := json.Marshal(value)
	if err != nil || len(encoded) != size {
		t.Fatalf("built a %d byte JSON string, want %d (err %v)", len(encoded), size, err)
	}
	return encoded, value
}

// TestDurableBlobOffloadingBoundaries drives the size boundaries, caps,
// concurrency and management paths through one real Functions host.
func TestDurableBlobOffloadingBoundaries(t *testing.T) {
	skipForDeployedApp(t)
	app := startDurableBlobApp(t)

	echo := func(t *testing.T, body []byte) (orchestrationStatus, int) {
		t.Helper()
		before := app.blobTokenStats()
		id := app.scheduleRaw("/api/blob-offloading/echo", body)
		status := app.waitForCompletion(id)
		return status, app.blobTokenStats().TokenCount - before.TokenCount
	}

	// The echo orchestration persists the same value as orchestration input,
	// activity input, activity output and orchestration output, so one
	// payload crossing the threshold changes the number of stored tokens.
	for _, tc := range []struct {
		name      string
		size      int
		multibyte bool
		offloaded bool
	}{
		{"below threshold", blobThresholdBytes - 1, false, false},
		{"at threshold", blobThresholdBytes, false, true},
		{"above threshold", blobThresholdBytes + 1, false, true},
		{"multibyte below threshold in bytes", blobThresholdBytes - 1, true, false},
		{"multibyte at threshold in bytes", blobThresholdBytes, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, want := jsonStringOfSize(t, tc.size, tc.multibyte)
			status, stored := echo(t, body)
			var got string
			if err := json.Unmarshal(status.Output, &got); err != nil || got != want {
				t.Fatalf("string did not round-trip exactly (err %v, got %d bytes)", err, len(status.Output))
			}
			if tc.offloaded && stored == 0 {
				t.Fatalf("%d byte payload was not offloaded", tc.size)
			}
			if !tc.offloaded && stored != 0 {
				t.Fatalf("%d byte payload stored %d tokens, want it inline", tc.size, stored)
			}
		})
	}

	t.Run("large object keeps its shape", func(t *testing.T) {
		want := map[string]any{"name": "report", "rows": []any{1.0, "two", nil, true},
			"body": strings.Repeat("x", 600*1024)}
		body, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		status, stored := echo(t, body)
		var got map[string]any
		if err := json.Unmarshal(status.Output, &got); err != nil {
			t.Fatalf("decode output: %v", err)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) || stored == 0 {
			t.Fatalf("object did not round-trip as an offloaded object (stored %d)", stored)
		}
	})

	t.Run("string that looks like a reference stays a string", func(t *testing.T) {
		body, _ := json.Marshal(`blob:v2:https://example.com/container/blob`)
		status, stored := echo(t, body)
		if string(status.Output) != string(body) || stored != 0 {
			t.Fatalf("output %s stored %d, want the same inline string", status.Output, stored)
		}
	})

	t.Run("payload over the cap is rejected at schedule", func(t *testing.T) {
		body, _ := jsonStringOfSize(t, blobCapBytes+1, false)
		status, response := app.postRaw("/api/blob-offloading/echo", body)
		if status != http.StatusInternalServerError || !strings.Contains(string(response), "size limit") {
			t.Fatalf("status %d body %.300s, want 500 naming the size limit", status, response)
		}
	})

	t.Run("payload at the cap round-trips", func(t *testing.T) {
		body, want := jsonStringOfSize(t, blobCapBytes, false)
		status, stored := echo(t, body)
		var got string
		if err := json.Unmarshal(status.Output, &got); err != nil || got != want || stored == 0 {
			t.Fatalf("cap sized payload did not round-trip (err %v, stored %d)", err, stored)
		}
	})

	t.Run("activity output over the cap fails the orchestration", func(t *testing.T) {
		id := app.scheduleRaw("/api/blob-offloading/generate", []byte(fmt.Sprintf(`{"size":%d}`, blobCapBytes)))
		status := app.waitForFailure(id)
		// Classic Azure Storage carries the failure text in the status output,
		// the Durable Task Scheduler in failure details, so read the details.
		resp, err := durableHTTPClient.Get(app.baseURL + "/api/blob-failure/" + id)
		if err != nil {
			t.Fatalf("GET failure details: %v", err)
		}
		defer resp.Body.Close()
		details := readAll(t, resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET failure details: status %d: %s", resp.StatusCode, details)
		}
		failure := string(status.Output) + string(details)
		if !strings.Contains(failure, "offload activity output: large payload exceeds the configured size limit") {
			t.Fatalf("failure did not name the size limit; status output %.400s, details %.400s", status.Output, details)
		}
	})

	t.Run("large activity output returns the whole value", func(t *testing.T) {
		const size = 5 * 1024 * 1024
		id := app.scheduleRaw("/api/blob-offloading/generate", []byte(fmt.Sprintf(`{"size":%d}`, size)))
		status := app.waitForCompletion(id)
		if string(status.Output) != fmt.Sprint(size) {
			t.Fatalf("output %s, want %d", status.Output, size)
		}
	})

	t.Run("concurrent large activities", func(t *testing.T) {
		const count, size = 16, 300 * 1024
		before := app.blobTokenStats()
		id := app.scheduleRaw("/api/blob-offloading/fanout", []byte(fmt.Sprintf(`{"count":%d,"size":%d}`, count, size)))
		status := app.waitForCompletion(id)
		want := count*size + count*(count-1)/2
		if string(status.Output) != fmt.Sprint(want) {
			t.Fatalf("output %s, want %d", status.Output, want)
		}
		if stored := app.blobTokenStats().TokenCount - before.TokenCount; stored < count {
			t.Fatalf("stored %d tokens for %d large activity results", stored, count)
		}
	})

	t.Run("byte slice results reach the orchestration in the same shape", func(t *testing.T) {
		type shape struct {
			AsBytesError   string `json:"asBytesError"`
			AsBytesMatches bool   `json:"asBytesMatches"`
			AsStringError  string `json:"asStringError"`
			StringIsBase64 bool   `json:"stringIsBase64"`
			AsAnyKind      string `json:"asAnyKind"`
		}
		for _, activity := range []string{"BlobGenerateBytes", "BlobGenerateNamedBytes"} {
			var inline, offloaded shape
			for _, tc := range []struct {
				size      int
				offloaded bool
				got       *shape
			}{
				{blobThresholdBytes / 4, false, &inline},
				{blobThresholdBytes, true, &offloaded},
			} {
				before := app.blobTokenStats()
				id := app.scheduleRaw("/api/blob-offloading/bytes", []byte(fmt.Sprintf(`{"size":%d,"activity":%q}`, tc.size, activity)))
				status := app.waitForCompletion(id)
				if err := json.Unmarshal(status.Output, tc.got); err != nil {
					t.Fatalf("%s decode shape %s: %v", activity, status.Output, err)
				}
				// A byte slice marshals to base64 text, so its serialized size is a third larger.
				stored := app.blobTokenStats().TokenCount - before.TokenCount
				if (stored > 0) != tc.offloaded {
					t.Fatalf("%s %d bytes stored %d tokens, offloaded want %v", activity, tc.size, stored, tc.offloaded)
				}
			}
			t.Logf("%s inline shape %+v, offloaded shape %+v", activity, inline, offloaded)
			if inline != offloaded {
				t.Fatalf("%s: orchestration sees %+v inline but %+v once offloaded", activity, inline, offloaded)
			}
		}
	})

	// A temporary storage error must not fail the instance. The worker asks
	// the host to deliver the work again, so one failed blob operation only
	// delays the result.
	t.Run("temporary blob failures are retried", func(t *testing.T) {
		failNext := func(t *testing.T, reads, writes int) int {
			t.Helper()
			status, response := app.postRaw(fmt.Sprintf("/api/blob-offloading/fail-next?reads=%d&writes=%d", reads, writes), nil)
			if status != http.StatusAccepted {
				t.Fatalf("arm failure: status %d: %s", status, response)
			}
			return app.blobTokenStats().InjectedFailures
		}
		wantInjected := func(t *testing.T, before int) {
			t.Helper()
			if got := app.blobTokenStats().InjectedFailures - before; got != 1 {
				t.Fatalf("injected %d failures, want exactly 1", got)
			}
		}
		body, want := jsonStringOfSize(t, 2*blobThresholdBytes, false)

		t.Run("orchestration read", func(t *testing.T) {
			before := failNext(t, 1, 0)
			status := app.waitForCompletion(app.scheduleRaw("/api/blob-offloading/echo", body))
			var got string
			if err := json.Unmarshal(status.Output, &got); err != nil || got != want {
				t.Fatalf("string did not round-trip after the retry (err %v)", err)
			}
			wantInjected(t, before)
		})

		t.Run("orchestration write", func(t *testing.T) {
			const size = 2 * blobThresholdBytes
			before := failNext(t, 0, 1)
			status := app.waitForCompletion(app.scheduleRaw("/api/blob-offloading/large-input", []byte(fmt.Sprintf(`{"size":%d}`, size))))
			if string(status.Output) != fmt.Sprint(size) {
				t.Fatalf("output %s, want %d", status.Output, size)
			}
			wantInjected(t, before)
		})

		t.Run("entity read", func(t *testing.T) {
			value := blobPayloadValue{Value: strings.Repeat("retry-", 60000)}
			before := failNext(t, 1, 0)
			status, response := app.post("/api/blob-offloading/entity", value)
			var got blobPayloadValue
			if status != http.StatusOK || json.Unmarshal(response, &got) != nil || got != value {
				t.Fatalf("status %d, signal was not applied after the retry: %.300s", status, response)
			}
			wantInjected(t, before)
		})
	})

	t.Run("reserved key is rejected when offloading is enabled", func(t *testing.T) {
		status, response := app.postRaw("/api/blob-offloading/echo", []byte(reservedKeyPayload))
		if status != http.StatusInternalServerError || !strings.Contains(string(response), "reserved") {
			t.Fatalf("status %d body %.300s, want 500 naming the reserved key", status, response)
		}
	})

	t.Run("client entity signal and state with a large payload", func(t *testing.T) {
		want := blobPayloadValue{Value: strings.Repeat("entity-", 60000)}
		before := app.blobTokenStats()
		status, response := app.post("/api/blob-offloading/entity", want)
		var got blobPayloadValue
		if status != http.StatusOK || json.Unmarshal(response, &got) != nil || got != want {
			t.Fatalf("status %d, entity state did not round-trip: %.300s", status, response)
		}
		if app.blobTokenStats().TokenCount == before.TokenCount {
			t.Fatal("large entity input and state were not offloaded")
		}
	})
}

// TestDurableBlobOffloadingDisabledControl runs the same functions without
// offloading, so behavior without the opt-in is compared on a real host.
func TestDurableBlobOffloadingDisabledControl(t *testing.T) {
	skipForDeployedApp(t)
	storage, payloadSetting, _ := blobPayloadTarget()
	env := blobHostEnvironment(storage, payloadSetting, "")
	// The fixture enables offloading from either setting, and the host inherits
	// the process environment, so both are cleared for the control.
	env[durableBlobConnectionStringEnv] = ""
	env[durableBlobAccountURLEnv] = ""
	env["DURABLE_TEST_BLOB_CONTROL"] = "1"
	host, _ := startDurableHost(t, env)
	app := &durableApp{t: t, baseURL: host.URL()}

	// A stored envelope would make the disabled client fail with "requires
	// configured large payloads", so a clean round trip shows nothing was offloaded.
	t.Run("large payload round-trips inline", func(t *testing.T) {
		body, want := jsonStringOfSize(t, 2*blobThresholdBytes, false)
		status := app.waitForCompletion(app.scheduleRaw("/api/blob-offloading/echo", body))
		var got string
		if err := json.Unmarshal(status.Output, &got); err != nil || got != want {
			t.Fatalf("string did not round-trip (err %v)", err)
		}
	})

	t.Run("non-reference reserved key object passes through as application data", func(t *testing.T) {
		const object = `{"$durabletaskPayload":{"owner":"app","count":2}}`
		status := app.waitForCompletion(app.scheduleRaw("/api/blob-offloading/echo", []byte(object)))
		var want, got any
		_ = json.Unmarshal([]byte(object), &want)
		if err := json.Unmarshal(status.Output, &got); err != nil || fmt.Sprint(want) != fmt.Sprint(got) {
			t.Fatalf("output %s, want the object unchanged", status.Output)
		}
	})
}

// TestDurableBlobOffloadingReadOnly runs the fixture with WithLargePayloadReads,
// the first step of a rollout. Large payloads stay inline and nothing is stored.
func TestDurableBlobOffloadingReadOnly(t *testing.T) {
	skipForDeployedApp(t)
	storage, payloadSetting, payloadValue := blobPayloadTarget()
	env := blobHostEnvironment(storage, payloadSetting, payloadValue)
	env["DURABLE_TEST_BLOB_READ_ONLY"] = "1"
	host, _ := startDurableHost(t, env)
	app := &durableApp{t: t, baseURL: host.URL()}

	body, want := jsonStringOfSize(t, 2*blobThresholdBytes, false)
	status := app.waitForCompletion(app.scheduleRaw("/api/blob-offloading/echo", body))
	var got string
	if err := json.Unmarshal(status.Output, &got); err != nil || got != want {
		t.Fatalf("string did not round-trip (err %v)", err)
	}
	if stats := app.blobTokenStats(); stats.TokenCount != 0 {
		t.Fatalf("read-only worker stored %d payloads", stats.TokenCount)
	}
}
