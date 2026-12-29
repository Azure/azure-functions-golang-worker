package integration

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// This test starts a dedicated task hub and does not delete or clean shared
// Azurite containers. Entity executions cover host dispatch, state, signals,
// calls, locks, timer replay, and operation failure propagation.
func TestDurableEntities(t *testing.T) {
	app := startDurableApp(t)

	t.Run("SignalsCallsAndLocks", func(t *testing.T) {
		subApp := *app
		subApp.t = t
		instanceID := subApp.scheduleOrchestration("/api/entities", nil)
		status := subApp.waitForCompletion(instanceID)
		var count int
		if err := json.Unmarshal(status.Output, &count); err != nil {
			t.Fatalf("decode entity count %s: %v", status.Output, err)
		}
		if count != 5 {
			t.Fatalf("entity count = %d, want 5 after immediate and scheduled signals", count)
		}
	})

	t.Run("OperationFailureReturnedByCall", func(t *testing.T) {
		subApp := *app
		subApp.t = t
		instanceID := subApp.scheduleOrchestration("/api/entity-failure", nil)
		status := subApp.waitForCompletion(instanceID)
		var message string
		if err := json.Unmarshal(status.Output, &message); err != nil {
			t.Fatalf("decode entity call failure %s: %v", status.Output, err)
		}
		if !strings.Contains(message, "intentional entity failure") {
			t.Fatalf("entity call error = %q, want the operation failure", message)
		}
	})

	t.Run("ReflectedEntityWithMixedCaseNames", func(t *testing.T) {
		subApp := *app
		subApp.t = t
		instanceID := subApp.scheduleOrchestration("/api/reflected-entity", nil)
		status := subApp.waitForCompletion(instanceID)
		var value int
		if err := json.Unmarshal(status.Output, &value); err != nil {
			t.Fatalf("decode reflected entity value %s: %v", status.Output, err)
		}
		if value != 4 {
			t.Fatalf("reflected entity value = %d, want 4", value)
		}
	})

	t.Run("CleanEntityStorageRemovesEmptyEntity", func(t *testing.T) {
		subApp := *app
		subApp.t = t
		status, body := subApp.post("/api/entity-cleanup", nil)
		if status != 200 {
			t.Fatalf("entity cleanup: expected status 200, got %d: %s", status, body)
		}
		// DTS deletes the entity record when its state is reset, so there is
		// nothing left for cleanup to remove. Azure Storage keeps an empty
		// record that only cleanup removes. A deployed fixture's backend is
		// unknown, so accept either result there.
		want := []string{"removed_by_cleanup"}
		switch {
		case os.Getenv(durableBaseURLEnv) != "":
			want = []string{"removed_by_cleanup", "removed_on_reset"}
		case os.Getenv(durableDTSConnectionStringEnv) != "":
			want = []string{"removed_on_reset"}
		}
		var result struct {
			Status string `json:"status"`
		}
		if err := json.Unmarshal([]byte(body), &result); err != nil {
			t.Fatalf("decode entity cleanup %s: %v", body, err)
		}
		if !slices.Contains(want, result.Status) {
			t.Fatalf("entity cleanup status = %q, want one of %q", result.Status, want)
		}
	})

	// The holder locks a counter, updates it, then fails without releasing.
	// The reader can only finish if the host releases that abandoned lock.
	for _, mode := range []string{"error", "panic"} {
		t.Run("AbandonedLockIsReleasedAfterOrchestration_"+mode, func(t *testing.T) {
			subApp := *app
			subApp.t = t
			body := map[string]string{
				"key":  fmt.Sprintf("abandoned-%s-%d", mode, time.Now().UnixNano()),
				"mode": mode,
			}
			holder := subApp.scheduleOrchestration("/api/entity-lock-holder", body)
			subApp.waitForStatus(holder, "holder failure", durableCompleteTimeout, func(s orchestrationStatus) bool {
				return s.RuntimeStatus == "Failed"
			})

			reader := subApp.scheduleOrchestration("/api/entity-lock-reader", body)
			status := subApp.waitForCompletion(reader)
			var count int
			if err := json.Unmarshal(status.Output, &count); err != nil {
				t.Fatalf("decode locked read %s: %v", status.Output, err)
			}
			if count != 1 {
				t.Fatalf("locked read = %d, want the abandoned holder's update of 1", count)
			}
		})
	}

	t.Run("MultiEntityLockReplaysSequentialGrants", func(t *testing.T) {
		subApp := *app
		subApp.t = t
		instanceID := subApp.scheduleOrchestration("/api/entity-multi-lock", nil)
		status := subApp.waitForCompletion(instanceID)
		var result struct {
			A      int `json:"a"`
			B      int `json:"b"`
			AfterA int `json:"afterA"`
			AfterB int `json:"afterB"`
		}
		if err := json.Unmarshal(status.Output, &result); err != nil {
			t.Fatalf("decode multi-entity lock result %s: %v", status.Output, err)
		}
		if result.A != 2 || result.B != 3 || result.AfterA != 2 || result.AfterB != 3 {
			t.Fatalf("multi-entity lock result = %+v, want a=2 b=3 and both entities lockable afterwards with the same values", result)
		}
	})

	t.Run("ManagementSignalAndQuery", func(t *testing.T) {
		subApp := *app
		subApp.t = t
		status, body := subApp.post("/api/entity-management", nil)
		if status != 200 {
			t.Fatalf("entity management: expected status 200, got %d: %s", status, body)
		}
		var result struct {
			State      int `json:"state"`
			QueryState int `json:"queryState"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			t.Fatalf("decode entity management response %s: %v", body, err)
		}
		if result.State != 7 || result.QueryState != 7 {
			t.Fatalf("entity management state=%d queryState=%d, want both 7", result.State, result.QueryState)
		}
	})
}
