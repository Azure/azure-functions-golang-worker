package integration

import (
	"encoding/json"
	"strings"
	"testing"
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
