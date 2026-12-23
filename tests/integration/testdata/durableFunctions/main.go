// Command durableFunctions is the integration fixture for Durable Functions.
//
// It mirrors samples/durableFunctions without an embedded collector. The
// opt-in ordering probe uses an in-memory OpenTelemetry exporter.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/azure/azure-functions-golang-worker/middleware/durabletask"
	"github.com/azure/azure-functions-golang-worker/sdk"
	"github.com/azure/azure-functions-golang-worker/worker"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/task"
)

const (
	// autoApproveLimit is the amount (inclusive) below which expenses are
	// approved automatically. Above it a human must approve.
	autoApproveLimit = 100.0

	// approvalTimeout is how long ProcessExpense waits for a human decision
	// before auto-rejecting.
	approvalTimeout = 72 * time.Hour
)

// HelloCities calls SayHello for each city in sequence.
func HelloCities(ctx *task.OrchestrationContext) (any, error) {
	cities := []string{"Tokyo", "Seattle", "London"}
	greetings := make([]string, 0, len(cities))
	for _, city := range cities {
		var greeting string
		if err := ctx.CallActivity("SayHello", task.WithActivityInput(city)).Await(&greeting); err != nil {
			return nil, err
		}
		greetings = append(greetings, greeting)
	}
	return greetings, nil
}

// SayHello proves activity inputs arrive decoded rather than JSON quoted.
func SayHello(_ context.Context, city string) (string, error) {
	return fmt.Sprintf("Hello, %s!", city), nil
}

// Counter is a stateful entity used by the integration tests and sample.
func Counter(ctx *task.EntityContext) (any, error) {
	count := 0
	if ctx.HasState() {
		if err := ctx.GetState(&count); err != nil {
			return nil, err
		}
	}

	switch ctx.Operation {
	case "add":
		var increment int
		if err := ctx.GetInput(&increment); err != nil {
			return nil, err
		}
		count += increment
		if err := ctx.SetState(count); err != nil {
			return nil, err
		}
		return count, nil
	case "get":
		return count, nil
	case "reset":
		ctx.DeleteState()
		return nil, nil
	case "fail":
		return nil, errors.New("intentional entity failure")
	default:
		return nil, fmt.Errorf("unknown counter operation %q", ctx.Operation)
	}
}

// TallyState is the durable state of the reflected Tally entity.
type TallyState struct {
	Value int `json:"value"`
}

// Tally is a reflected entity object. Its exported methods are operations.
type Tally struct {
	task.EntityObjectBase[TallyState]
}

func (t *Tally) Add(n int) int {
	t.State().Value += n
	return t.State().Value
}

func (t *Tally) Get() int { return t.State().Value }

// ReflectedEntity calls the mixed-case Tally entity with a differently cased
// entity name and operation name. Entity names resolve case-insensitively, and
// reflected entity objects match operation names case-insensitively.
func ReflectedEntity(ctx *task.OrchestrationContext) (any, error) {
	id := api.NewEntityID("tALLY", string(ctx.ID))
	if err := ctx.CallEntity(id, "ADD", task.WithEntityInput(4)).Await(nil); err != nil {
		return nil, err
	}
	var value int
	if err := ctx.CallEntity(id, "get").Await(&value); err != nil {
		return nil, err
	}
	return value, nil
}

// EntitySignals sends both immediate and scheduled signals, then takes a
// critical section and calls the entity to verify durable state and replay.
func EntitySignals(ctx *task.OrchestrationContext) (any, error) {
	id := api.NewEntityID("counter", string(ctx.ID))
	if err := ctx.SignalEntity(id, "add", task.WithSignalEntityInput(2)); err != nil {
		return nil, err
	}
	due := ctx.CurrentTimeUtc.Add(2 * time.Second)
	if err := ctx.SignalEntity(id, "add",
		task.WithSignalEntityInput(3),
		task.WithSignalEntityScheduledTime(due)); err != nil {
		return nil, err
	}
	// Delivery of the scheduled signal is not instantaneous, so poll with
	// durable calls and timers until both signals have been applied.
	for attempt := 0; attempt < 30; attempt++ {
		release, err := ctx.LockEntities(id)
		if err != nil {
			return nil, err
		}
		var count int
		err = ctx.CallEntity(id, "get").Await(&count)
		release()
		if err != nil {
			return nil, err
		}
		if count == 5 {
			return count, nil
		}
		if err := ctx.CreateTimer(time.Second).Await(nil); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("counter did not reach 5")
}

func EntityFailure(ctx *task.OrchestrationContext) (any, error) {
	id := api.NewEntityID("counter", string(ctx.ID))
	err := ctx.CallEntity(id, "fail").Await(nil)
	if err == nil {
		return "entity call unexpectedly succeeded", nil
	}
	return err.Error(), nil
}

// LockInput selects the counter entity and how LockHolder gives up its lock.
type LockInput struct {
	Key  string `json:"key"`
	Mode string `json:"mode"`
}

// LockHolder takes a critical section on a counter, uses it, then fails
// without releasing it, either by returning an error or by panicking.
func LockHolder(ctx *task.OrchestrationContext) (any, error) {
	var in LockInput
	if err := ctx.GetInput(&in); err != nil {
		return nil, err
	}
	id := api.NewEntityID("counter", in.Key)
	if _, err := ctx.LockEntities(id); err != nil {
		return nil, err
	}
	if err := ctx.CallEntity(id, "add", task.WithEntityInput(1)).Await(nil); err != nil {
		return nil, err
	}
	if in.Mode == "panic" {
		panic("abandoning the entity lock")
	}
	return nil, errors.New("abandoning the entity lock")
}

// LockReader locks a counter and reads it. It can only finish once any
// earlier holder of the lock has released it.
func LockReader(ctx *task.OrchestrationContext) (any, error) {
	var in LockInput
	if err := ctx.GetInput(&in); err != nil {
		return nil, err
	}
	id := api.NewEntityID("counter", in.Key)
	release, err := ctx.LockEntities(id)
	if err != nil {
		return nil, err
	}
	defer release()
	var count int
	if err := ctx.CallEntity(id, "get").Await(&count); err != nil {
		return nil, err
	}
	return count, nil
}

// MultiLockResult reports counter values read inside the two-entity critical
// section and again after locking each entity on its own.
type MultiLockResult struct {
	A      int `json:"a"`
	B      int `json:"b"`
	AfterA int `json:"afterA"`
	AfterB int `json:"afterB"`
}

// MultiEntityLock locks two counters in one call, with the entities given out
// of order, updates both inside the critical section, then proves each can be
// locked again on its own.
func MultiEntityLock(ctx *task.OrchestrationContext) (any, error) {
	a := api.NewEntityID("counter", string(ctx.ID)+"-a")
	b := api.NewEntityID("counter", string(ctx.ID)+"-b")
	var result MultiLockResult

	release, err := ctx.LockEntities(b, a)
	if err != nil {
		return nil, err
	}
	steps := []struct {
		call func() task.Task
		out  any
	}{
		{func() task.Task { return ctx.CallEntity(a, "add", task.WithEntityInput(2)) }, nil},
		{func() task.Task { return ctx.CallEntity(b, "add", task.WithEntityInput(3)) }, nil},
		{func() task.Task { return ctx.CallEntity(a, "get") }, &result.A},
		{func() task.Task { return ctx.CallEntity(b, "get") }, &result.B},
	}
	for _, step := range steps {
		if err := step.call().Await(step.out); err != nil {
			release()
			return nil, err
		}
	}
	release()

	for _, locked := range []struct {
		id  api.EntityID
		out *int
	}{{a, &result.AfterA}, {b, &result.AfterB}} {
		releaseOne, err := ctx.LockEntities(locked.id)
		if err != nil {
			return nil, err
		}
		err = ctx.CallEntity(locked.id, "get").Await(locked.out)
		releaseOne()
		if err != nil {
			return nil, err
		}
	}
	return result, nil
}

// Expense is the ProcessExpense input.
type Expense struct {
	ID         string  `json:"id"`
	Submitter  string  `json:"submitter"`
	Category   string  `json:"category"`
	Amount     float64 `json:"amount"`
	ReceiptURL string  `json:"receiptUrl"`
}

// Decision is the approval event payload and the auto-approval value.
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

// ExpenseResult is the ProcessExpense output.
type ExpenseResult struct {
	ExpenseID string `json:"expenseId"`
	Status    string `json:"status"`
	Note      string `json:"note"`
}

// ProcessExpense fans out three validations, reports progress through custom
// status, and waits for a human decision on larger amounts.
func ProcessExpense(ctx *task.OrchestrationContext) (any, error) {
	var exp Expense
	if err := ctx.GetInput(&exp); err != nil {
		return nil, err
	}

	ctx.SetCustomStatus("validating")

	receiptTask := ctx.CallActivity("ValidateReceipt", task.WithActivityInput(exp))
	policyTask := ctx.CallActivity("CheckPolicy", task.WithActivityInput(exp))
	budgetTask := ctx.CallActivity("CheckBudget", task.WithActivityInput(exp))

	var receiptOK, policyOK, budgetOK bool
	if err := receiptTask.Await(&receiptOK); err != nil {
		return nil, err
	}
	if err := policyTask.Await(&policyOK); err != nil {
		return nil, err
	}
	if err := budgetTask.Await(&budgetOK); err != nil {
		return nil, err
	}
	if !receiptOK || !policyOK || !budgetOK {
		ctx.SetCustomStatus("rejected: failed automated validation")
		return finalizeExpense(ctx, exp, "rejected", "failed automated validation")
	}

	decision := Decision{Approved: true, By: "auto"}
	if exp.Amount > autoApproveLimit {
		ctx.SetCustomStatus("awaiting manager approval")

		var human Decision
		if err := ctx.WaitForSingleEvent("ApprovalDecision", approvalTimeout).Await(&human); err != nil {
			ctx.SetCustomStatus("rejected: approval timed out")
			return finalizeExpense(ctx, exp, "rejected", "approval timed out")
		}
		decision = human
	}

	status := "approved"
	if !decision.Approved {
		status = "rejected"
	}
	ctx.SetCustomStatus(status + " by " + decision.By)
	return finalizeExpense(ctx, exp, status, "decided by "+decision.By)
}

func finalizeExpense(ctx *task.OrchestrationContext, exp Expense, status, note string) (any, error) {
	result := ExpenseResult{ExpenseID: exp.ID, Status: status, Note: note}
	if err := ctx.CallActivity("RecordDecision", task.WithActivityInput(result)).Await(nil); err != nil {
		return nil, err
	}
	return result, nil
}

func ValidateReceipt(_ context.Context, exp Expense) (bool, error) { return exp.ReceiptURL != "", nil }

func CheckPolicy(_ context.Context, exp Expense) (bool, error) { return exp.Category != "", nil }

func CheckBudget(_ context.Context, exp Expense) (bool, error) { return exp.Amount <= 10000, nil }

func RecordDecision(ctx context.Context, r ExpenseResult) (string, error) {
	slog.InfoContext(ctx, "expense decision recorded",
		"expense_id", r.ExpenseID, "status", r.Status, "note", r.Note)
	return "recorded", nil
}

// StartHelloCities returns only the instance ID, the minimal starter shape.
func StartHelloCities(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	id, err := client.ScheduleNewOrchestration(r.Context(), "HelloCities")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"id": string(id)})
}

func StartEntitySignals(w http.ResponseWriter, r *http.Request) {
	startOrchestration(w, r, "EntitySignals")
}

func StartEntityFailure(w http.ResponseWriter, r *http.Request) {
	startOrchestration(w, r, "EntityFailure")
}

func StartReflectedEntity(w http.ResponseWriter, r *http.Request) {
	startOrchestration(w, r, "ReflectedEntity")
}

func StartMultiEntityLock(w http.ResponseWriter, r *http.Request) {
	startOrchestration(w, r, "MultiEntityLock")
}

func StartLockHolder(w http.ResponseWriter, r *http.Request) {
	startLockOrchestration(w, r, "LockHolder")
}

func StartLockReader(w http.ResponseWriter, r *http.Request) {
	startLockOrchestration(w, r, "LockReader")
}

// startLockOrchestration starts a lock orchestration for the counter named in
// the request body, so separate instances can contend for the same entity.
func startLockOrchestration(w http.ResponseWriter, r *http.Request, name string) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	var in LockInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Key == "" {
		http.Error(w, "a JSON body with a counter key is required", http.StatusBadRequest)
		return
	}
	id, err := client.ScheduleNewOrchestration(r.Context(), name, api.WithInput(in))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"id": string(id)})
}

// EntityCleanup empties an entity, then verifies CleanEntityStorage removes it.
// GetEntity hides stateless records, so existence is checked with QueryEntities
// including transient entities. Cleanup is hub-wide, so success is judged by
// this entity, not a global count.
func EntityCleanup(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	id := api.NewEntityID("counter", fmt.Sprintf("cleanup-%d", time.Now().UnixNano()))
	fail := func(status int, step string, err error) {
		http.Error(w, step+": "+err.Error(), status)
	}
	// record returns the entity's record, empty or not, or nil when it is gone.
	record := func() (*api.EntityMetadata, error) {
		query := api.EntityQuery{InstanceIDStartsWith: id.String(), IncludeTransient: true}
		for {
			results, err := client.QueryEntities(ctx, query)
			if err != nil {
				return nil, err
			}
			for _, entity := range results.Entities {
				if entity.InstanceID == id {
					return entity, nil
				}
			}
			if results.ContinuationToken == "" {
				return nil, nil
			}
			query.ContinuationToken = results.ContinuationToken
		}
	}
	// waitFor polls the record until done reports true, optionally cleaning
	// storage on each attempt.
	waitFor := func(step string, done func(*api.EntityMetadata) bool, clean bool) bool {
		for {
			if clean {
				if _, err := client.CleanEntityStorage(ctx); err != nil {
					fail(http.StatusInternalServerError, "clean entity storage", err)
					return false
				}
			}
			metadata, err := record()
			if err != nil {
				fail(http.StatusInternalServerError, "query entities", err)
				return false
			}
			if done(metadata) {
				return true
			}
			select {
			case <-ctx.Done():
				fail(http.StatusGatewayTimeout, step, ctx.Err())
				return false
			case <-time.After(250 * time.Millisecond):
			}
		}
	}

	if err := client.SignalEntity(ctx, id, "add", api.WithSignalInput(1)); err != nil {
		fail(http.StatusInternalServerError, "signal add", err)
		return
	}
	if !waitFor("waiting for entity state", func(m *api.EntityMetadata) bool { return m != nil && m.HasState }, false) {
		return
	}
	if err := client.SignalEntity(ctx, id, "reset"); err != nil {
		fail(http.StatusInternalServerError, "signal reset", err)
		return
	}
	// After the reset the record is either empty or already gone, depending on
	// the storage provider. An empty record must be removed by cleanup, which
	// keeps a no-op cleanup from looking like success.
	var afterReset *api.EntityMetadata
	if !waitFor("waiting for reset", func(m *api.EntityMetadata) bool {
		afterReset = m
		return m == nil || !m.HasState
	}, false) {
		return
	}
	status := "removed_by_cleanup"
	if afterReset == nil {
		status = "removed_on_reset"
		if _, err := client.CleanEntityStorage(ctx); err != nil {
			fail(http.StatusInternalServerError, "clean entity storage", err)
			return
		}
		leftover, err := record()
		if err != nil {
			fail(http.StatusInternalServerError, "query entities", err)
			return
		}
		if leftover != nil {
			fail(http.StatusInternalServerError, "entity record reappeared after cleanup", errors.New(leftover.InstanceID.String()))
			return
		}
	} else if !waitFor("waiting for entity cleanup", func(m *api.EntityMetadata) bool { return m == nil }, true) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"entity": id.String(), "status": status})
}
func EntityManagement(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	id := api.NewEntityID("counter", fmt.Sprintf("management-%d", time.Now().UnixNano()))
	if err := client.SignalEntity(ctx, id, "add", api.WithSignalInput(7)); err != nil {
		http.Error(w, "signal entity: "+err.Error(), http.StatusInternalServerError)
		return
	}

	var state int
	for {
		metadata, err := client.GetEntity(ctx, id)
		if err != nil {
			http.Error(w, "get entity: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if metadata != nil && metadata.HasState {
			if err := metadata.ReadState(&state); err != nil {
				http.Error(w, "read entity state: "+err.Error(), http.StatusInternalServerError)
				return
			}
			if state == 7 {
				break
			}
		}
		select {
		case <-ctx.Done():
			http.Error(w, "timed out waiting for entity signal", http.StatusGatewayTimeout)
			return
		case <-time.After(25 * time.Millisecond):
		}
	}

	results, err := client.QueryEntities(ctx, api.EntityQuery{
		InstanceIDStartsWith: id.String(),
		PageSize:             10,
	})
	if err != nil {
		http.Error(w, "query entities: "+err.Error(), http.StatusInternalServerError)
		return
	}
	for _, metadata := range results.Entities {
		if metadata.InstanceID == id {
			var queriedState int
			if err := metadata.ReadState(&queriedState); err != nil {
				http.Error(w, "read queried entity state: "+err.Error(), http.StatusInternalServerError)
				return
			}
			if queriedState == 7 {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]int{"state": state, "queryState": queriedState})
				return
			}
		}
	}
	http.Error(w, "entity query did not return the signaled entity state", http.StatusInternalServerError)
}

func startOrchestration(w http.ResponseWriter, r *http.Request, name string) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	id, err := client.ScheduleNewOrchestration(r.Context(), name)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"id": string(id)})
}

// SubmitExpense returns the canonical check-status reply.
func SubmitExpense(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	var exp Expense
	if err := json.NewDecoder(r.Body).Decode(&exp); err != nil {
		http.Error(w, "invalid expense: "+err.Error(), http.StatusBadRequest)
		return
	}
	id, err := client.ScheduleNewOrchestration(r.Context(), "ProcessExpense", api.WithInput(exp))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_ = client.WriteCheckStatusResponse(w, r, string(id))
}

// GetExpenseStatus resolves any instance ID, not only expense orchestrations.
func GetExpenseStatus(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	meta, err := client.FetchOrchestrationMetadata(withPollRead(r.Context()),
		api.InstanceID(instanceIDFromPath(r, "expenses")))
	if errors.Is(err, api.ErrInstanceNotFound) {
		http.Error(w, "no such instance", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_ = durabletask.WriteStatusResponse(w, meta)
}

// ApproveExpense raises the ApprovalDecision event the orchestration awaits.
func ApproveExpense(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	var decision Decision
	if err := json.NewDecoder(r.Body).Decode(&decision); err != nil {
		http.Error(w, "invalid decision: "+err.Error(), http.StatusBadRequest)
		return
	}
	if decision.By == "" {
		decision.By = "manager"
	}
	if err := client.RaiseEvent(r.Context(), api.InstanceID(instanceIDFromPath(r, "expenses")),
		"ApprovalDecision", api.WithEventPayload(decision)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// instanceIDFromPath returns the path segment following resource.
func instanceIDFromPath(r *http.Request, resource string) string {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	for i, p := range parts {
		if p == resource && i+1 < len(parts) {
			return parts[i+1]
		}
	}
	return ""
}

func main() {
	app := sdk.FunctionApp()

	durable := durabletask.Middleware()
	payloadStore, err := newBlobPayloadStore()
	if err != nil {
		panic(err)
	}
	if payloadStore != nil {
		payloadOption := durabletask.WithLargePayloads
		if os.Getenv(blobPayloadReadOnlyEnv) != "" {
			payloadOption = durabletask.WithLargePayloadReads
		}
		durable = durabletask.Middleware(payloadOption(payloadStore.options))
		registerBlobOffloading(app, durable, payloadStore)
	} else if os.Getenv(blobPayloadControlEnv) != "" {
		// Same functions with offloading disabled, to compare against the opt-in path.
		registerBlobOffloading(app, durable, nil)
	}

	durable.Orchestrator("HelloCities", HelloCities)
	durable.Orchestrator("ProcessExpense", ProcessExpense)
	durable.Orchestrator("EntitySignals", EntitySignals)
	durable.Orchestrator("EntityFailure", EntityFailure)
	durable.Orchestrator("ReflectedEntity", ReflectedEntity)
	durable.Orchestrator("LockHolder", LockHolder)
	durable.Orchestrator("LockReader", LockReader)
	durable.Orchestrator("MultiEntityLock", MultiEntityLock)
	durable.Activity("SayHello", SayHello)
	durable.Activity("ValidateReceipt", ValidateReceipt)
	durable.Activity("CheckPolicy", CheckPolicy)
	durable.Activity("CheckBudget", CheckBudget)
	durable.Activity("RecordDecision", RecordDecision)
	durable.Entity("counter", Counter)
	durable.EntityFactory("Tally", task.NewEntityObjectFactory[TallyState, *Tally](
		func(task.EntityFactoryContext) (*Tally, error) { return &Tally{}, nil }))

	configureLifecycleProbe(app, durable)
	if !configureOrderingProbe(app, durable) {
		app.Use(durable)
	}

	app.HTTP("StartHelloCities", StartHelloCities,
		sdk.WithMethods("post"), sdk.WithRoute("hello"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartEntitySignals", StartEntitySignals,
		sdk.WithMethods("post"), sdk.WithRoute("entities"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartEntityFailure", StartEntityFailure,
		sdk.WithMethods("post"), sdk.WithRoute("entity-failure"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartReflectedEntity", StartReflectedEntity,
		sdk.WithMethods("post"), sdk.WithRoute("reflected-entity"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartMultiEntityLock", StartMultiEntityLock,
		sdk.WithMethods("post"), sdk.WithRoute("entity-multi-lock"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartLockHolder", StartLockHolder,
		sdk.WithMethods("post"), sdk.WithRoute("entity-lock-holder"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartLockReader", StartLockReader,
		sdk.WithMethods("post"), sdk.WithRoute("entity-lock-reader"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("EntityCleanup", EntityCleanup,
		sdk.WithMethods("post"), sdk.WithRoute("entity-cleanup"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("EntityManagement", EntityManagement,
		sdk.WithMethods("post"), sdk.WithRoute("entity-management"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("SubmitExpense", SubmitExpense,
		sdk.WithMethods("post"), sdk.WithRoute("expenses"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("GetExpenseStatus", GetExpenseStatus,
		sdk.WithMethods("get"), sdk.WithRoute("expenses/{id}"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("ApproveExpense", ApproveExpense,
		sdk.WithMethods("post"), sdk.WithRoute("expenses/{id}/approve"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())

	worker.Start(app)
}
