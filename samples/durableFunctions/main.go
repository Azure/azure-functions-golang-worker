// Command durableFunctions is a sample Azure Functions app showing Durable
// Functions in the Go worker via the durabletask middleware.
//
// It demonstrates, in a single app:
//
//   - Multiple orchestrations registered side by side (HelloCities and
//     ProcessExpense).
//   - The three building blocks: orchestrators (deterministic coordinators),
//     activities (the actual work), and HTTP starters/management endpoints.
//   - Fan-out / fan-in, custom-status progress reporting, and a
//     human-in-the-loop (HITL) approval gated by a durable timeout.
//   - How orchestration endpoints are exposed: start, status/progress, and
//     raising an external event (the HITL response).
//   - Durable entities with state, immediate/scheduled signals, calls, and
//     an orchestration lock.
//
// The whole feature is wired with a single app.Use(durabletask.Middleware(...)).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/azure/azure-functions-golang-worker/middleware/durabletask"
	"github.com/azure/azure-functions-golang-worker/middleware/otelfunc"
	"github.com/azure/azure-functions-golang-worker/otelcollector"
	"github.com/azure/azure-functions-golang-worker/sdk"
	"github.com/azure/azure-functions-golang-worker/worker"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/task"
)

const (
	// autoApproveLimit is the amount (inclusive) below which expenses are
	// approved automatically; above it a human must approve.
	autoApproveLimit = 100.0

	// approvalTimeout is how long ProcessExpense waits for a human decision
	// before auto-rejecting. A durable timer backs this, so it survives
	// worker restarts.
	approvalTimeout = 72 * time.Hour
)

// =============================================================================
// Orchestration 1: HelloCities — a simple sequential workflow.
// =============================================================================

// HelloCities calls the SayHello activity for each city in sequence and
// returns the collected greetings.
//
// Orchestrator code is replayed by the framework, so it must be
// deterministic: do all I/O and non-determinism inside activities.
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

// SayHello is an activity. Activities are ordinary functions — input in,
// result out — and run through the normal worker pipeline, so non-
// deterministic code is fine here.
func SayHello(_ context.Context, city string) (string, error) {
	return fmt.Sprintf("Hello, %s!", city), nil
}

// Counter is a stateful entity whose state is an integer.
func Counter(ctx *durabletask.EntityContext) (any, error) {
	count := 0
	if ctx.HasState() {
		if err := ctx.GetState(&count); err != nil {
			return nil, err
		}
	}

	switch ctx.OperationName {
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
	default:
		return nil, fmt.Errorf("unknown counter operation %q", ctx.OperationName)
	}
}

// EntitySignals demonstrates entity state, immediate and scheduled signals,
// an orchestration lock, and an awaited entity call.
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

// EntityFailure demonstrates that a failed entity call fails its orchestration.
func EntityFailure(ctx *task.OrchestrationContext) (any, error) {
	return nil, ctx.CallEntity(api.NewEntityID("counter", string(ctx.ID)), "unknown").Await(nil)
}

// =============================================================================
// Orchestration 2: ProcessExpense — fan-out/fan-in + HITL approval.
// =============================================================================

// Expense is the orchestration input.
type Expense struct {
	ID         string  `json:"id"`
	Submitter  string  `json:"submitter"`
	Category   string  `json:"category"`
	Amount     float64 `json:"amount"`
	ReceiptURL string  `json:"receiptUrl"`
}

// Decision is both the HITL event payload (raised by ApproveExpense) and the
// auto-approval value.
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

// ExpenseResult is the orchestration output.
type ExpenseResult struct {
	ExpenseID string `json:"expenseId"`
	Status    string `json:"status"` // "approved" | "rejected"
	Note      string `json:"note"`
}

// ProcessExpense validates an expense with three checks running in parallel
// (fan-out/fan-in), reports progress via custom status, and — for larger
// amounts — waits for a human approval event before finishing.
func ProcessExpense(ctx *task.OrchestrationContext) (any, error) {
	var exp Expense
	if err := ctx.GetInput(&exp); err != nil {
		return nil, err
	}

	// Progress is reported via custom status, which surfaces as customStatus in
	// the status endpoint's payload.
	ctx.SetCustomStatus("validating")

	// Fan-out: schedule all three checks before awaiting any, so they run
	// concurrently. Fan-in: await each result.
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

	// Small amounts auto-approve; larger amounts require a human.
	decision := Decision{Approved: true, By: "auto"}
	if exp.Amount > autoApproveLimit {
		ctx.SetCustomStatus("awaiting manager approval")

		// HITL: block until an "ApprovalDecision" external event arrives or
		// the durable timeout fires. On timeout, Await returns an error and
		// we treat the request as expired.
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

// finalizeExpense records the outcome via an activity and returns the result.
// It is an ordinary helper that uses ctx, so it stays inside the deterministic
// replay.
func finalizeExpense(ctx *task.OrchestrationContext, exp Expense, status, note string) (any, error) {
	result := ExpenseResult{ExpenseID: exp.ID, Status: status, Note: note}
	if err := ctx.CallActivity("RecordDecision", task.WithActivityInput(result)).Await(nil); err != nil {
		return nil, err
	}
	return result, nil
}

// --- ProcessExpense activities (ordinary functions) ---

func ValidateReceipt(_ context.Context, exp Expense) (bool, error) {
	return exp.ReceiptURL != "", nil
}

func CheckPolicy(_ context.Context, exp Expense) (bool, error) {
	return exp.Category != "", nil
}

func CheckBudget(_ context.Context, exp Expense) (bool, error) {
	return exp.Amount <= 10000, nil
}

func RecordDecision(ctx context.Context, r ExpenseResult) (string, error) {
	slog.InfoContext(ctx, "expense decision recorded",
		"expense_id", r.ExpenseID, "status", r.Status, "note", r.Note)
	return "recorded", nil
}

// =============================================================================
// HTTP endpoints — start, status/progress, and the HITL response.
// =============================================================================

// StartHelloCities (POST /api/hello) starts the simple orchestration and
// returns just the new instance ID.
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

// StartEntitySignals starts the entity state/signals/calls example.
func StartEntitySignals(w http.ResponseWriter, r *http.Request) {
	startOrchestration(w, r, "EntitySignals")
}

// StartEntityFailure starts the entity operation failure example.
func StartEntityFailure(w http.ResponseWriter, r *http.Request) {
	startOrchestration(w, r, "EntityFailure")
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

// SubmitExpense (POST /api/expenses) starts the expense orchestration and
// returns the standard "check status" payload: a 202 with the host's
// management URLs (status query, raise event, terminate, …) so the caller can
// poll progress and later approve.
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
	// The canonical Durable Functions starter reply, same as the .NET, Java,
	// Python, and JavaScript workers return.
	_ = client.WriteCheckStatusResponse(w, r, string(id))
}

// GetExpenseStatus (GET /api/expenses/{id}) returns the orchestration's
// runtime status. The orchestrator's custom status (set via SetCustomStatus)
// surfaces here as the progress channel.
func GetExpenseStatus(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	id := instanceIDFromPath(r, "expenses")
	meta, err := client.FetchOrchestrationMetadata(r.Context(), api.InstanceID(id))
	if errors.Is(err, api.ErrInstanceNotFound) {
		http.Error(w, "no such instance", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// The same payload the host's own management API returns, so callers can
	// use this endpoint or the statusQueryGetUri from the check-status reply
	// interchangeably. This one is anonymous; the host's requires a key.
	_ = durabletask.WriteStatusResponse(w, meta)
}

// ApproveExpense (POST /api/expenses/{id}/approve) is the HITL response: it
// raises the "ApprovalDecision" external event the orchestration is waiting
// on. The JSON body is the Decision payload.
func ApproveExpense(w http.ResponseWriter, r *http.Request) {
	client, ok := durabletask.ClientFromContext(r.Context())
	if !ok {
		http.Error(w, "durable client unavailable", http.StatusInternalServerError)
		return
	}
	id := instanceIDFromPath(r, "expenses")

	var decision Decision
	if err := json.NewDecoder(r.Body).Decode(&decision); err != nil {
		http.Error(w, "invalid decision: "+err.Error(), http.StatusBadRequest)
		return
	}
	if decision.By == "" {
		decision.By = "manager"
	}
	if err := client.RaiseEvent(r.Context(), api.InstanceID(id), "ApprovalDecision",
		api.WithEventPayload(decision)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// instanceIDFromPath extracts the path segment after resource, e.g. for the
// route "expenses/{id}" and path "/api/expenses/abc-123" it returns
// "abc-123". The worker advertises RequiresRouteParameters, but reading the
// value from the request path keeps the sample self-contained.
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

	// otelfunc bridges worker/user telemetry to the global OTel SDK, which
	// exports OTLP to OTEL_EXPORTER_OTLP_ENDPOINT (the embedded collector at
	// http://localhost:4318). Added first so it wraps every invocation —
	// orchestrators, activities, and the HTTP starters — with a span.
	app.Use(otelfunc.Middleware())

	// Enable Durable Functions. A single middleware registers every
	// replay adapter and activity so the host dispatches them through the
	// ordinary middleware chain. Register as many
	// orchestrations as you like here.
	//
	// The registrations have to happen before app.Use, which is when the app
	// collects them. Registering afterwards panics rather than leaving a
	// function that never runs.
	durable := durabletask.Middleware()

	// Orchestrators.
	durable.Orchestrator("HelloCities", HelloCities)
	durable.Orchestrator("ProcessExpense", ProcessExpense)
	durable.Orchestrator("EntitySignals", EntitySignals)
	durable.Orchestrator("EntityFailure", EntityFailure)

	// Activities.
	durable.Activity("SayHello", SayHello)
	durable.Activity("ValidateReceipt", ValidateReceipt)
	durable.Activity("CheckPolicy", CheckPolicy)
	durable.Activity("CheckBudget", CheckBudget)
	durable.Activity("RecordDecision", RecordDecision)

	// Entities.
	durable.Entity("counter", Counter)

	app.Use(durable)

	// Management endpoints are ordinary HTTP functions that use the durable
	// client from the request context. durabletask.ClientInput() adds the
	// durableClient binding so the host delivers the durable gRPC endpoint to
	// each starter; the middleware connects to it and the handler retrieves
	// the client via durabletask.ClientFromContext.
	app.HTTP("StartHelloCities", StartHelloCities,
		sdk.WithMethods("post"), sdk.WithRoute("hello"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartEntitySignals", StartEntitySignals,
		sdk.WithMethods("post"), sdk.WithRoute("entities"), sdk.WithAuth("anonymous"),
		durabletask.ClientInput())
	app.HTTP("StartEntityFailure", StartEntityFailure,
		sdk.WithMethods("post"), sdk.WithRoute("entity-failure"), sdk.WithAuth("anonymous"),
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

	// otelcollector runs an embedded OTel Collector for the lifetime of the
	// worker (listening on localhost:4317/4318). It forwards traces/logs to
	// Azure Monitor via the DCE/DCR OTLP endpoints configured through the
	// OTEL_DCE_* environment variables.
	worker.Start(app, otelcollector.WithCollector())
}
