// Package durabletask provides Durable Functions support for the
// azure-functions-golang-worker SDK as a self-contained middleware, in the
// same spirit as middleware/otelfunc: the user enables the whole feature
// with a single App.Use call and all durable-specific logic — including the
// heavy durabletask-go dependency — lives in this package.
//
//	import (
//	    "github.com/azure/azure-functions-golang-worker/sdk"
//	    "github.com/azure/azure-functions-golang-worker/middleware/durabletask"
//	    "github.com/azure/azure-functions-golang-worker/worker"
//	    "github.com/microsoft/durabletask-go/task"
//	)
//
//	func main() {
//	    app := sdk.FunctionApp()
//
//	    durable := durabletask.Middleware()
//	    durable.Orchestrator("HelloCities", HelloCities)
//	    durable.Activity("SayHello", SayHello)
//	    durable.Entity("counter", Counter)
//	    app.Use(durable)
//
//	    app.HTTP("start", StartHelloCities,
//	        sdk.WithMethods("post"), durabletask.ClientInput())
//	    worker.Start(app)
//	}
//
// Register orchestrators, activities, and entities before app.Use, which is
// when the app collects them. Registering afterwards panics rather than
// leaving a function that is never indexed. They can also be supplied as
// construction options, which suits an app small enough to fit in one expression:
//
//	app.Use(durabletask.Middleware(
//	    durabletask.WithOrchestrator("HelloCities", HelloCities),
//	    durabletask.WithActivity("SayHello", SayHello),
//	    durabletask.WithEntity("counter", Counter),
//	))
//
// # Execution model
//
// Durable Functions for an out-of-process worker follow a replay model. The
// Functions host's WebJobs DurableTask extension owns all durable state
// (history, queues, dispatch); the worker is a stateless replay engine. This
// mirrors the .NET isolated worker's GrpcOrchestrationRunner.LoadAndRun: the
// host invokes an orchestrator like any other function, passing the history as
// a base64-encoded protobuf OrchestratorRequest; the worker replays the
// orchestrator against it and returns the resulting actions as a base64
// OrchestratorResponse; the host applies them and schedules the next turn.
//
// Activities are ordinary functions: input in, result out. The host wraps and
// unwraps the activity protocol, so an activity registered here runs through
// the normal worker pipeline without any replay machinery.
//
// # How it maps onto the worker
//
// The package implements [sdk.Middleware] plus optional worker contracts:
//
//   - [sdk.Middleware] (Wrap): supplies management clients to non-orchestration
//     invocations and delegates all invocations to the remaining middleware.
//   - [sdk.FunctionProvider]: contributes callable replay adapters and activity
//     functions. An adapter accepts the host's encoded history as a string and
//     returns the encoded actions through the normal function return path.
//     When an invocation carrier is present, the adapter reads its current
//     InputString at execution time rather than using the pre-bound argument.
//     Middleware wraps replay just as it wraps an ordinary function.
//     Entity registrations use the entityTrigger binding and adapt the host's
//     base64 entity-batch protocol to durabletask-go's executor.
//   - [sdk.RegistrationSealer]: learns when App.Use has taken those
//     registrations, so a later one fails loudly instead of landing in a
//     registry the app will never read again.
//   - [sdk.ShutdownProvider]: closes the management [Client]'s gRPC
//     connection at worker shutdown when the middleware created it.
//
// # Management client
//
// Ordinary middleware retains registration order and may intentionally stop
// execution by not calling next. Durable itself no longer skips downstream
// middleware for orchestrations. Middleware that needs a Durable client before
// calling next should be registered after Durable; orchestrations do not receive
// a management client from Durable.
//
// Starter functions schedule and manage instances through a [Client] obtained
// from the invocation context via [ClientFromContext]. A starter declares it
// needs the client by adding [ClientInput] to its registration, which appends
// a durableClient input binding so the Functions host delivers the durable
// gRPC endpoint with each invocation; the middleware connects to that endpoint
// (once per endpoint, reused across invocations) and attaches the client to
// the context:
//
//	app.HTTP("start", StartHelloCities,
//	    sdk.WithMethods("post"), durabletask.ClientInput())
//
// [Client] embeds durabletask-go's client, so every management operation it
// offers is available directly. This package adds only what that client cannot
// know about: connection ownership, and the Durable Functions HTTP contract
// ([Client.WriteCheckStatusResponse], [WriteStatusResponse], [RuntimeStatus]).
//
// When no binding endpoint is delivered, the middleware falls back to a client
// dialed from the [EnvGrpcEndpoint] environment variable (if set) or one
// supplied via [WithClient] — both mainly useful for tests and standalone
// scenarios.
//
// # Engine dependency
//
// Replay is delegated to durabletask-go's in-process task executor
// (task.NewTaskExecutor(...).ExecuteOrchestrator). Because the upstream
// OrchestratorRequest / OrchestratorResponse protobuf types currently live
// in an internal package, this package parses the request envelope with
// protowire (see runner.go), hands raw history events to the executor through
// generic type inference, and marshals the engine's response value
// directly. If/when durabletask-go exposes a public bytes-in/bytes-out
// runner (e.g. OrchestrationRunner.LoadAndRun), runner.go can be reduced to
// a one-line delegation with no change to this package's public API.
//
// # Large payloads
//
// [WithLargePayloads] opts execution and management clients into the upstream
// api.LargePayloadOptions configuration. payload.AzureBlobStore supplies blob
// tokens, validation, compression and integrity checks. No storage configuration
// is inferred from AzureWebJobsStorage. The Functions transport adapter hydrates
// application payloads before execution and externalizes results afterwards,
// because upstream's internal transport codec is available only to its polling
// worker, not its task executor. Independently created clients can use
// [WithClientLargePayloads] with the same options.
// Functions transports tokens in a reserved, versioned JSON envelope rather
// than raw token strings. This avoids host JSON-binding and Azure Storage URI
// interpretation, but requires envelope-aware consumers rather than raw DTS
// token consumers. See the README for the reserved key and interoperability
// boundaries.
//
// [WithLargePayloadReads] and [WithClientLargePayloadReads] resolve existing
// references without writing new ones, so a rollout can deploy readers before
// enabling writes. [WithLargePayloadLimits] bounds the storage time and the
// bytes hydrated by one invocation and by the whole worker. Temporary storage
// failures make the host deliver the orchestration turn or entity batch again,
// while lasting ones fail it. See the README.
//
// # Further reading
//
// The package README covers the operational side: the extension bundle
// requirement, Azure Storage versus Durable Task Scheduler, running locally
// with Core Tools and Azurite, and entity compatibility limitations.
package durabletask
