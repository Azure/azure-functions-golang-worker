package sdk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"runtime"
	"strings"
	"sync"

	"github.com/azure/azure-functions-golang-worker/sdk/bindings"
)

// Option is a functional option applied to a RegisteredFunction during registration.
type Option func(*RegisteredFunction)

// App represents the function application and its registered functions.
type App struct {
	registeredFunctions *sync.Map
	// registerMu makes the duplicate-name check and the store atomic.
	registerMu sync.Mutex
	// middlewares are appended in registration order. Composed by the worker
	// dispatcher into the per-invocation chain. See [App.Use] for ordering
	// semantics.
	middlewares []Middleware
	// capabilities is the merged capability map collected from every
	// [Middleware] that implements [CapabilityProvider] at registration
	// time. The worker dispatcher copies this into
	// WorkerInitResponse.Capabilities. See [App.Capabilities].
	capabilities map[string]string
	// shutdowns are cleanup callbacks contributed by middlewares that
	// implement [ShutdownProvider]. The worker invokes them sequentially
	// in registration order after the gRPC stream closes; see
	// [App.RunShutdowns].
	shutdowns []func(context.Context) error
}

// FunctionApp creates a new App instance.
func FunctionApp() *App {
	return &App{
		registeredFunctions: &sync.Map{},
	}
}

// GetRegisteredFunctions returns the registered functions map.
// This is used internally by the worker.
func (app *App) GetRegisteredFunctions() *sync.Map {
	return app.registeredFunctions
}

// --- Trigger Registration ---

// HTTP creates a new HTTP triggered function.
func (app *App) HTTP(name string, f HTTPHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.HTTPTrigger{
		Name:      "req",
		Route:     name,
		AuthLevel: "anonymous",
		Methods:   []string{http.MethodGet, http.MethodPost},
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// Timer creates a new timer-triggered function.
func (app *App) Timer(name string, f TimerHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.TimerTrigger{
		Name: "timer",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// CosmosDB creates a new CosmosDB triggered function.
func (app *App) CosmosDB(name string, f CosmosDBHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.CosmosDBTrigger{
		Name: "docs",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// SQL creates a new SQL triggered function. The handler is invoked with a
// batch of row changes captured from the configured table via SQL Change
// Tracking. Use [WithTable] and [WithConnection] to configure the table
// and connection-string app-setting name.
func (app *App) SQL(name string, f SQLChangeHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.SQLTrigger{
		Name: "changes",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// EventGrid creates a new EventGrid triggered function.
func (app *App) EventGrid(name string, f EventGridHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.EventGridTrigger{
		Name: "event",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// Queue creates a new Azure Storage Queue triggered function.
func (app *App) Queue(name string, f QueueHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.QueueStorageTrigger{
		Name: "message",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// EventHub creates a new EventHub triggered function that receives one event
// per invocation.
func (app *App) EventHub(name string, f EventHubHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.EventHubTrigger{
		Name:          "message",
		ConsumerGroup: "$Default",
		Cardinality:   "one",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// EventHubBatch creates a new EventHub triggered function that receives a
// batch of events per invocation.
func (app *App) EventHubBatch(name string, f EventHubBatchHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.EventHubTrigger{
		Name:          "message",
		ConsumerGroup: "$Default",
		Cardinality:   "many",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// ServiceBusQueue creates a new Service Bus queue triggered function that
// receives one message per invocation.
func (app *App) ServiceBusQueue(name string, f ServiceBusHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.ServiceBusQueueTrigger{
		Name:        "message",
		Cardinality: "one",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// ServiceBusQueueBatch creates a new Service Bus queue triggered function that
// receives a batch of messages per invocation.
func (app *App) ServiceBusQueueBatch(name string, f ServiceBusBatchHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.ServiceBusQueueTrigger{
		Name:        "message",
		Cardinality: "many",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// ServiceBusTopic creates a new Service Bus topic triggered function that
// receives one message per invocation.
func (app *App) ServiceBusTopic(name string, f ServiceBusHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.ServiceBusTopicTrigger{
		Name:        "message",
		Cardinality: "one",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// ServiceBusTopicBatch creates a new Service Bus topic triggered function that
// receives a batch of messages per invocation.
func (app *App) ServiceBusTopicBatch(name string, f ServiceBusBatchHandler, opts ...Option) *RegisteredFunction {
	trigger := &bindings.ServiceBusTopicTrigger{
		Name:        "message",
		Cardinality: "many",
	}
	return app.registerFunction(name, f, trigger, opts...)
}

// =============================================================================
// Extension Triggers — SDK Client Injection
//
// These triggers provide an authenticated Azure SDK client instead of raw data.
// The host sends only metadata (e.g., container name, blob path); the actual
// content never flows through gRPC.
//
// Extension triggers have:
//   - SDK client injection — handler receives e.g. *blob.Client ready to use
//   - Isolated dependencies — heavy Azure SDK deps live in triggers/<name>/
//   - ClientFactory registration — activated via blank import + init()
//   - Handler type is 'any' (validated via reflection at registration time)
//
// This tier is used when the trigger payload is potentially unbounded (GBs)
// or when a useful handler requires a live SDK client for streaming, random
// access, or write-back operations.
//
// Triggers in this tier: Blob (and future Queue, Table, etc.)
//
// See sdk/factories.go for the ClientFactory mechanism and decision criteria.
// =============================================================================

// --- Blob Trigger ---

// Blob creates a new blob-triggered function.
// The handler argument type depends on the registered blob trigger extension.
// Import the triggers/blob package to enable *blob.Client support:
//
//	import _ "github.com/azure/azure-functions-golang-worker/triggers/blob"
func (app *App) Blob(name string, f any, opts ...Option) *RegisteredFunction {
	// Validate handler signature: must be a function
	ft := reflect.TypeOf(f)
	if ft == nil || ft.Kind() != reflect.Func {
		panic("Blob handler must be a function")
	}
	// Must accept exactly 2 args: (context.Context, T)
	if ft.NumIn() != 2 {
		panic(fmt.Sprintf("Blob handler must accept exactly 2 arguments (context.Context, clientType), got %d", ft.NumIn()))
	}
	// First arg must implement context.Context
	ctxType := reflect.TypeOf((*context.Context)(nil)).Elem()
	if !ft.In(0).Implements(ctxType) {
		panic(fmt.Sprintf("Blob handler first argument must be context.Context, got %v", ft.In(0)))
	}
	// Must return exactly 1 value: error
	if ft.NumOut() != 1 {
		panic(fmt.Sprintf("Blob handler must return exactly 1 value (error), got %d", ft.NumOut()))
	}
	errType := reflect.TypeOf((*error)(nil)).Elem()
	if !ft.Out(0).Implements(errType) {
		panic(fmt.Sprintf("Blob handler return type must be error, got %v", ft.Out(0)))
	}

	trigger := &bindings.BlobTrigger{
		Name: "blob",
	}

	rf := app.registerFunction(name, f, trigger, opts...)

	// Look up the globally registered factory for blob triggers
	if factory, ok := GetClientFactory(string(bindings.BlobTriggerType)); ok {
		rf.ClientFactory = factory
	} else {
		slog.LogAttrs(context.Background(), slog.LevelWarn,
			"no ClientFactory registered for blob trigger; did you forget to import triggers/blob?",
			slog.String("trigger_type", string(bindings.BlobTriggerType)),
			slog.String("function_name", name),
		)
	}

	return rf
}

// --- Registration ---

// RegisteredFunction holds metadata about a registered function.
type RegisteredFunction struct {
	// Func is the user-supplied handler. Stored as any because the worker
	// invokes it via reflection — the concrete signature is validated at
	// registration time by the trigger-specific App method.
	Func any
	// FuncName is the human-readable name passed to the registration method
	// (e.g. "productsChanged") or, if empty, derived from the handler's
	// runtime function name. Surfaces in host logs as "Functions.<name>".
	FuncName string
	// FuncId is the sha256-based identifier the worker uses to look up the
	// function when dispatching an InvocationRequest. Derived from FuncName
	// and TriggerType by [HashFunctionID] — see that function for the
	// derivation contract.
	FuncId string
	// RawBindings is the ordered list of bindings sent to the host as the
	// function's metadata. Index 0 is always the trigger binding; index 1+
	// is reserved for input/output bindings (today only the implicit HTTP
	// $return is appended automatically).
	RawBindings []bindings.Binding
	// Retry is the optional host-managed retry policy. Nil means no retry
	// configuration is reported to the host. Set via [WithRetry].
	Retry *RetryOptions
	// ScriptFile is the source file where the handler was declared,
	// captured at registration time via runtime.FuncForPC for diagnostics.
	ScriptFile string
	// TriggerType is the binding type string the host uses to route
	// invocations (e.g. "httpTrigger", "sqlTrigger"). Set from the trigger
	// binding's GetBindingType().
	TriggerType string
	// ClientFactory creates trigger-specific client arguments for Extension
	// Triggers (e.g. *blob.Client). Nil for Core Triggers, which receive
	// their payload inline via the gRPC message.
	ClientFactory ClientFactory
}

// RegisterFunction registers a function with an explicit name and a trigger binding.
// This is exported for use by external trigger modules (e.g., triggers/blob).
func (app *App) RegisterFunction(name string, f any, b bindings.Bind, opts ...Option) *RegisteredFunction {
	return app.registerFunction(name, f, b, opts...)
}

func (app *App) registerFunction(name string, f any, b bindings.Bind, opts ...Option) *RegisteredFunction {
	triggerBinding := b.ToBinding()
	if triggerBinding.GenericBinding != nil {
		validateGenericHandler(f, triggerBinding.GenericBinding.Cardinality)
	}
	rawBindings := []bindings.Binding{triggerBinding}

	// If this is an HTTP Trigger, we implicitly add the HTTP Output binding
	if b.GetBindingType() == bindings.HTTPTriggerType {
		rawBindings = append(rawBindings, bindings.Binding{
			Name:      "$return",
			Type:      "http",
			Direction: "out",
		})
	}

	ptr := reflect.ValueOf(f).Pointer()
	fun := runtime.FuncForPC(ptr)
	file, _ := fun.FileLine(ptr)

	// Use the explicit name if provided, otherwise derive from function
	funcName := name
	if funcName == "" {
		funcName = GetFunctionName(f)
	}

	rf := &RegisteredFunction{
		Func:        f,
		FuncName:    funcName,
		ScriptFile:  file,
		RawBindings: rawBindings,
		TriggerType: string(b.GetBindingType()),
	}

	// Apply all options before storing
	for _, opt := range opts {
		opt(rf)
	}
	if triggerBinding.GenericBinding != nil {
		if len(rf.RawBindings) == 0 || rf.RawBindings[0].GenericBinding == nil {
			panic("GenericTrigger: options must preserve the generic trigger binding")
		}
		validateGenericRegistration(rf)
	}

	funcId, err := HashFunctionID(*rf)
	if err != nil {
		panic(err)
	}

	rf.FuncId = funcId

	// The host indexes functions by name ignoring case across all trigger
	// types, so reject a name that differs only by case or trigger type.
	app.registerMu.Lock()
	defer app.registerMu.Unlock()
	var conflict *RegisteredFunction
	app.registeredFunctions.Range(func(_, value any) bool {
		existing := value.(*RegisteredFunction)
		if strings.EqualFold(existing.FuncName, rf.FuncName) {
			conflict = existing
			return false
		}
		return true
	})
	if conflict != nil {
		// The host forwards worker stderr to its exit error only when the line
		// contains error, fail, severe or unhandled exception (azure-functions-host
		// WorkerProcess.cs ParseErrorMessageAndLog), so "error" must stay.
		panic(fmt.Sprintf("duplicate function registration error: %q (trigger type %q) conflicts with existing function %q (trigger type %q): function names must be unique ignoring case",
			rf.FuncName, rf.TriggerType, conflict.FuncName, conflict.TriggerType))
	}
	app.registeredFunctions.Store(funcId, rf)
	return rf
}

// GetFunctionName returns the simple name of the function, stripping the package path.
func GetFunctionName(f any) string {
	fullName := runtime.FuncForPC(reflect.ValueOf(f).Pointer()).Name()
	parts := strings.Split(fullName, ".")
	return parts[len(parts)-1]
}

// HashFunctionID generates a unique ID for the function based on its name
// and trigger type to avoid collisions between functions with the same name.
func HashFunctionID(rf RegisteredFunction) (string, error) {
	var sb strings.Builder
	sb.WriteString(rf.FuncName)
	sb.WriteString(":")
	sb.WriteString(rf.TriggerType)

	hash := sha256.New()
	if _, err := hash.Write([]byte(sb.String())); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
