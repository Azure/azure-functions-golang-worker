package durabletask

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"unicode/utf8"

	"github.com/azure/azure-functions-golang-worker/sdk"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/task"
)

// Durable is the Durable Functions middleware. It implements
// [sdk.Middleware] and [sdk.FunctionProvider]: Wrap supplies management clients
// to non-orchestration invocations, while ProvidedFunctions contributes replay
// adapters, activities, and entities to the App. Replay runs as the registered
// function, inside the ordinary middleware chain.
//
// Construct it with [Middleware] and register work via options or the
// chainable [Durable.Orchestrator], [Durable.Activity], or [Durable.Entity]
// methods, then enable it with App.Use.
type Durable struct {
	registry *task.TaskRegistry
	runner   *orchestrationRunner
	provided []sdk.FunctionRegistration

	// closed records that the app has already collected ProvidedFunctions,
	// which happens inside [sdk.App.Use]. Registrations made after that point
	// would never reach the app, so they panic instead of disappearing.
	closed bool

	// client is attached to the context of non-orchestration invocations so
	// HTTP starter functions can reach it via [ClientFromContext].
	client *Client
	// ownsClient is true when the middleware created the client (via
	// EnvGrpcEndpoint) and is therefore responsible for closing it on
	// Shutdown. Clients supplied via WithClient are the caller's to close.
	ownsClient bool

	// mu guards bindingClients.
	mu sync.Mutex
	// bindingClients caches the [Client] created for each durable gRPC
	// endpoint the host delivers via the durable client binding, keyed by gRPC
	// target. Reused across invocations and closed on Shutdown.
	bindingClients     map[string]*Client
	largePayloads      *api.LargePayloadOptions
	payloadsConfigured bool
	// payloadReadOnly resolves references without offloading new payloads.
	payloadReadOnly bool
	payloadLimits   LargePayloadLimits
	// payloads holds the worker-wide payload state, built by [Middleware].
	payloads *payloadPolicy
}

// Option configures a [Durable] at construction time.
type Option func(*Durable)

// WithOrchestrator registers an orchestrator function under name. Equivalent
// to calling [Durable.Orchestrator] after construction.
func WithOrchestrator(name string, o task.Orchestrator) Option {
	return func(d *Durable) { d.Orchestrator(name, o) }
}

// WithActivity registers an activity function under name. Equivalent to
// calling [Durable.Activity] after construction.
func WithActivity(name string, fn any) Option {
	return func(d *Durable) { d.Activity(name, fn) }
}

// WithEntity registers an entity function under name. Equivalent to calling
// [Durable.Entity] after construction.
func WithEntity(name string, e task.Entity) Option {
	return func(d *Durable) { d.Entity(name, e) }
}

// WithEntityFactory registers an entity factory under name. Equivalent to
// calling [Durable.EntityFactory] after construction.
func WithEntityFactory(name string, factory task.EntityFactory) Option {
	return func(d *Durable) { d.EntityFactory(name, factory) }
}

// WithClient sets the [Client] the middleware attaches to the context of
// non-orchestration invocations (so HTTP starters can reach it via
// [ClientFromContext]). When unset, the middleware dials [EnvGrpcEndpoint]
// if it is set; otherwise no client is attached and [ClientFromContext]
// returns false (fine when only orchestrator/activity execution is needed).
func WithClient(c *Client) Option {
	return func(d *Durable) { d.client = c }
}

// Middleware constructs the Durable Functions middleware.
//
//	app.Use(durabletask.Middleware(
//	    durabletask.WithOrchestrator("HelloCities", HelloCities),
//	    durabletask.WithActivity("SayHello", SayHello),
//	))
func Middleware(opts ...Option) *Durable {
	r := task.NewTaskRegistry()
	d := &Durable{
		registry: r,
		runner:   &orchestrationRunner{registry: r},
	}
	for _, opt := range opts {
		opt(d)
	}
	if !d.payloadsConfigured && d.client != nil {
		d.largePayloads = d.client.largePayloads
		d.payloadReadOnly = d.client.payloadReadOnly
	}
	if d.client != nil && d.payloadsConfigured && d.client.connection == nil && d.largePayloads != nil {
		panic("durabletask: WithLargePayloads requires a Client created by NewClient or Dial")
	}
	if d.client != nil && d.payloadsConfigured && d.client.connection != nil {
		// A separate view preserves caller ownership and configuration without
		// mutating a client potentially shared with another middleware.
		view := *d.client
		view.configurePayloads(d.largePayloads, d.payloadReadOnly)
		d.client = &view
	}
	policy, err := newPayloadPolicy(d.largePayloads, d.payloadReadOnly, d.payloadLimits)
	if err != nil {
		panic(fmt.Sprintf("durabletask: configure large payload limits: %v", err))
	}
	d.payloads = policy
	d.runner.largePayloads = d.largePayloads
	d.runner.payloads = d.payloads
	if d.client == nil {
		d.client = defaultClientFromEnv(clientPayloadOption(d.largePayloads, d.payloadReadOnly))
		d.ownsClient = d.client != nil
	}
	return d
}

// Orchestrator registers an orchestrator function under name and returns the
// receiver for chaining. The orchestrator uses the durabletask-go
// programming model (task.OrchestrationContext: CallActivity, CreateTimer,
// WaitForSingleEvent, …).
//
// Panics if name is already registered, or if called after the middleware has
// been passed to [sdk.App.Use] (see [Durable.Activity] for why).
func (d *Durable) Orchestrator(name string, o task.Orchestrator) *Durable {
	d.mustBeOpen("Orchestrator", name)
	if err := d.registry.AddOrchestratorN(name, o); err != nil {
		panic(fmt.Sprintf("durabletask: register orchestrator %q: %v", name, err))
	}
	d.provided = append(d.provided, sdk.FunctionRegistration{
		Name: name,
		// A closure retains a source location for function metadata; a bound
		// method value reports an autogenerated trampoline instead.
		Func: func(ctx context.Context, encoded string) (string, error) {
			// The worker binds encoded before middleware runs. Read the carrier
			// at execution time to preserve replacements, including empty input,
			// just as the original Durable.Wrap replay path did. Direct calls
			// without a carrier use the supplied argument.
			if mc, ok := sdk.MiddlewareContextFrom(ctx); ok {
				encoded = mc.InputString()
			}
			return d.runner.loadAndRun(ctx, encoded)
		},
		Trigger: orchestrationTriggerBinding{},
	})
	return d
}

// Activity registers an activity function under name and returns the
// receiver for chaining.
//
// An activity is an ordinary function with one of these shapes:
//
//	func(context.Context, In) (Out, error)
//	func(context.Context, In) error
//	func(context.Context) (Out, error)
//	func(context.Context) error
//
// It runs through the normal worker pipeline: In is deserialized from the
// invocation input and Out is encoded into the response. Activities are not
// replayed, so ordinary (non-deterministic) code is fine inside them.
//
// Panics if fn is not a valid activity signature.
//
// Panics too if called after the middleware has been passed to [sdk.App.Use].
// Use collects the middleware's functions at the moment it is called, so a
// later registration would never be indexed by the host and the function would
// simply never run. Register everything first, then call Use:
//
//	d := durabletask.Middleware()
//	d.Orchestrator("HelloCities", HelloCities)
//	d.Activity("SayHello", SayHello)
//	app.Use(d)
func (d *Durable) Activity(name string, fn any) *Durable {
	d.mustBeOpen("Activity", name)
	validateActivity(name, fn)
	d.provided = append(d.provided, sdk.FunctionRegistration{
		Name:    name,
		Func:    d.activityInputDecoder(fn),
		Trigger: activityTriggerBinding{},
	})
	return d
}

// Entity registers an entity function under name and returns the receiver for
// chaining. The function uses the durabletask-go programming model
// (task.EntityContext: state, signals, orchestration starts) and is called once
// for each operation in a host-delivered batch, in order. State changes and
// emitted actions are committed by the durabletask-go executor and returned to
// the Functions host. Entity names are case-insensitive.
//
// The Functions entity-trigger protocol does not say whether an operation was
// sent as a call or a signal, so task.EntityContext.IsSignal is always false.
// Handler results are returned to the host, which uses them only for calls.
//
// Panics if name is invalid or already registered, e is nil, or registration
// has been sealed by app.Use.
func (d *Durable) Entity(name string, e task.Entity) *Durable {
	d.mustBeOpen("Entity", name)
	rejectWildcardEntity(name)
	if err := d.registry.AddEntityN(name, e); err != nil {
		panic(fmt.Sprintf("durabletask: register entity %q: %v", name, err))
	}
	return d.provideEntity(name)
}

// EntityFactory registers a factory that creates an entity implementation and
// optional cleanup for each batch, such as one built with
// [task.NewEntityObjectFactory]. Factories may run concurrently for distinct
// entity instances. The IsSignal limitation described on [Durable.Entity]
// applies.
//
// Panics if name is invalid or already registered, factory is nil, or
// registration has been sealed by app.Use.
func (d *Durable) EntityFactory(name string, factory task.EntityFactory) *Durable {
	d.mustBeOpen("EntityFactory", name)
	rejectWildcardEntity(name)
	if err := d.registry.AddEntityFactoryN(name, factory); err != nil {
		panic(fmt.Sprintf("durabletask: register entity factory %q: %v", name, err))
	}
	return d.provideEntity(name)
}

// rejectWildcardEntity refuses upstream's "*" catch-all name. The Functions
// host indexes entities by function name and never routes to a wildcard.
func rejectWildcardEntity(name string) {
	if name == "*" {
		panic(`durabletask: entity name "*" is not supported; register each entity by name`)
	}
}

// provideEntity exposes a registered entity as an entityTrigger function.
func (d *Durable) provideEntity(name string) *Durable {
	d.provided = append(d.provided, sdk.FunctionRegistration{
		Name: name,
		Func: func(ctx context.Context, encoded string) (string, error) {
			if mc, ok := sdk.MiddlewareContextFrom(ctx); ok {
				encoded = mc.InputString()
			}
			ctx, finish := d.payloads.begin(ctx)
			defer finish()
			return runEntityBatch(ctx, d.registry, encoded, d.largePayloads)
		},
		Trigger: entityTriggerBinding{},
	})
	return d
}

// activityInputDecoder adapts a user activity function so the worker delivers
// its input already decoded from JSON.
//
// durabletask serializes an activity's input as JSON (task.WithActivityInput
// marshals the value) and the host forwards that JSON to the worker. Without
// decoding, a func(ctx, string) activity would receive "Tokyo" with the
// surrounding quotes rather than Tokyo. The returned function has a fixed
// func(context.Context, []byte) (any, error) shape that the worker maps the
// activity trigger's input binding onto; it JSON-decodes the raw input into the
// user function's input type and forwards the call. With offloading disabled,
// the user's return value flows back unchanged for host serialization.
// With offloading enabled, large serialized results become store tokens.
func (d *Durable) activityInputDecoder(fn any) func(context.Context, []byte) (any, error) {
	fnVal := reflect.ValueOf(fn)
	fnType := fnVal.Type()
	hasInput := fnType.NumIn() == 2
	hasOutput := fnType.NumOut() == 2
	var inType reflect.Type
	if hasInput {
		inType = fnType.In(1)
	}
	return func(ctx context.Context, raw []byte) (any, error) {
		// Read the options at call time so WithLargePayloads works regardless
		// of its position relative to WithActivity.
		payloads := d.largePayloads
		ctx, finish := d.payloads.begin(ctx)
		defer finish()
		if mc, ok := sdk.MiddlewareContextFrom(ctx); ok {
			raw = []byte(mc.InputString())
		}
		input, err := transformPayload(ctx, payloads, string(raw), false)
		if err != nil {
			return nil, fmt.Errorf("durabletask: hydrate activity input: %w", err)
		}
		raw = []byte(input)
		callArgs := []reflect.Value{reflect.ValueOf(ctx)}
		if hasInput {
			inPtr := reflect.New(inType)
			if len(raw) > 0 {
				if err := json.Unmarshal(raw, inPtr.Interface()); err != nil {
					return nil, fmt.Errorf("durabletask: decode activity input: %w", err)
				}
			}
			callArgs = append(callArgs, inPtr.Elem())
		}
		results := fnVal.Call(callArgs)
		err = nil
		if last := results[len(results)-1]; !last.IsNil() {
			err = last.Interface().(error)
		}
		if !hasOutput {
			return nil, err
		}
		output := results[0].Interface()
		if err != nil || payloads == nil {
			return output, err
		}
		// The worker sends text and byte slices as raw values without calling
		// element marshalers, so the stored value is measured from the same
		// form instead of from json.Marshal(output).
		kind, sent := workerOutput(output)
		if kind == outputNone {
			// The worker sends no value for nil, so there is nothing to store.
			return output, nil
		}
		serialized, err := json.Marshal(sent)
		if err != nil {
			return nil, fmt.Errorf("durabletask: serialize activity output: %w", err)
		}
		// The worker rejects JSON and text that are not UTF-8, and a stored
		// reference would otherwise hide it.
		if !utf8.Valid(serialized) || (kind == outputText && !utf8.ValidString(sent.(string))) {
			return nil, errors.New("durabletask: serialize activity output: value is not valid UTF-8")
		}
		externalized, err := offloadPayload(ctx, payloads, string(serialized))
		if err != nil {
			return nil, fmt.Errorf("durabletask: offload activity output: %w", err)
		}
		if externalized != string(serialized) {
			wire, err := wrapPayloadReference(externalized, payloads.TokenStore)
			if err != nil {
				return nil, err
			}
			return json.RawMessage(wire), nil
		}
		// The worker encodes an unchanged value exactly as it does when
		// offloading is disabled, so only an actual reference changes the wire
		// form. A JSON-encoded result is sent as the measured bytes, because
		// the worker would otherwise marshal it a second time.
		if kind == outputJSON {
			return json.RawMessage(serialized), nil
		}
		return output, nil
	}
}

type outputKind int

const (
	outputNone outputKind = iota
	outputText
	outputBytes
	outputJSON
)

// workerOutput reports how the worker sends v and the value it sends. It
// mirrors the worker's return encoding, which sends strings and byte slices
// without custom marshalers as raw text or bytes, and no value for nil. The
// value is the string for outputText, the underlying bytes for outputBytes and
// v itself otherwise.
func workerOutput(v any) (outputKind, any) {
	rv := reflect.ValueOf(v)
	seen := make(map[uintptr]bool)
	for rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return outputNone, v
		}
		if rv.Kind() == reflect.Pointer {
			// Leave a cyclic value to encoding/json, which reports the cycle.
			if seen[rv.Pointer()] {
				break
			}
			seen[rv.Pointer()] = true
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return outputNone, v
	}
	t := rv.Type()
	switch {
	case marshals(t) || (rv.CanAddr() && marshals(reflect.PointerTo(t))):
		return outputJSON, v
	case t.Kind() == reflect.String && t != reflect.TypeFor[json.Number]():
		return outputText, rv.String()
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8:
		// The worker sends nil and empty slices as the same empty bytes.
		if b := rv.Bytes(); b != nil {
			return outputBytes, b
		}
		return outputBytes, []byte{}
	}
	return outputJSON, v
}

func marshals(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[json.Marshaler]()) || t.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}

// Wrap implements [sdk.Middleware]. All invocations continue through the
// middleware chain. Replay is performed by the registered orchestrator adapter,
// so middleware registered after Durable can observe it too. Only
// non-orchestration invocations receive a management client from this middleware.
func (d *Durable) Wrap(next sdk.Handler) sdk.Handler {
	return func(ctx context.Context, mc *sdk.MiddlewareContext) error {
		if mc != nil && mc.TriggerType == string(OrchestrationTriggerType) {
			return next(ctx, mc)
		}
		// Non-orchestration invocations (activities, HTTP starters, timers)
		// run normally. Attach a durable client so starters can reach it via
		// ClientFromContext. Prefer the endpoint the host delivered via the
		// durable client binding; fall back to the env/explicit client.
		if c := d.clientFromBinding(mc); c != nil {
			ctx = contextWithClient(ctx, c)
		} else if d.client != nil {
			ctx = contextWithClient(ctx, d.client)
		}
		return next(ctx, mc)
	}
}

// clientFromBinding returns a durable [Client] for the gRPC endpoint the host
// delivered via the durable client binding (see [ClientInput]), or nil when no
// such binding was present or its payload is unusable. Clients are created
// once per endpoint and reused.
func (d *Durable) clientFromBinding(mc *sdk.MiddlewareContext) *Client {
	if mc == nil {
		return nil
	}
	raw, ok := mc.BindingInput(durableClientParamName)
	if !ok || len(raw) == 0 {
		return nil
	}
	var data struct {
		RpcBaseURL string `json:"rpcBaseUrl"`
		// httpBaseUrl already points at the durable webhook root
		// (…/runtime/webhooks/durabletask) and requiredQueryStringParameters
		// carries the auth code and task hub. Both are needed to build the
		// management URLs returned by [Client.WriteCheckStatusResponse].
		HTTPBaseURL string `json:"httpBaseUrl"`
		QueryParams string `json:"requiredQueryStringParameters"`
	}
	if err := json.Unmarshal(raw, &data); err != nil || data.RpcBaseURL == "" {
		return nil
	}
	return d.cachedClient(data.RpcBaseURL, data.HTTPBaseURL, data.QueryParams)
}

// cachedClient dials the gRPC endpoint behind rpcBaseURL once and reuses the
// resulting [Client] for subsequent invocations carrying the same endpoint.
// Returns nil if the connection cannot be established.
func (d *Durable) cachedClient(rpcBaseURL, httpBaseURL, queryParams string) *Client {
	target := grpcTarget(rpcBaseURL)
	d.mu.Lock()
	defer d.mu.Unlock()
	if c, ok := d.bindingClients[target]; ok {
		return c
	}
	c, err := Dial(target, clientPayloadOption(d.largePayloads, d.payloadReadOnly))
	if err != nil {
		return nil
	}
	c.httpBaseURL = httpBaseURL
	c.queryParams = queryParams
	if d.bindingClients == nil {
		d.bindingClients = make(map[string]*Client, 1)
	}
	d.bindingClients[target] = c
	return c
}

// ProvidedFunctions implements [sdk.FunctionProvider]. It returns the
// orchestrator, activity, and entity functions registered on this middleware so
// App.Use registers them with the App.
//
// It is side-effect-free, as the interface requires, so it is safe to call for
// inspection. Registration is closed by [Durable.SealRegistration], which
// App.Use calls once it has taken these registrations.
func (d *Durable) ProvidedFunctions() []sdk.FunctionRegistration {
	return d.provided
}

// SealRegistration implements [sdk.RegistrationSealer]. App.Use calls it after
// collecting this middleware's functions; afterwards, registering another
// orchestrator, activity, or entity panics rather than landing in a registry the app
// will never read again.
func (d *Durable) SealRegistration() {
	d.closed = true
}

// mustBeOpen panics when a function is registered after the app has already
// collected this middleware's functions.
//
// [sdk.App.Use] reads ProvidedFunctions once, at the moment it is called, so a
// registration made afterwards lands in the durable registry but is never
// indexed by the host. The orchestration or activity would then simply never
// run. Failing here turns that silent no-op into an immediate, obvious error.
func (d *Durable) mustBeOpen(method, name string) {
	if !d.closed {
		return
	}
	panic(fmt.Sprintf("durabletask: %s(%q) was called after app.Use; register orchestrations, "+
		"activities, and entities before passing the middleware to app.Use, or supply them as options "+
		"(durabletask.Middleware(durabletask.With%s(...)))", method, name, method))
}

// Shutdown implements [sdk.ShutdownProvider]. It closes the durable client's
// connection if the middleware created it (via [EnvGrpcEndpoint]) and closes
// every client created for a host-delivered durable client binding endpoint. A
// client supplied through [WithClient] is the caller's to close.
func (d *Durable) Shutdown(ctx context.Context) error {
	var firstErr error
	if d.client != nil && d.ownsClient {
		if err := d.client.Close(); err != nil {
			firstErr = err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.bindingClients {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	d.bindingClients = nil
	return firstErr
}

var (
	ctxType = reflect.TypeOf((*context.Context)(nil)).Elem()
	errType = reflect.TypeOf((*error)(nil)).Elem()
)

// validateActivity panics if fn is not a valid activity signature:
// func(context.Context[, In]) ([Out, ]error).
func validateActivity(name string, fn any) {
	ft := reflect.TypeOf(fn)
	if ft == nil || ft.Kind() != reflect.Func {
		panic(fmt.Sprintf("durabletask: activity %q must be a function", name))
	}
	if ft.NumIn() < 1 || ft.NumIn() > 2 {
		panic(fmt.Sprintf("durabletask: activity %q must accept (context.Context) or (context.Context, In), got %d args", name, ft.NumIn()))
	}
	if !ft.In(0).Implements(ctxType) {
		panic(fmt.Sprintf("durabletask: activity %q first argument must be context.Context, got %v", name, ft.In(0)))
	}
	if ft.NumOut() < 1 || ft.NumOut() > 2 {
		panic(fmt.Sprintf("durabletask: activity %q must return (error) or (Out, error), got %d results", name, ft.NumOut()))
	}
	if !ft.Out(ft.NumOut() - 1).Implements(errType) {
		panic(fmt.Sprintf("durabletask: activity %q last return value must be error, got %v", name, ft.Out(ft.NumOut()-1)))
	}
}
