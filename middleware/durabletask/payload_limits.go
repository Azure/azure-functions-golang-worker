package durabletask

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/microsoft/durabletask-go/api"
	"golang.org/x/sync/semaphore"
)

const (
	defaultPayloadTurnTimeout = 2 * time.Minute
	defaultPayloadTurnBytes   = 64 << 20
	defaultPayloadWorkerBytes = 256 << 20
)

// LargePayloadLimits bounds the storage work of one Functions invocation. It
// applies only when large payloads are configured, and a zero field selects
// its default.
type LargePayloadLimits struct {
	// TurnTimeout is the storage I/O deadline of one orchestration turn, entity
	// batch or activity. Keep it below the Functions host timeout. When it
	// expires no further reads start and a temporary failure asks the host to
	// deliver the work again. The default is two minutes.
	TurnTimeout time.Duration
	// MaxTurnBytes caps the decoded bytes one invocation may hydrate. Exceeding
	// it fails the work permanently. It must be at least MaxPayloadBytes. The
	// default is 64 MiB, or MaxPayloadBytes if that is larger.
	MaxTurnBytes int64
	// MaxWorkerBytes caps the decoded bytes held by all concurrent invocations
	// of this worker. Invocations wait for capacity until their turn deadline.
	// It must be at least MaxTurnBytes plus MaxPayloadBytes. The default is
	// 256 MiB, or that sum if it is larger.
	MaxWorkerBytes int64
}

// WithLargePayloadLimits overrides the default limits of the payload
// hydration done during execution. Management clients are not limited.
func WithLargePayloadLimits(limits LargePayloadLimits) Option {
	return func(d *Durable) { d.payloadLimits = limits }
}

// payloadPolicy is the worker-wide payload state shared by every invocation.
type payloadPolicy struct {
	readOnly     bool
	timeout      time.Duration
	maxTurnBytes int64
	worker       *semaphore.Weighted
}

func newPayloadPolicy(options *api.LargePayloadOptions, readOnly bool, limits LargePayloadLimits) (*payloadPolicy, error) {
	if options == nil {
		return nil, nil
	}
	if limits.TurnTimeout < 0 || limits.MaxTurnBytes < 0 || limits.MaxWorkerBytes < 0 {
		return nil, errors.New("large payload limits must not be negative")
	}
	policy := &payloadPolicy{readOnly: readOnly, timeout: limits.TurnTimeout, maxTurnBytes: limits.MaxTurnBytes}
	if policy.timeout == 0 {
		policy.timeout = defaultPayloadTurnTimeout
	}
	maxPayload := int64(options.MaxPayloadBytes)
	if policy.maxTurnBytes == 0 {
		policy.maxTurnBytes = max(defaultPayloadTurnBytes, maxPayload)
	}
	if policy.maxTurnBytes < maxPayload {
		return nil, fmt.Errorf("MaxTurnBytes %d is below MaxPayloadBytes %d", policy.maxTurnBytes, maxPayload)
	}
	workerBytes := limits.MaxWorkerBytes
	if workerBytes == 0 {
		workerBytes = max(defaultPayloadWorkerBytes, policy.maxTurnBytes+maxPayload)
	}
	// A native token's size is unknown until it is read, so each read reserves
	// MaxPayloadBytes. Without that headroom beyond what one invocation can hold,
	// a lone invocation could wait for its own bytes.
	if workerBytes < policy.maxTurnBytes+maxPayload {
		return nil, fmt.Errorf("MaxWorkerBytes %d is below MaxTurnBytes %d plus MaxPayloadBytes %d", workerBytes, policy.maxTurnBytes, maxPayload)
	}
	policy.worker = semaphore.NewWeighted(workerBytes)
	return policy, nil
}

// payloadTurn is the state of one invocation, carried in its context. Absent
// state, as in management clients and unit tests, means no limits and writes.
type payloadTurn struct {
	policy   *payloadPolicy
	deadline time.Time

	mu   sync.Mutex
	held int64
}

type payloadTurnKey struct{}

// begin starts an invocation and returns the function that releases the bytes
// it hydrated. A nil policy leaves the context unchanged.
func (p *payloadPolicy) begin(ctx context.Context) (context.Context, func()) {
	if p == nil {
		return ctx, func() {}
	}
	turn := &payloadTurn{policy: p, deadline: time.Now().Add(p.timeout)}
	return context.WithValue(ctx, payloadTurnKey{}, turn), turn.finish
}

func turnFrom(ctx context.Context) *payloadTurn {
	turn, _ := ctx.Value(payloadTurnKey{}).(*payloadTurn)
	return turn
}

func (t *payloadTurn) finish() {
	t.mu.Lock()
	held := t.held
	t.held = 0
	t.mu.Unlock()
	t.policy.worker.Release(held)
}

func (t *payloadTurn) expiry() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.deadline
}

// startWriting gives the write-back of results its own storage deadline. The
// invocation's user code runs between reading and writing and must not use it up.
func startWriting(ctx context.Context) {
	if turn := turnFrom(ctx); turn != nil {
		turn.mu.Lock()
		turn.deadline = time.Now().Add(turn.policy.timeout)
		turn.mu.Unlock()
	}
}

// withoutPayloadTurn detaches a nested management call from the invocation's
// limits.
func withoutPayloadTurn(ctx context.Context) context.Context {
	return context.WithValue(ctx, payloadTurnKey{}, (*payloadTurn)(nil))
}

// storageContext applies the turn's storage deadline to store and resolver
// calls without cancelling the invocation itself.
func storageContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if turn := turnFrom(ctx); turn != nil {
		return context.WithDeadline(ctx, turn.expiry())
	}
	return ctx, func() {}
}

// stopScheduling reports why no further storage work may start.
func stopScheduling(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if turn := turnFrom(ctx); turn != nil && !time.Now().Before(turn.expiry()) {
		return context.DeadlineExceeded
	}
	return nil
}

// readOnlyPayloads reports whether the invocation resolves references without writing
// new ones.
func readOnlyPayloads(ctx context.Context) bool {
	turn := turnFrom(ctx)
	return turn != nil && turn.policy.readOnly
}

// fetch runs read while accounting for the bytes it returns. reserve is an
// upper bound of the result, held from the worker budget during the read. The
// actual bytes stay held until the invocation finishes, because the hydrated
// payloads stay in memory that long.
func fetch(ctx context.Context, reserve int, read func(context.Context) ([]byte, error)) ([]byte, error) {
	turn := turnFrom(ctx)
	if turn == nil {
		return read(ctx)
	}
	if err := turn.policy.worker.Acquire(ctx, int64(reserve)); err != nil {
		return nil, err
	}
	// Whatever the invocation does not keep is released on every exit,
	// including a panicking store.
	unused := int64(reserve)
	defer func() { turn.policy.worker.Release(unused) }()
	raw, err := read(ctx)
	if err != nil {
		return nil, err
	}
	actual := int64(len(raw))
	turn.mu.Lock()
	defer turn.mu.Unlock()
	if total := turn.held + actual; total > turn.policy.maxTurnBytes {
		return nil, fmt.Errorf("%w: hydrating %d bytes would exceed the invocation limit of %d", api.ErrLargePayloadTooLarge, total, turn.policy.maxTurnBytes)
	}
	kept := min(actual, int64(reserve))
	turn.held += kept
	unused = int64(reserve) - kept
	return raw, nil
}
// storageFailure classifies a store or resolver error. Temporary failures
// (throttling, server errors, timeouts, network faults) are marked retryable so
// the runners ask the host to deliver the work again. Everything that cannot
// change on its own fails permanently: malformed or oversized payloads,
// references that cannot resolve, integrity failures, unsupported references,
// cancellation, and authorization or configuration errors.
func storageFailure(ctx context.Context, err error) error {
	temporary := isTemporaryStorageError(err)
	class, level := "permanent", slog.LevelError
	if temporary {
		class, level = "temporary", slog.LevelWarn
	}
	slog.Default().Log(ctx, level, "durabletask: payload storage error", "class", class, "error", err)
	if !temporary {
		return err
	}
	return retryablePayloadError{err}
}

// isTemporaryStorageError is an allowlist, because redelivering a failure that
// cannot heal never ends. Unrecognized errors, such as corrupt compressed data,
// a missing file or a rejected credential, are permanent. Azure marks every
// token failure as non-retriable, whatever its cause, so only the cause counts.
func isTemporaryStorageError(err error) bool {
	for _, permanent := range []error{
		api.ErrLargePayloadTooLarge, api.ErrLargePayloadReference, api.ErrLargePayloadIntegrity,
		api.ErrFeatureNotSupported, context.Canceled,
	} {
		if errors.Is(err, permanent) {
			return false
		}
	}
	var response *azcore.ResponseError
	if errors.As(err, &response) {
		return response.StatusCode == http.StatusRequestTimeout || response.StatusCode == http.StatusTooManyRequests ||
			response.StatusCode >= http.StatusInternalServerError
	}
	var certificate *tls.CertificateVerificationError
	if errors.As(err, &certificate) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return !dns.IsNotFound
	}
	// A bare *url.Error also implements net.Error, for example for an
	// unsupported scheme, so a connection level error or a timeout is required.
	var connection *net.OpError
	var network net.Error
	return errors.As(err, &connection) || (errors.As(err, &network) && network.Timeout())
}