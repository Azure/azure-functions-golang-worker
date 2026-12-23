package durabletask

import (
	"context"
	"log/slog"

	"github.com/microsoft/durabletask-go/task"
)

// invocationExecutorOption gives upstream orchestration and entity code a logger
// bound to the current Functions invocation.
func invocationExecutorOption(invocation context.Context) task.TaskExecutorOption {
	return task.WithLogger(slog.New(&invocationLogHandler{Handler: slog.Default().Handler(), invocation: invocation}))
}

// invocationLogHandler binds only log delivery to the current Functions invocation.
// Upstream keeps the orchestrator's context replay-stable, and its entity
// logger is not bound to the invocation context, so neither logger can
// otherwise carry the invocation metadata and span. Do not expose this context
// to user code or store it on the shared runner.
type invocationLogHandler struct {
	slog.Handler
	invocation context.Context
}

func (h *invocationLogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return h.Handler.Enabled(h.invocation, level)
}

func (h *invocationLogHandler) Handle(_ context.Context, record slog.Record) error {
	return h.Handler.Handle(h.invocation, record)
}

func (h *invocationLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &invocationLogHandler{Handler: h.Handler.WithAttrs(attrs), invocation: h.invocation}
}

func (h *invocationLogHandler) WithGroup(name string) slog.Handler {
	return &invocationLogHandler{Handler: h.Handler.WithGroup(name), invocation: h.invocation}
}
