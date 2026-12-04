package logutil

import (
	"context"
	"log/slog"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureHandler 捕获 Handle 收到的 ctx（断言 span 是否在 ctx 内）。
type captureHandler struct {
	gotCtx context.Context
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureHandler) Handle(ctx context.Context, r slog.Record) error {
	h.gotCtx = ctx
	return nil
}
func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(name string) slog.Handler       { return h }

// TestSlogLoggerErrorContextCarriesSpan 适配器 ErrorContext 透传 ctx：
// ctx 内的 span 必须原样到达底层 slog Handler（链路注入的机制前提）。
func TestSlogLoggerErrorContextCarriesSpan(t *testing.T) {
	h := &captureHandler{}
	adapter := NewSlogLogger(slog.New(h))

	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("t").Start(context.Background(), "restart-event")
	defer span.End()

	adapter.ErrorContext(ctx, "goroutine panic, restarting", "k", "v")

	require.NotNil(t, h.gotCtx, "ctx 必须透传到 Handler.Handle")
	assert.True(t, trace.SpanFromContext(h.gotCtx).SpanContext().IsValid(),
		"透传的 ctx 应携带有效 span")
}
