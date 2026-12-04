package engine

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/stretchr/testify/assert"

	"github.com/gomooth/mq/logutil"
)

// spanCaptureHandler 按消息捕获 Handle 收到的 ctx 的 span 有效性。
type spanCaptureHandler struct {
	mu    sync.Mutex
	valid map[string]bool
	wake  chan string
}

func (h *spanCaptureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *spanCaptureHandler) Handle(ctx context.Context, r slog.Record) error {
	h.mu.Lock()
	if h.valid == nil {
		h.valid = map[string]bool{}
	}
	h.valid[r.Message] = trace.SpanFromContext(ctx).SpanContext().IsValid()
	h.mu.Unlock()
	select {
	case h.wake <- r.Message:
	default:
	}
	return nil
}
func (h *spanCaptureHandler) WithAttrs(attrs []slog.Attr) slog.Handler { return h }
func (h *spanCaptureHandler) WithGroup(name string) slog.Handler       { return h }

// TestGoRestartRestartLogCarriesEventSpan 自愈重启日志自带事件 span：
// 引擎生命周期 ctx 无链路，重启决策独立成链（trace 开启时行尾带 trace_id）。
func TestGoRestartRestartLogCarriesEventSpan(t *testing.T) {
	// 保存-恢复而非置 nil：otel 全局 provider 被显式置 nil 后，任何后续
	// otel.Tracer() 调用（count=2 第二轮的引擎测试、或仍在退避等待中的
	// 自愈 goroutine）都是 nil 接口方法调用，进程 SIGSEGV。
	orig := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	t.Cleanup(func() { otel.SetTracerProvider(orig) })

	h := &spanCaptureHandler{wake: make(chan string, 8)}
	logger := logutil.NewSlogLogger(slog.New(h))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	GoRestart(ctx, &wg, logger, "restart-span-test",
		func() { panic("boom") }, nil, nil)

	// 两条事件日志都会发出：panic 现场 + 重启决策（各自独立成链）
	seen := map[string]bool{}
	deadline := time.After(3 * time.Second)
	for len(seen) < 2 {
		select {
		case msg := <-h.wake:
			seen[msg] = true
		case <-deadline:
			t.Fatalf("事件日志未齐（已见 %v）", seen)
		}
	}
	cancel()
	wg.Wait()

	h.mu.Lock()
	defer h.mu.Unlock()
	assert.True(t, h.valid["goroutine panic recovered"], "panic 现场日志应携带事件 span")
	assert.True(t, h.valid["goroutine panic, restarting"], "重启决策日志应携带事件 span")
}
