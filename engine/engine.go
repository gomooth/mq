// Package engine 提供消费引擎的通用装配骨架（驱动仓共享内核）。

package engine

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gomooth/mq"
	"github.com/gomooth/mq/logutil"
	"github.com/gomooth/xerror"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// 引擎状态常量
const (
	Idle         int32 = 0
	Running      int32 = 1
	ShuttingDown int32 = 2
	Closed       int32 = 3
)

// Base 共享引擎基础结构，各 MQ consumerEngine 内嵌此结构复用生命周期管理
type Base struct {
	State        atomic.Int32
	CancelFunc   context.CancelFunc
	WG           sync.WaitGroup
	Logger       *slog.Logger
	Metrics      interface{} // 使用 interface{} 避免循环导入 mq/internal/metrics
	PanicHandler func(any)
}

// HealthCheck 检查引擎是否处于运行状态
func (b *Base) HealthCheck(_ context.Context) error {
	if b.State.Load() != Running {
		return xerror.NewXCode(mq.ErrMQConsume,
			fmt.Sprintf("consumer not running (state=%d)", b.State.Load()))
	}
	return nil
}

// SafeGo 启动带 panic 恢复的 goroutine
func (b *Base) SafeGo(name string, fn func(), panicHandler func(any)) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				if b.Logger != nil {
					b.Logger.Error("goroutine panic recovered",
						"name", name,
						"panic", r,
						"stack", string(debug.Stack()),
					)
				}
				if panicHandler != nil {
					panicHandler(r)
				} else if b.PanicHandler != nil {
					b.PanicHandler(r)
				}
			}
		}()
		fn()
	}()
}

// restartBackoffBase 退避基准（包级变量供测试缩短注入）。
var restartBackoffBase = 100 * time.Millisecond

// restartBackoffCap 退避上限（连续 panic 稳态频率封顶）。
const restartBackoffCap = 30 * time.Second

// restartBackoff 第 attempt 次重启的退避时长：基准指数翻倍封顶（不归零——
// 长稳后偶发 panic 不重置计数，防抖语义优先于快速恢复）。
func restartBackoff(attempt int) time.Duration {
	d := restartBackoffBase
	for i := 0; i < attempt && d < restartBackoffCap; i++ {
		d *= 2
	}
	if d > restartBackoffCap {
		return restartBackoffCap
	}
	return d
}

// SafeGoRestart 启动带 panic 自愈的 goroutine（Base 形态：WG 用 b.WG、
// 日志用 b.Logger）。语义见 GoRestart。
func (b *Base) SafeGoRestart(ctx context.Context, name string, fn func(), panicHandler func(any)) {
	var lg logutil.Logger
	if b.Logger != nil {
		lg = logutil.NewSlogLogger(b.Logger)
	}
	GoRestart(ctx, &b.WG, lg, name, fn, panicHandler, b.PanicHandler)
}

// GoRestart 启动带 panic 自愈的 goroutine：fn panic 被 recover 后按指数退避
// 重启（panic 现场/重启决策各落一条日志，含重启计数）；fn 正常返回即终态
// 不重启；重启前与退避等待中检查 ctx（停机不再重启）。wg 计账覆盖
// goroutine 全生命期：本函数同步序言（调用方 goroutine）Add 一次、终退
// Done 一次，存活期间（含退避等待期）计数恒 ≥1——调用方 Wait 严格等到
// 终退，不存在退避间隙提前放行。停机推荐 cancel-then-Wait：cancel 后
// 退避等待经 ctx.Done 即时退出、Wait 有界返回；只 Wait 不 cancel 且 fn
// 持续 panic 时自愈循环不会自行停机、Wait 将一直等待（fn 不响应 ctx 时
// cancel 后也须等本轮 fn 返回）。goroutine 存活期间其他 goroutine 对
// 同一 wg 的 Add/Done/Wait 均安全（不存在从零加）。panicHandler 语义同
// SafeGo（每次 recover 后调用，不阻断重启；为 nil 时回退 basePanicHandler）。
// 供不便内嵌 Base 的结构（如 kafka 提交策略 worker）以包级形态复用。
func GoRestart(ctx context.Context, wg *sync.WaitGroup, logger logutil.Logger, name string, fn func(), panicHandler, basePanicHandler func(any)) {
	wg.Add(1) // 同步序言：调用方 goroutine、先于 go——后续任何 Wait 与之构成可靠先后序
	go func() {
		defer wg.Done() // 终退一次：正常返回 / panic 后 ctx 退出 / 退避 select 退出
		for attempt := 0; ; attempt++ {
			panicked, panicVal := runGuarded(ctx, logger, name, fn, panicHandler, basePanicHandler)
			if !panicked {
				return
			}
			if ctx.Err() != nil {
				return
			}
			wait := restartBackoff(attempt)
			// 重启决策自带事件 span：入参 ctx 是引擎生命周期 ctx（无链路），
			// 重启事件独立成链——trace 开启时日志行尾携带本事件 trace_id，
			// 关闭时 noop 零开销（全局 tracer provider 由平台装配同步）。
			rctx, span := otel.Tracer("gomooth/mq").Start(ctx, "mq.goroutine.restart",
				trace.WithAttributes(
					attribute.String("mq.restart.name", name),
					attribute.Int("mq.restart.attempt", attempt+1),
				))
			if logger != nil {
				logger.ErrorContext(rctx, "goroutine panic, restarting",
					"name", name,
					"panic", panicVal,
					"restarts", attempt+1,
					"wait", wait.String(),
				)
			} else {
				slog.ErrorContext(rctx, "goroutine panic, restarting",
					"name", name,
					"panic", panicVal,
					"restarts", attempt+1,
					"wait", wait.String(),
				)
			}
			span.End()
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
	}()
}

// runGuarded 单轮执行：recover（panic 现场日志与 handler 调用，
// 与 SafeGo 同语义），返回是否 panic 及 panic 值。
func runGuarded(ctx context.Context, logger logutil.Logger, name string, fn func(), panicHandler, basePanicHandler func(any)) (panicked bool, panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			panicVal = r
			// panic 现场自带事件 span（父 ctx 无链路时独立成链）——
			// 现场日志（含 stack）行尾携带 trace_id
			pctx, span := otel.Tracer("gomooth/mq").Start(ctx, "mq.goroutine.panic",
				trace.WithAttributes(attribute.String("mq.panic.name", name)))
			defer span.End()
			if logger != nil {
				logger.ErrorContext(pctx, "goroutine panic recovered",
					"name", name,
					"panic", r,
					"stack", string(debug.Stack()),
				)
			}
			if panicHandler != nil {
				panicHandler(r)
			} else if basePanicHandler != nil {
				basePanicHandler(r)
			}
		}
	}()
	fn()
	return false, nil
}

// TryStart 尝试从 Idle 切换到 Running（CAS）
func (b *Base) TryStart() bool {
	return b.State.CompareAndSwap(Idle, Running)
}

// RequestShutdown 尝试从 Running 切换到 ShuttingDown（CAS）
func (b *Base) RequestShutdown() bool {
	return b.State.CompareAndSwap(Running, ShuttingDown)
}
