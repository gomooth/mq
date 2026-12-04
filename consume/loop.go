// Package consume 提供消息队列的通用消费循环，适用于主动拉取模式（redis/httpsqs）。
// kafka 不使用此循环，其消费模式基于 sarama ConsumerGroup 回调。
package consume

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/gomooth/framework/retry"
	"github.com/gomooth/framework/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/gomooth/mq/logutil"
	mqtraceutil "github.com/gomooth/mq/traceutil"
)

// FetchResult 拉取结果
type FetchResult struct {
	Data  string // 消息内容
	Empty bool   // 队列为空
	Err   error  // 拉取错误
}

// Fetcher 消息拉取接口，由各 MQ 实现提供
type Fetcher interface {
	Fetch(ctx context.Context) FetchResult
}

// Acker 消费完成通知接口（可选）。实现 Fetcher 的引擎可实现此接口：
// 消息消费完成（handler 成功，或重试耗尽且已安置）后消费循环调用 Ack，
// 引擎据此清理备份队列等收尾；未实现则跳过（引擎自身无备份协议时）。
type Acker interface {
	Ack(ctx context.Context, data string) error
}

// LoopConfig 消费循环配置
type LoopConfig struct {
	MQSystem      string // "redis" | "httpsqs"
	QueueName     string
	EmptySleep    time.Duration
	MaxErrors     uint
	PauseDuration time.Duration
	Backoff       retry.BackoffStrategy
	Tracer        trace.Tracer
	Logger        *slog.Logger // 可选；未设置时用 slog.Default()
}

// RetryStrategy 重试策略接口（消费循环层面）
type RetryStrategy interface {
	OnMessage(ctx context.Context, queue string, data []byte) error
}

// settleFailurePause 策略未完成消费（安置失败）后的节流间隔：
// 防止安置依赖（如失败落库）持续故障时消费热循环。
const settleFailurePause = time.Second

// ackTimeout 消费完成通知（Ack）的独立超时：脱离循环 ctx 生命周期，
// 优雅停机期间处理完成的消息仍可完成备份清理。
const ackTimeout = 5 * time.Second

// ConsumeLoop 通用消费循环，适用于 redis/httpsqs 的主动拉取模式。
// kafka 不使用此循环（其消费模式基于 sarama ConsumerGroup 回调）。
func ConsumeLoop(
	ctx context.Context,
	cfg LoopConfig,
	fetcher Fetcher,
	strategy RetryStrategy,
) {
	backoff := cfg.Backoff
	if backoff == nil {
		backoff = &retry.ExponentialDelay{Base: time.Second, Max: 30 * time.Second, Jitter: true}
	}

	pauseDuration := cfg.PauseDuration
	if pauseDuration == 0 {
		pauseDuration = 5 * time.Minute
	}
	maxErrors := cfg.MaxErrors
	if maxErrors == 0 {
		maxErrors = 50
	}

	tracer := cfg.Tracer
	if tracer == nil {
		tracer = telemetry.Tracer(fmt.Sprintf("mq.%s.consumer", cfg.MQSystem))
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	acker, _ := fetcher.(Acker)

	attempt := uint(0)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		result := fetcher.Fetch(ctx)
		if result.Err != nil {
			if ctx.Err() != nil {
				return
			}

			delay := backoff.Delay(attempt)
			attempt++

			if attempt >= maxErrors {
				select {
				case <-ctx.Done():
					return
				case <-time.After(pauseDuration):
					attempt = 0
					continue
				}
			}

			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			continue
		}

		if result.Empty {
			attempt = 0
			sleepDur := cfg.EmptySleep
			if sleepDur == 0 {
				sleepDur = time.Second
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(sleepDur):
			}
			continue
		}

		// 成功获取消息，重置退避计数
		attempt = 0

		// Extract trace context
		msgCtx := mqtraceutil.ExtractTraceContext(ctx, result.Data)

		// Create consumer Span
		msgCtx, span := tracer.Start(msgCtx, fmt.Sprintf("%s consume", cfg.QueueName),
			trace.WithAttributes(
				attribute.String("messaging.system", cfg.MQSystem),
				attribute.String("messaging.destination", cfg.QueueName),
			),
			trace.WithSpanKind(trace.SpanKindConsumer),
		)

		// 消息级 panic 恢复：handler panic 时 span 标记 Error、落 panic 日志
		//（限频防毒消息刷屏）后补 End，再原值上抛交外层自愈循环（engine
		// SafeGoRestart）重启消费——执行序锁死「日志先于 End」：span 仍在
		// 录制时链路开启的日志行尾才会自动带 trace_id。
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					span.RecordError(fmt.Errorf("panic: %v", r))
					span.SetStatus(codes.Error, fmt.Sprintf("panic: %v", r))
					if logutil.ShouldEmit(fmt.Sprintf("panic:%s:%s", cfg.MQSystem, cfg.QueueName), 256) {
						logger.ErrorContext(msgCtx, "mq consume handler panic",
							"mq_system", cfg.MQSystem,
							"queue", cfg.QueueName,
							"panic", r,
							"stack", string(debug.Stack()),
						)
					}
					span.End()
					panic(r)
				}
			}()
			err = strategy.OnMessage(msgCtx, cfg.QueueName, []byte(result.Data))
		}()

		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			if ctx.Err() != nil {
				span.End()
				return
			}
			// 消费未完成（安置失败等）：记日志（根因与队列可见）、节流防热循环后继续
			logger.Warn("mq consume settle failed, message not confirmed",
				"mq_system", cfg.MQSystem,
				"queue", cfg.QueueName,
				"err", err.Error(),
			)
			span.End()
			select {
			case <-ctx.Done():
				return
			case <-time.After(settleFailurePause):
			}
		} else {
			span.SetStatus(codes.Ok, "")
			span.End()
			// 消费完成：通知 fetcher 清理备份等收尾；失败时消息将重投。
			// Ack 用脱离循环生命周期的独立 ctx——优雅停机时处理完成的消息
			// 仍能完成清理（否则停机窗口消息必重投一次）
			if acker != nil {
				ackCtx, ackCancel := context.WithTimeout(context.WithoutCancel(ctx), ackTimeout)
				if ackErr := acker.Ack(ackCtx, result.Data); ackErr != nil {
					logger.Warn("mq consume ack failed, message will be redelivered",
						"mq_system", cfg.MQSystem,
						"queue", cfg.QueueName,
						"err", ackErr.Error(),
					)
				}
				ackCancel()
			}
		}
	}
}
