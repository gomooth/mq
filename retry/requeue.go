package retry

import (
	"context"
	"time"

	"github.com/gomooth/mq/attempt_tracker"
	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
)

// RequeueConfig 再入队重试策略配置
type RequeueConfig struct {
	MaxRetry      int
	Backoff       BackoffDelayFunc
	Tracker       *attempt_tracker.AttemptTracker
	Metrics       *metrics.ConsumerMetrics
	FailedHandler types.FailedHandlerFunc
	DeadLetter    types.DeadLetterHandler
	Timeout       time.Duration
	Requeue       func(ctx context.Context, msg types.Message) error
}

// RequeueStrategy 再入队重试策略
type RequeueStrategy struct {
	cfg RequeueConfig
}

// NewRequeueStrategy 创建再入队重试策略
func NewRequeueStrategy(cfg RequeueConfig) *RequeueStrategy {
	return &RequeueStrategy{cfg: cfg}
}

// Metrics 暴露策略持有的消费者指标实例（白盒测试按实例同一性断言
// per-registration 接线用；未配置时返回 nil）。
func (r *RequeueStrategy) Metrics() *metrics.ConsumerMetrics {
	return r.cfg.Metrics
}

// SetFailedHandler 设置失败处理回调
func (s *RequeueStrategy) SetFailedHandler(fn types.FailedHandlerFunc) {
	s.cfg.FailedHandler = fn
}

// SetDeadLetterHandler 设置死信处理器
func (s *RequeueStrategy) SetDeadLetterHandler(h types.DeadLetterHandler) {
	s.cfg.DeadLetter = h
}

// SetTimeout 设置单次处理超时
func (s *RequeueStrategy) SetTimeout(d time.Duration) {
	s.cfg.Timeout = d
}

// OnMessage 对消息执行再入队重试策略。
// 失败时通过 Tracker 跟踪重试次数，未达上限则重新入队；
// 达到上限后调用 HandleExhausted。
// 返回 nil 表示消费完成（处理成功，或安置成功——含再入队成功）；
// 非 nil 表示消费未完成（上下文取消，或安置失败——错误为安置根因），
// 调用方不得清理该消息的备份/确认标记。
func (s *RequeueStrategy) OnMessage(
	ctx context.Context,
	msg types.Message,
	handle func(ctx context.Context, msg types.Message) error,
) error {
	err := ApplyTimeout(ctx, s.cfg.Timeout, func(ctx context.Context) error {
		return handle(ctx, msg)
	})
	if err == nil {
		if s.cfg.Tracker != nil {
			key := attempt_tracker.MessageKey(msg.Queue, string(msg.Data))
			s.cfg.Tracker.Remove(key)
		}
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.OnSuccess(msg.Queue)
		}
		return nil
	}

	if s.cfg.Tracker == nil {
		return settleOnExhausted(ctx, s.cfg, msg, err)
	}

	key := attempt_tracker.MessageKey(msg.Queue, string(msg.Data))
	attempt := s.cfg.Tracker.Increment(key)

	if attempt < s.cfg.MaxRetry {
		if s.cfg.Backoff != nil {
			delay := s.cfg.Backoff(uint(attempt - 1))
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if requeueErr := s.cfg.Requeue(ctx, msg); requeueErr != nil {
			s.cfg.Tracker.Remove(key)
			return settleOnExhausted(ctx, s.cfg, msg, err)
		}
		if s.cfg.Metrics != nil {
			s.cfg.Metrics.OnRetry(msg.Queue)
		}
		return nil
	}

	s.cfg.Tracker.Remove(key)
	return settleOnExhausted(ctx, s.cfg, msg, err)
}

// settleOnExhausted 耗尽安置：安置成功返回 nil（消费完成），
// 安置失败返回安置根因错误（消费未完成）。
// 停机中断（ctx 取消）例外：非失败，不安置——消息由引擎层保留重投。
func settleOnExhausted(ctx context.Context, cfg RequeueConfig, msg types.Message, lastErr error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	settled, settleErr := HandleExhausted(ctx, cfg.Metrics, cfg.DeadLetter, cfg.FailedHandler, msg, lastErr)
	if !settled {
		return settleErr
	}
	return nil
}

// Close 释放资源，停止 Tracker 后台清理 goroutine
func (s *RequeueStrategy) Close() {
	if s.cfg.Tracker != nil {
		s.cfg.Tracker.Close()
	}
}
