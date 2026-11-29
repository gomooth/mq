package retry

import (
	"context"

	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
)

// HandleExhausted 处理重试耗尽的消息并返回处理决策。
// 优先调用 DeadLetterHandler，若无则调用 FailedHandlerFunc。
// 返回 (false, err) 当且仅当 DeadLetterHandler 存在且其 OnDeadLetter 返回错误
// （消息未被成功安置，err 即死信失败根因，上浮给调用方决定补偿动作，如拒绝提交/重新入账）；
// 其余情况（无处理器、FailedHandlerFunc 直吞、死信成功）均返回 (true, nil)。
// 耗尽即失败：入口计 messages{outcome=error}（有无死信均计），
// 进入死信分支时另计 dead_letters；内核不记日志，false 的善后与根因的落日志由调用方负责。
func HandleExhausted(
	ctx context.Context,
	m *metrics.ConsumerMetrics,
	deadLetter types.DeadLetterHandler,
	failed types.FailedHandlerFunc,
	msg types.Message,
	lastErr error,
) (bool, error) {
	m.OnError(msg.Queue)
	if deadLetter != nil {
		m.OnDeadLetter(msg.Queue)
		if err := deadLetter.OnDeadLetter(ctx, msg, lastErr); err != nil {
			return false, err
		}
		return true, nil
	}
	if failed != nil {
		failed(ctx, msg, lastErr)
	}
	return true, nil
}
