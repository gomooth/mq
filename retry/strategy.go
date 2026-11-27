// Package retry 提供消费重试策略（sync/requeue/超时/耗尽判定，驱动仓共享内核）。

package retry

import (
	"context"

	"github.com/gomooth/mq/types"
)

// RetryStrategy 重试策略接口
type RetryStrategy interface {
	OnMessage(ctx context.Context, msg types.Message, handle func(ctx context.Context, msg types.Message) error) error
	SetFailedHandler(fn types.FailedHandlerFunc)
	SetDeadLetterHandler(h types.DeadLetterHandler)
}
