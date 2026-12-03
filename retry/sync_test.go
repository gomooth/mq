package retry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/gomooth/mq/types"
)

func testBackoff(_ uint) time.Duration { return time.Millisecond }

func TestSyncStrategy_Success(t *testing.T) {
	s := NewSyncStrategy(SyncConfig{
		MaxRetry: 3,
		Backoff:  testBackoff,
	})

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		return nil
	})
	assert.NoError(t, err)
}

func TestSyncStrategy_RetryThenSuccess(t *testing.T) {
	var attempts int
	s := NewSyncStrategy(SyncConfig{
		MaxRetry: 3,
		Backoff:  testBackoff,
	})

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		attempts++
		if attempts < 3 {
			return errors.New("fail")
		}
		return nil
	})
	assert.NoError(t, err)
	assert.Equal(t, 3, attempts)
}

func TestSyncStrategy_Exhausted(t *testing.T) {
	var failedCalled bool
	var failedErr error
	failedFn := func(_ context.Context, _ types.Message, err error) {
		failedCalled = true
		failedErr = err
	}

	s := NewSyncStrategy(SyncConfig{
		MaxRetry:      2,
		Backoff:       testBackoff,
		FailedHandler: failedFn,
	})

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		return errors.New("always fail")
	})
	assert.NoError(t, err, "耗尽且安置成功应视为消费完成")
	assert.True(t, failedCalled, "FailedHandlerFunc should be called on exhaustion")
	assert.Equal(t, "always fail", failedErr.Error())
}

func TestSyncStrategy_DeadLetterOnExhausted(t *testing.T) {
	dl := &mockDeadLetterHandler{}

	s := NewSyncStrategy(SyncConfig{
		MaxRetry:   1,
		Backoff:    testBackoff,
		DeadLetter: dl,
	})

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		return errors.New("fail")
	})
	assert.NoError(t, err, "死信安置成功应视为消费完成")
	assert.True(t, dl.called, "DeadLetterHandler should be called on exhaustion")
}

// TestSyncStrategy_ExhaustedSettledReturnsNil 耗尽且安置成功（failedHandler 直吞）
// 时 OnMessage 返回 nil：消费完成。
func TestSyncStrategy_ExhaustedSettledReturnsNil(t *testing.T) {
	s := NewSyncStrategy(SyncConfig{
		MaxRetry: 1,
		Backoff:  testBackoff,
		FailedHandler: func(_ context.Context, _ types.Message, _ error) {
		},
	})

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		return errors.New("always fail")
	})
	assert.NoError(t, err, "耗尽且安置成功应视为消费完成")
}

// TestSyncStrategy_ExhaustedDeadLetterFailureReturnsErr 耗尽且死信安置失败时
// OnMessage 返回死信根因错误：消费未完成，调用方不得清理备份。
func TestSyncStrategy_ExhaustedDeadLetterFailureReturnsErr(t *testing.T) {
	dlFailErr := errors.New("dl failed")
	dl := &mockDeadLetterHandler{retErr: dlFailErr}

	s := NewSyncStrategy(SyncConfig{
		MaxRetry:   1,
		Backoff:    testBackoff,
		DeadLetter: dl,
	})

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		return errors.New("fail")
	})
	assert.ErrorIs(t, err, dlFailErr, "死信安置失败应上浮根因错误")
	assert.True(t, dl.called)
}

func TestSyncStrategy_ContextCancelled(t *testing.T) {
	s := NewSyncStrategy(SyncConfig{
		MaxRetry: 10,
		Backoff:  testBackoff,
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(ctx, msg, func(_ context.Context, _ types.Message) error {
		return errors.New("fail")
	})
	assert.True(t, errors.Is(err, context.Canceled))
}

// TestSyncStrategy_SetFailedHandler 验证通过 SetFailedHandler 设置的回调在重试耗尽时被调用
func TestSyncStrategy_SetFailedHandler(t *testing.T) {
	var failedCalled bool
	var failedErr error
	failedFn := func(_ context.Context, _ types.Message, err error) {
		failedCalled = true
		failedErr = err
	}

	s := NewSyncStrategy(SyncConfig{
		MaxRetry: 1,
		Backoff:  testBackoff,
	})
	s.SetFailedHandler(failedFn)

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		return errors.New("always fail")
	})
	assert.NoError(t, err, "耗尽且安置成功应视为消费完成")
	assert.True(t, failedCalled, "SetFailedHandler 设置的回调应被调用")
	assert.Equal(t, "always fail", failedErr.Error())
}

// TestSyncStrategy_SetDeadLetterHandler 验证死信处理器优先于 FailedHandler
func TestSyncStrategy_SetDeadLetterHandler(t *testing.T) {
	dl := &mockDeadLetterHandler{}
	var failedCalled bool
	failedFn := func(_ context.Context, _ types.Message, _ error) {
		failedCalled = true
	}

	s := NewSyncStrategy(SyncConfig{
		MaxRetry: 1,
		Backoff:  testBackoff,
	})
	s.SetDeadLetterHandler(dl)
	s.SetFailedHandler(failedFn)

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(_ context.Context, _ types.Message) error {
		return errors.New("fail")
	})
	assert.NoError(t, err, "死信安置成功应视为消费完成")
	assert.True(t, dl.called, "SetDeadLetterHandler 设置的处理器应被调用")
	assert.False(t, failedCalled, "死信处理器应优先于 FailedHandler")
}

// TestSyncStrategy_SetTimeout 验证超时生效，处理函数超过超时时间后
// 以 DeadlineExceeded 失败并进入耗尽安置（安置回调收到超时根因）
func TestSyncStrategy_SetTimeout(t *testing.T) {
	var settleErr error
	s := NewSyncStrategy(SyncConfig{
		MaxRetry: 0,
	})
	s.SetTimeout(10 * time.Millisecond)
	s.SetFailedHandler(func(_ context.Context, _ types.Message, err error) {
		settleErr = err
	})

	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(context.Background(), msg, func(ctx context.Context, _ types.Message) error {
		// 模拟耗时处理，超过超时时间
		select {
		case <-time.After(5 * time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	assert.NoError(t, err, "耗尽且安置成功应视为消费完成")
	assert.True(t, errors.Is(settleErr, context.DeadlineExceeded), "SetTimeout 设置的超时应生效")
}

// TestSyncStrategy_CancelDuringHandleSkipsSettle 处理中停机（handler 内
// ctx 取消并返回错误）不得进入耗尽安置——取消是中断不是失败，消息应
// 由引擎层保留重投；安置会吞掉消息（默认 failedHandler 仅记日志）。
func TestSyncStrategy_CancelDuringHandleSkipsSettle(t *testing.T) {
	var settleCalled bool
	failedFn := func(_ context.Context, _ types.Message, _ error) {
		settleCalled = true
	}

	s := NewSyncStrategy(SyncConfig{
		MaxRetry:      0,
		FailedHandler: failedFn,
	})

	ctx, cancel := context.WithCancel(context.Background())
	msg := types.NewRedisMessage("q", []byte("data"))
	err := s.OnMessage(ctx, msg, func(ctx context.Context, _ types.Message) error {
		cancel() // 停机打断处理
		return ctx.Err()
	})

	assert.True(t, errors.Is(err, context.Canceled), "停机中断应返回取消错误")
	assert.False(t, settleCalled, "停机中断不得进入耗尽安置（消息保留重投）")
}
