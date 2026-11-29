package retry

import (
	"context"
	"errors"
	"testing"

	"github.com/gomooth/framework/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/gomooth/mq/metrics"
	"github.com/gomooth/mq/types"
)

type mockDeadLetterHandler struct {
	called bool
	msg    types.Message
	err    error
	retErr error // 模拟死信处理自身失败
}

func (m *mockDeadLetterHandler) OnDeadLetter(_ context.Context, msg types.Message, lastErr error) error {
	m.called = true
	m.msg = msg
	m.err = lastErr
	return m.retErr
}

func TestHandleExhausted_WithDeadLetterHandler(t *testing.T) {
	dl := &mockDeadLetterHandler{}
	var failedCalled bool
	failedFn := func(_ context.Context, _ types.Message, _ error) {
		failedCalled = true
	}

	msg := types.NewRedisMessage("q1", []byte("hello"))
	lastErr := errors.New("boom")

	HandleExhausted(context.Background(), nil, dl, failedFn, msg, lastErr)

	assert.True(t, dl.called, "DeadLetterHandler should be called")
	assert.Equal(t, msg, dl.msg)
	assert.Equal(t, lastErr, dl.err)
	assert.False(t, failedCalled, "FailedHandlerFunc should NOT be called when DeadLetterHandler is set")
}

func TestHandleExhausted_WithOnlyFailedHandler(t *testing.T) {
	var failedCalled bool
	var failedMsg types.Message
	var failedErr error
	failedFn := func(_ context.Context, msg types.Message, err error) {
		failedCalled = true
		failedMsg = msg
		failedErr = err
	}

	msg := types.NewKafkaMessage("g1", "topic1", []byte("data"))
	lastErr := errors.New("fail")

	HandleExhausted(context.Background(), nil, nil, failedFn, msg, lastErr)

	assert.True(t, failedCalled, "FailedHandlerFunc should be called")
	assert.Equal(t, msg, failedMsg)
	assert.Equal(t, lastErr, failedErr)
}

func TestHandleExhausted_DeadLetterTakesPrecedence(t *testing.T) {
	dl := &mockDeadLetterHandler{}
	var failedCalled bool
	failedFn := func(_ context.Context, _ types.Message, _ error) {
		failedCalled = true
	}

	HandleExhausted(context.Background(), nil, dl, failedFn, types.NewRedisMessage("q", nil), errors.New("e"))

	assert.True(t, dl.called, "DeadLetterHandler should be called")
	assert.False(t, failedCalled, "FailedHandlerFunc should NOT be called")
}

func TestHandleExhausted_NeitherSet(t *testing.T) {
	// Should not panic
	HandleExhausted(context.Background(), nil, nil, nil, types.NewRedisMessage("q", nil), errors.New("e"))
}

func TestHandleExhausted_ReturnsDecision(t *testing.T) {
	ctx := context.Background()
	msg := types.NewKafkaMessage("g1", "orders", []byte("d"))
	lastErr := errors.New("boom")

	t.Run("dead letter success returns true", func(t *testing.T) {
		dl := &mockDeadLetterHandler{}
		handled, dlErr := HandleExhausted(ctx, nil, dl, nil, msg, lastErr)
		assert.True(t, handled)
		assert.NoError(t, dlErr)
		assert.True(t, dl.called)
	})

	t.Run("dead letter error returns false with root cause", func(t *testing.T) {
		dlFailErr := errors.New("dl failed")
		dl := &mockDeadLetterHandler{retErr: dlFailErr}
		handled, dlErr := HandleExhausted(ctx, nil, dl, nil, msg, lastErr)
		assert.False(t, handled)
		assert.Equal(t, dlFailErr, dlErr, "死信失败根因应原样上浮")
		assert.True(t, dl.called)
	})

	t.Run("no dead letter with failed handler returns true", func(t *testing.T) {
		var failedCalled bool
		failedFn := func(_ context.Context, _ types.Message, _ error) { failedCalled = true }
		handled, dlErr := HandleExhausted(ctx, nil, nil, failedFn, msg, lastErr)
		assert.True(t, handled)
		assert.NoError(t, dlErr)
		assert.True(t, failedCalled)
	})

	t.Run("no handler at all returns true", func(t *testing.T) {
		handled, dlErr := HandleExhausted(ctx, nil, nil, nil, msg, lastErr)
		assert.True(t, handled)
		assert.NoError(t, dlErr)
	})
}

func TestHandleExhausted_RecordsErrorMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithMeterProvider(
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
	)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })

	m := metrics.NewConsumerMetrics("test", "g1")

	// 无 deadLetter：耗尽也计 messages{outcome=error}
	HandleExhausted(context.Background(), m, nil,
		func(_ context.Context, _ types.Message, _ error) {},
		types.NewKafkaMessage("g1", "plain", []byte("d")), errors.New("boom"))

	// 有 deadLetter：dead_letters 计数 + error 照计
	dl := &mockDeadLetterHandler{}
	HandleExhausted(context.Background(), m, dl, nil,
		types.NewKafkaMessage("g1", "dlq", []byte("d")), errors.New("boom"))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	var messages, deadLetters metricdata.Sum[int64]
	var foundMessages, foundDeadLetters bool
	for _, sm := range rm.ScopeMetrics {
		for _, mt := range sm.Metrics {
			switch mt.Name {
			case "test.consumer.messages":
				sum, ok := mt.Data.(metricdata.Sum[int64])
				require.True(t, ok, "messages 应为 Int64 Sum，实际 %T", mt.Data)
				messages, foundMessages = sum, true
			case "test.consumer.dead_letters":
				sum, ok := mt.Data.(metricdata.Sum[int64])
				require.True(t, ok, "dead_letters 应为 Int64 Sum，实际 %T", mt.Data)
				deadLetters, foundDeadLetters = sum, true
			}
		}
	}
	require.True(t, foundMessages, "reader 应收集到 test.consumer.messages")
	require.True(t, foundDeadLetters, "reader 应收集到 test.consumer.dead_letters")

	// 耗尽路径两 topic 各计一条 outcome=error
	require.Len(t, messages.DataPoints, 2)
	for _, dp := range messages.DataPoints {
		outcome, ok := dp.Attributes.Value("outcome")
		require.True(t, ok, "messages 数据点应有 outcome 维度")
		assert.Equal(t, "error", outcome.AsString())
		assert.Equal(t, int64(1), dp.Value)
		group, ok := dp.Attributes.Value("group")
		require.True(t, ok, "messages 数据点应有 group 维度")
		assert.Equal(t, "g1", group.AsString())
	}

	// dead_letters 只在死信分支计一次
	require.Len(t, deadLetters.DataPoints, 1)
	assert.Equal(t, int64(1), deadLetters.DataPoints[0].Value)
	topic, ok := deadLetters.DataPoints[0].Attributes.Value("topic")
	require.True(t, ok, "dead_letters 数据点应有 topic 维度")
	assert.Equal(t, "dlq", topic.AsString())
}
