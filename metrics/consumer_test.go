package metrics

import (
	"context"
	"testing"

	"github.com/gomooth/framework/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// newManualReader 注入 ManualReader 型 MeterProvider，测试结束恢复 noop。
func newManualReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	telemetry.SetProvider(telemetry.NewProvider(telemetry.WithMeterProvider(
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
	)))
	t.Cleanup(func() { telemetry.SetProvider(nil) })
	return reader
}

// collectMetrics 收集一次快照。
func collectMetrics(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	return rm
}

// findSum 按指标名取 Int64 Sum。
func findSum(t *testing.T, rm metricdata.ResourceMetrics, name string) metricdata.Sum[int64] {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok, "%s 应为 Int64 Sum，实际 %T", name, m.Data)
				return sum
			}
		}
	}
	t.Fatalf("reader 应收集到指标 %s", name)
	return metricdata.Sum[int64]{}
}

// findDatapoint 按期望属性子集定位数据点。
func findDatapoint(t *testing.T, sum metricdata.Sum[int64], want map[string]string) metricdata.DataPoint[int64] {
	t.Helper()
	for _, dp := range sum.DataPoints {
		matched := true
		for k, v := range want {
			got, ok := dp.Attributes.Value(attribute.Key(k))
			if !ok || got.AsString() != v {
				matched = false
				break
			}
		}
		if matched {
			return dp
		}
	}
	t.Fatalf("未找到属性 %v 的数据点（现有 %d 个）", want, len(sum.DataPoints))
	return metricdata.DataPoint[int64]{}
}

// assertLabel 断言数据点带指定键值的标签。
func assertLabel(t *testing.T, dp metricdata.DataPoint[int64], key, want string) {
	t.Helper()
	got, ok := dp.Attributes.Value(attribute.Key(key))
	if assert.True(t, ok, "应有 %s 维度", key) {
		assert.Equal(t, want, got.AsString(), "%s 维度值", key)
	}
}

func TestConsumerMetrics_Dimensions(t *testing.T) {
	reader := newManualReader(t)

	// group 经构造固定，topic 经方法调用传入
	m := NewConsumerMetrics("test", "g1")
	m.OnSuccess("orders")
	m.OnError("orders")
	m.OnRetry("orders")
	m.OnDeadLetter("orders")

	rm := collectMetrics(t, reader)
	scopeNames := make([]string, 0, len(rm.ScopeMetrics))
	for _, sm := range rm.ScopeMetrics {
		scopeNames = append(scopeNames, sm.Scope.Name)
	}
	assert.Contains(t, scopeNames, "github.com/gomooth/mq/test", "meter 名应维持 github.com/gomooth/mq/<prefix>")

	// messages：success/error 按 outcome 维度分裂为两个数据点
	messages := findSum(t, rm, "test.consumer.messages")
	assert.Len(t, messages.DataPoints, 2, "success/error 应按 outcome 分裂")

	success := findDatapoint(t, messages, map[string]string{"outcome": "success"})
	assert.Equal(t, int64(1), success.Value)
	assertLabel(t, success, "topic", "orders")
	assertLabel(t, success, "group", "g1")
	assert.Equal(t, 3, success.Attributes.Len(), "messages 维度应恰为 topic/group/outcome")

	failed := findDatapoint(t, messages, map[string]string{"outcome": "error"})
	assert.Equal(t, int64(1), failed.Value)
	assertLabel(t, failed, "topic", "orders")
	assertLabel(t, failed, "group", "g1")

	// retries：仅 topic/group 两维
	retries := findSum(t, rm, "test.consumer.retries")
	require.Len(t, retries.DataPoints, 1)
	assert.Equal(t, int64(1), retries.DataPoints[0].Value)
	assertLabel(t, retries.DataPoints[0], "topic", "orders")
	assertLabel(t, retries.DataPoints[0], "group", "g1")
	_, hasOutcome := retries.DataPoints[0].Attributes.Value("outcome")
	assert.False(t, hasOutcome, "retries 不应带 outcome 维度")
	assert.Equal(t, 2, retries.DataPoints[0].Attributes.Len(), "retries 维度应恰为 topic/group")

	// dead_letters：仅 topic/group 两维
	deadLetters := findSum(t, rm, "test.consumer.dead_letters")
	require.Len(t, deadLetters.DataPoints, 1)
	assert.Equal(t, int64(1), deadLetters.DataPoints[0].Value)
	assertLabel(t, deadLetters.DataPoints[0], "topic", "orders")
	assertLabel(t, deadLetters.DataPoints[0], "group", "g1")
	_, hasOutcome = deadLetters.DataPoints[0].Attributes.Value("outcome")
	assert.False(t, hasOutcome, "dead_letters 不应带 outcome 维度")
	assert.Equal(t, 2, deadLetters.DataPoints[0].Attributes.Len(), "dead_letters 维度应恰为 topic/group")
}

func TestConsumerMetrics_EmptyTopicLabelPassed(t *testing.T) {
	reader := newManualReader(t)

	m := NewConsumerMetrics("test", "g1")
	m.OnSuccess("")

	rm := collectMetrics(t, reader)
	messages := findSum(t, rm, "test.consumer.messages")
	require.Len(t, messages.DataPoints, 1)
	assertLabel(t, messages.DataPoints[0], "topic", "")
	assertLabel(t, messages.DataPoints[0], "group", "g1")
	assertLabel(t, messages.DataPoints[0], "outcome", "success")
}

func TestConsumerMetrics_NilGroupLabel(t *testing.T) {
	reader := newManualReader(t)

	m := NewConsumerMetrics("test", "")
	m.OnRetry("orders")

	rm := collectMetrics(t, reader)
	retries := findSum(t, rm, "test.consumer.retries")
	require.Len(t, retries.DataPoints, 1)
	assertLabel(t, retries.DataPoints[0], "topic", "orders")
	assertLabel(t, retries.DataPoints[0], "group", "")
}

func TestConsumerMetrics_NilReceiver(t *testing.T) {
	var m *ConsumerMetrics
	assert.NotPanics(t, func() {
		m.OnSuccess("orders")
		m.OnError("orders")
		m.OnRetry("orders")
		m.OnDeadLetter("orders")
	})
}
