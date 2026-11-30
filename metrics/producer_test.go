package metrics

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewProducerMetrics(t *testing.T) {
	m := NewProducerMetrics("test")
	assert.NotNil(t, m)
}

func TestProducerMetrics_Dimensions(t *testing.T) {
	reader := newManualReader(t)

	m := NewProducerMetrics("test")
	m.OnProduce("orders", 3)
	m.OnProduce("payments", 2)
	m.OnError("orders")

	rm := collectMetrics(t, reader)

	// messages：按 topic 分裂为两个数据点，族名防改
	messages := findSum(t, rm, "test.producer.messages")
	require.Len(t, messages.DataPoints, 2, "messages 应按 topic 分裂")

	orders := findDatapoint(t, messages, map[string]string{"topic": "orders"})
	assert.Equal(t, int64(3), orders.Value)
	assert.Equal(t, 1, orders.Attributes.Len(), "messages 维度应恰为 topic")

	payments := findDatapoint(t, messages, map[string]string{"topic": "payments"})
	assert.Equal(t, int64(2), payments.Value)

	// errors：仅 topic 维度
	errSum := findSum(t, rm, "test.producer.errors")
	require.Len(t, errSum.DataPoints, 1)
	assert.Equal(t, int64(1), errSum.DataPoints[0].Value)
	assertLabel(t, errSum.DataPoints[0], "topic", "orders")
	assert.Equal(t, 1, errSum.DataPoints[0].Attributes.Len(), "errors 维度应恰为 topic")
}

func TestProducerMetrics_EmptyTopicLabelPassed(t *testing.T) {
	reader := newManualReader(t)

	m := NewProducerMetrics("test")
	m.OnProduce("", 1)

	rm := collectMetrics(t, reader)
	messages := findSum(t, rm, "test.producer.messages")
	require.Len(t, messages.DataPoints, 1)
	assertLabel(t, messages.DataPoints[0], "topic", "")
}

func TestProducerMetrics_NilReceiver(t *testing.T) {
	var m *ProducerMetrics
	assert.NotPanics(t, func() {
		m.OnProduce("x", 1)
		m.OnError("x")
	})
}
