package metrics

import (
	"context"

	"github.com/gomooth/framework/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ProducerMetrics 生产者指标收集器
type ProducerMetrics struct {
	produceCounter metric.Int64Counter
	errorCounter   metric.Int64Counter
}

// NewProducerMetrics 创建生产者指标收集器。
// prefix 用于区分不同 MQ 实现（如 "kafka"、"redis"）。
func NewProducerMetrics(prefix string) *ProducerMetrics {
	m := telemetry.Meter("github.com/gomooth/mq/" + prefix)
	produceCounter, _ := m.Int64Counter(prefix+".producer.messages", metric.WithDescription("Messages produced successfully"))
	errorCounter, _ := m.Int64Counter(prefix+".producer.errors", metric.WithDescription("Produce errors"))
	return &ProducerMetrics{
		produceCounter: produceCounter,
		errorCounter:   errorCounter,
	}
}

// OnProduce 记一次成功产出：messages{topic}（count 为本批量）。
func (m *ProducerMetrics) OnProduce(topic string, count int) {
	if m != nil && m.produceCounter != nil {
		m.produceCounter.Add(context.Background(), int64(count), metric.WithAttributes(
			attribute.String("topic", topic),
		))
	}
}

// OnError 记一次产出失败：errors{topic}。
func (m *ProducerMetrics) OnError(topic string) {
	if m != nil && m.errorCounter != nil {
		m.errorCounter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("topic", topic),
		))
	}
}
