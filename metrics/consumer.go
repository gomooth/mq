// Package metrics 提供消费/生产侧 otel 指标埋点（驱动仓共享内核）。

package metrics

import (
	"context"

	"github.com/gomooth/framework/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ConsumerMetrics 消费者指标收集器。
// 维度：topic（方法入参）、group（构造时固定）、outcome（仅 messages 指标）。
type ConsumerMetrics struct {
	group             string
	consumeCounter    metric.Int64Counter
	retryCounter      metric.Int64Counter
	deadLetterCounter metric.Int64Counter
}

// NewConsumerMetrics 创建消费者指标收集器。
// prefix 用于区分不同 MQ 实现（如 "kafka"、"redis"、"httpsqs"），
// 会同时作为 meter 名称和指标名的前缀；group 为消费者组维度
// （引擎无组概念时传空串，标签照传空值）。
func NewConsumerMetrics(prefix, group string) *ConsumerMetrics {
	m := telemetry.Meter("github.com/gomooth/mq/" + prefix)
	consumeCounter, _ := m.Int64Counter(prefix+".consumer.messages", metric.WithDescription("Messages consumed by outcome"))
	retryCounter, _ := m.Int64Counter(prefix+".consumer.retries", metric.WithDescription("Message retry attempts"))
	deadLetterCounter, _ := m.Int64Counter(prefix+".consumer.dead_letters", metric.WithDescription("Messages sent to dead letter"))
	return &ConsumerMetrics{
		group:             group,
		consumeCounter:    consumeCounter,
		retryCounter:      retryCounter,
		deadLetterCounter: deadLetterCounter,
	}
}

// OnSuccess 记一次消费成功：messages{topic,group,outcome=success}。
func (m *ConsumerMetrics) OnSuccess(topic string) {
	if m != nil && m.consumeCounter != nil {
		m.consumeCounter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("topic", topic),
			attribute.String("group", m.group),
			attribute.String("outcome", "success"),
		))
	}
}

// OnError 记一次消费失败：messages{topic,group,outcome=error}。
func (m *ConsumerMetrics) OnError(topic string) {
	if m != nil && m.consumeCounter != nil {
		m.consumeCounter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("topic", topic),
			attribute.String("group", m.group),
			attribute.String("outcome", "error"),
		))
	}
}

// OnRetry 记一次重试：retries{topic,group}。
func (m *ConsumerMetrics) OnRetry(topic string) {
	if m != nil && m.retryCounter != nil {
		m.retryCounter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("topic", topic),
			attribute.String("group", m.group),
		))
	}
}

// OnDeadLetter 记一次死信：dead_letters{topic,group}。
func (m *ConsumerMetrics) OnDeadLetter(topic string) {
	if m != nil && m.deadLetterCounter != nil {
		m.deadLetterCounter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("topic", topic),
			attribute.String("group", m.group),
		))
	}
}
