package retry

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gomooth/mq/metrics"
)

// 白盒测试弃 reflect 的前提：策略暴露 Metrics 访问器，
// 引擎仓按实例同一性断言 per-registration 接线。
func TestSyncStrategy_MetricsAccessor(t *testing.T) {
	m := metrics.NewConsumerMetrics("test", "g1")
	s := NewSyncStrategy(SyncConfig{Metrics: m})

	got := s.Metrics()
	require.Same(t, m, got, "访问器应返回构造传入的同一实例")
}

func TestRequeueStrategy_MetricsAccessor(t *testing.T) {
	m := metrics.NewConsumerMetrics("test", "g1")
	s := NewRequeueStrategy(RequeueConfig{Metrics: m})

	got := s.Metrics()
	require.Same(t, m, got, "访问器应返回构造传入的同一实例")
}

// 引擎构造未传指标时访问器返回 nil，不 panic（调用方既有 nil 守卫兜住）。
func TestStrategy_MetricsAccessorNil(t *testing.T) {
	s := NewSyncStrategy(SyncConfig{})
	assert.NotPanics(t, func() {
		_ = s.Metrics()
	})
	assert.Nil(t, s.Metrics())

	r := NewRequeueStrategy(RequeueConfig{})
	assert.NotPanics(t, func() {
		_ = r.Metrics()
	})
	assert.Nil(t, r.Metrics())
}
