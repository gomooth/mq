package attempt_tracker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestMessageKey(t *testing.T) {
	key1 := MessageKey("queue-a", "test-data")
	key2 := MessageKey("queue-a", "test-data")
	key3 := MessageKey("queue-a", "other-data")
	key4 := MessageKey("queue-b", "test-data")

	assert.Equal(t, key1, key2, "same queue and input should produce same key")
	assert.NotEqual(t, key1, key3, "different input should produce different key")
	assert.NotEqual(t, key1, key4, "different queue should produce different key")
	assert.Len(t, key1, 16, "key should be 16 hex characters (8 bytes)")

	// 长度前缀防拼接歧义：朴素 queue+data 拼接下 "a"+"bc" 与 "ab"+"c"
	// 同为 "abc" 会撞键；长度前缀保证两对输入永不同键
	assert.NotEqual(t, MessageKey("a", "bc"), MessageKey("ab", "c"),
		"length-prefixed input must keep (a,bc) and (ab,c) distinct")
}

// TestAttemptKeyQueueIsolation 计键并入队列名：两个队列投递相同内容的消息
// 不得共享重试计数——各自失败各自计数，互不串台提前耗尽。
func TestAttemptKeyQueueIsolation(t *testing.T) {
	tracker := NewAttemptTracker()
	defer tracker.Close()

	const payload = "same-payload"
	const maxRetry = 3
	keyOrders := MessageKey("orders", payload)
	keyPayments := MessageKey("payments", payload)

	assert.NotEqual(t, keyOrders, keyPayments,
		"same payload on different queues must not share the attempt key")

	// 队列 orders 反复失败直至耗尽
	for i := 0; i < maxRetry; i++ {
		tracker.Increment(keyOrders)
	}
	got, ok := tracker.Get(keyOrders)
	assert.True(t, ok)
	assert.Equal(t, maxRetry, got, "orders accumulates its own retry count")

	// 队列 payments 同内容首投失败：此前无条目、计数从 1 起，
	// 不因 orders 已耗尽而提前进入耗尽态
	_, ok = tracker.Get(keyPayments)
	assert.False(t, ok, "payments has no entry before its first failure")

	attempt := tracker.Increment(keyPayments)
	assert.Equal(t, 1, attempt,
		"payments starts counting from 1, not inheriting orders' exhausted count")
}

// TestAttemptKeySameQueueShares 锁定已知限界：同队列投递相同内容共享重试计数。
// 设计裁定为结构性限界、文档化不修：redis 备份协议按值 LREM 定位消息（无消息身份）、
// httpsqs 的消费位点在 fetcher 层即丢弃——同队列同内容在协议层无法区分个体消息，
// 「队列+内容」已是可达的最细计键粒度。
func TestAttemptKeySameQueueShares(t *testing.T) {
	tracker := NewAttemptTracker()
	defer tracker.Close()

	keyFirst := MessageKey("orders", "same-payload")
	keySecond := MessageKey("orders", "same-payload")

	assert.Equal(t, keyFirst, keySecond,
		"same queue and same payload share one key (known limitation)")

	tracker.Increment(keyFirst)
	tracker.Increment(keyFirst)
	attempt := tracker.Increment(keySecond)

	assert.Equal(t, 3, attempt,
		"same-queue same-payload messages accumulate into one shared count")
}

func TestAttemptTracker_IncrementAndGet(t *testing.T) {
	tracker := NewAttemptTracker()
	defer tracker.Close()

	key := MessageKey("test-queue", "test-msg")

	attempt := tracker.Increment(key)
	assert.Equal(t, 1, attempt)

	attempt = tracker.Increment(key)
	assert.Equal(t, 2, attempt)

	got, ok := tracker.Get(key)
	assert.True(t, ok)
	assert.Equal(t, 2, got)
}

func TestAttemptTracker_Get_NotFound(t *testing.T) {
	tracker := NewAttemptTracker()
	defer tracker.Close()

	got, ok := tracker.Get("nonexistent")
	assert.False(t, ok)
	assert.Equal(t, 0, got)
}

func TestAttemptTracker_Remove(t *testing.T) {
	tracker := NewAttemptTracker()
	defer tracker.Close()

	key := MessageKey("test-queue", "test-msg")
	tracker.Increment(key)
	tracker.Remove(key)

	got, ok := tracker.Get(key)
	assert.False(t, ok)
	assert.Equal(t, 0, got)
}

func TestAttemptTracker_CleanExpired(t *testing.T) {
	tracker := NewAttemptTracker(WithMaxAge(50 * time.Millisecond))
	defer tracker.Close()

	key := MessageKey("test-queue", "test-msg")
	tracker.Increment(key)

	// 条目存在
	_, ok := tracker.Get(key)
	assert.True(t, ok)

	// 等待过期
	time.Sleep(100 * time.Millisecond)
	tracker.CleanExpired(50 * time.Millisecond)

	// 条目已清理
	_, ok = tracker.Get(key)
	assert.False(t, ok)
}

func TestAttemptTracker_AutoCleanup(t *testing.T) {
	tracker := NewAttemptTracker(
		WithMaxAge(50*time.Millisecond),
		WithCleanInterval(30*time.Millisecond),
	)
	defer tracker.Close()

	key := MessageKey("test-queue", "test-msg")
	tracker.Increment(key)

	// 等待自动清理
	time.Sleep(150 * time.Millisecond)

	// 条目应被自动清理
	_, ok := tracker.Get(key)
	assert.False(t, ok)
}

func TestAttemptTracker_Close_Idempotent(t *testing.T) {
	tracker := NewAttemptTracker()
	assert.NotPanics(t, func() {
		tracker.Close()
		tracker.Close() // 重复调用不应 panic
	})
}

func TestAttemptTracker_WithOptions(t *testing.T) {
	tracker := NewAttemptTracker(
		WithMaxAge(10*time.Minute),
		WithCleanInterval(1*time.Minute),
	)
	defer tracker.Close()

	assert.NotNil(t, tracker)
}

func TestAttemptTracker_MultipleKeys(t *testing.T) {
	tracker := NewAttemptTracker()
	defer tracker.Close()

	key1 := MessageKey("test-queue", "msg-1")
	key2 := MessageKey("test-queue", "msg-2")

	tracker.Increment(key1)
	tracker.Increment(key1)
	tracker.Increment(key2)

	got1, ok1 := tracker.Get(key1)
	assert.True(t, ok1)
	assert.Equal(t, 2, got1)

	got2, ok2 := tracker.Get(key2)
	assert.True(t, ok2)
	assert.Equal(t, 1, got2)
}
