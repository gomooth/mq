package consume

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/gomooth/mq/logutil"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/trace/noop"
)

// ---------------------------------------------------------------------------
// Test doubles
// ---------------------------------------------------------------------------

// testFetcher implements Fetcher for testing
type testFetcher struct {
	mu      sync.Mutex
	results []FetchResult
	index   int
	// dynamic mode: if Dynamic is set, Fetch returns from Dynamic channel
	dynamic <-chan FetchResult
}

func (f *testFetcher) Fetch(_ context.Context) FetchResult {
	if f.dynamic != nil {
		select {
		case r, ok := <-f.dynamic:
			if !ok {
				return FetchResult{Empty: true}
			}
			return r
		default:
			return FetchResult{Empty: true}
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.index >= len(f.results) {
		return FetchResult{Empty: true}
	}
	r := f.results[f.index]
	f.index++
	return r
}

// testStrategy implements RetryStrategy for testing
type testStrategy struct {
	mu       sync.Mutex
	messages []string
	err      error // if set, OnMessage returns this error
}

func (s *testStrategy) OnMessage(_ context.Context, _ string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = append(s.messages, string(data))
	return s.err
}

func (s *testStrategy) getMessages() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]string, len(s.messages))
	copy(cp, s.messages)
	return cp
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestConsumeLoop_EmptyQueue(t *testing.T) {
	// Fetcher returns empty results, context is canceled after a short time
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	fetcher := &testFetcher{
		results: []FetchResult{}, // always empty
	}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	ConsumeLoop(ctx, cfg, fetcher, strategy)

	// Should exit cleanly when context is canceled
	msgs := strategy.getMessages()
	assert.Empty(t, msgs, "no messages should be processed on empty queue")
}

func TestConsumeLoop_ProcessMessages(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Use a channel-based fetcher so we can control exactly when messages appear
	ch := make(chan FetchResult, 10)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	// Send a few messages
	ch <- FetchResult{Data: `{"msg":"hello"}`}
	ch <- FetchResult{Data: `{"msg":"world"}`}

	// Give time for processing
	time.Sleep(100 * time.Millisecond)

	// Cancel context to stop the loop
	cancel()
	<-done

	msgs := strategy.getMessages()
	assert.Equal(t, 2, len(msgs), "should process both messages")
	assert.Contains(t, msgs[0], "hello")
	assert.Contains(t, msgs[1], "world")
}

func TestConsumeLoop_ErrorBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 20)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:      "redis",
		QueueName:     "test-queue",
		EmptySleep:    10 * time.Millisecond,
		MaxErrors:     5,
		PauseDuration: 50 * time.Millisecond,
		Backoff:       &fixedBackoff{delay: 5 * time.Millisecond},
		Tracer:        noop.NewTracerProvider().Tracer("test"),
	}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	// Send errors, then a successful message
	ch <- FetchResult{Err: errors.New("connection refused")}
	ch <- FetchResult{Err: errors.New("connection refused")}
	ch <- FetchResult{Data: `{"msg":"recovered"}`}

	// Give time for processing
	time.Sleep(200 * time.Millisecond)

	cancel()
	<-done

	msgs := strategy.getMessages()
	assert.Equal(t, 1, len(msgs), "should process the recovered message")
	assert.Contains(t, msgs[0], "recovered")
}

func TestConsumeLoop_ContextCanceledImmediately(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	fetcher := &testFetcher{
		results: []FetchResult{{Data: `{"msg":"should not process"}`}},
	}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	// Should return quickly
	ConsumeLoop(ctx, cfg, fetcher, strategy)

	msgs := strategy.getMessages()
	assert.Empty(t, msgs, "no messages should be processed when context is already canceled")
}

func TestConsumeLoop_StrategyErrorDoesNotStopLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 20)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &testStrategy{err: errors.New("processing failed")}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	var callCount atomic.Int32

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, &countingStrategy{inner: strategy, count: &callCount})
		close(done)
	}()

	// Send two messages — strategy returns errors but loop should continue
	// （策略未完成消费后循环节流 1 秒，两条消息间隔约 1 秒）
	ch <- FetchResult{Data: `{"msg":"first"}`}
	ch <- FetchResult{Data: `{"msg":"second"}`}

	deadline := time.Now().Add(3 * time.Second)
	for callCount.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	<-done

	assert.Equal(t, int32(2), callCount.Load(), "strategy should be called twice despite errors")
}

// countingStrategy wraps a RetryStrategy and counts calls
type countingStrategy struct {
	inner RetryStrategy
	count *atomic.Int32
}

func (s *countingStrategy) OnMessage(ctx context.Context, queue string, data []byte) error {
	s.count.Add(1)
	return s.inner.OnMessage(ctx, queue, data)
}

// fixedBackoff is a simple BackoffStrategy for testing that always returns the same delay
type fixedBackoff struct {
	delay time.Duration
}

func (f *fixedBackoff) Delay(_ uint) time.Duration { return f.delay }

// cancelingStrategy 在 OnMessage 中取消 context 并返回错误
type cancelingStrategy struct {
	cancel context.CancelFunc
	err    error
}

func (s *cancelingStrategy) OnMessage(_ context.Context, _ string, _ []byte) error {
	s.cancel()
	return s.err
}

// ---------------------------------------------------------------------------
// 补充测试：覆盖错误暂停、默认值等未覆盖分支
// ---------------------------------------------------------------------------

func TestConsumeLoop_MaxErrorsPauseAndRecover(t *testing.T) {
	// 连续错误达到 MaxErrors 后进入 PauseDuration 暂停，然后 context 取消退出
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 20)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:      "redis",
		QueueName:     "test-queue",
		EmptySleep:    10 * time.Millisecond,
		MaxErrors:     3,
		PauseDuration: 200 * time.Millisecond,
		Backoff:       &fixedBackoff{delay: 1 * time.Millisecond},
		Tracer:        noop.NewTracerProvider().Tracer("test"),
	}

	// 预加载 3 个错误，达到 MaxErrors 上限
	ch <- FetchResult{Err: errors.New("err1")}
	ch <- FetchResult{Err: errors.New("err2")}
	ch <- FetchResult{Err: errors.New("err3")}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	// 等待错误处理完成，进入 PauseDuration 暂停阶段
	time.Sleep(50 * time.Millisecond)

	// 在暂停期间取消 context，验证循环从暂停路径退出
	cancel()

	select {
	case <-done:
		// 预期退出
	case <-time.After(3 * time.Second):
		t.Fatal("ConsumeLoop should exit when context is canceled during MaxErrors pause")
	}

	msgs := strategy.getMessages()
	assert.Empty(t, msgs, "no messages should be processed during error pause")
}

func TestConsumeLoop_DefaultBackoff(t *testing.T) {
	// 不提供 Backoff，验证默认 ExponentialDelay 退避正常工作
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 20)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:      "redis",
		QueueName:     "test-queue",
		EmptySleep:    10 * time.Millisecond,
		MaxErrors:     100,
		PauseDuration: 10 * time.Millisecond,
		// Backoff 未设置，应使用默认 ExponentialDelay
		Tracer: noop.NewTracerProvider().Tracer("test"),
	}

	// 预加载一个错误，触发默认退避路径
	ch <- FetchResult{Err: errors.New("fetch error")}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	// 等待进入默认退避（Base 1 秒），在退避期间取消 context
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
		// 预期退出
	case <-time.After(3 * time.Second):
		t.Fatal("ConsumeLoop should exit when context is canceled during default backoff")
	}
}

func TestConsumeLoop_StrategyError_ContextCanceled(t *testing.T) {
	// OnMessage 返回 error 且 ctx 已取消时，循环应提前退出
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 20)
	fetcher := &testFetcher{dynamic: ch}

	// 策略在处理消息时取消 context 并返回错误，触发 ctx.Err() != nil 分支
	strategy := &cancelingStrategy{cancel: cancel, err: errors.New("processing failed")}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	ch <- FetchResult{Data: `{"msg":"test"}`}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	select {
	case <-done:
		// 预期退出
	case <-time.After(3 * time.Second):
		t.Fatal("ConsumeLoop should exit when context is canceled after strategy error")
	}
}

func TestConsumeLoop_DefaultEmptySleep(t *testing.T) {
	// EmptySleep 为 0 时使用默认值 1 秒，context 超时后在默认睡眠期间退出
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	fetcher := &testFetcher{
		results: []FetchResult{}, // always empty
	}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:  "redis",
		QueueName: "test-queue",
		// EmptySleep 未设置（0），应使用默认 1 秒
		Tracer: noop.NewTracerProvider().Tracer("test"),
	}

	start := time.Now()
	ConsumeLoop(ctx, cfg, fetcher, strategy)
	elapsed := time.Since(start)

	// 循环应在 context 超时（~200ms）后退出，而非使用默认 1 秒睡眠
	assert.True(t, elapsed >= 100*time.Millisecond, "should have waited during default empty sleep")
	assert.True(t, elapsed < 1*time.Second, "should exit before default 1 second empty sleep completes")

	msgs := strategy.getMessages()
	assert.Empty(t, msgs, "no messages should be processed on empty queue")
}

// ---------------------------------------------------------------------------
// Acker（消费完成通知）测试
// ---------------------------------------------------------------------------

// ackingFetcher 实现 Fetcher + Acker，记录 Ack 调用，可注入 Ack 错误
type ackingFetcher struct {
	testFetcher
	mu         sync.Mutex
	acked      []string
	ackErr     error
	ackCalls   int
	ackCtxErrs []error
}

func (f *ackingFetcher) Ack(ctx context.Context, data string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ackCalls++
	f.ackCtxErrs = append(f.ackCtxErrs, ctx.Err())
	if f.ackErr != nil {
		return f.ackErr
	}
	f.acked = append(f.acked, data)
	return nil
}

func (f *ackingFetcher) getAcked() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]string, len(f.acked))
	copy(cp, f.acked)
	return cp
}

func (f *ackingFetcher) getAckCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ackCalls
}

// ackCtxErrs 记录每次 Ack 收到的 ctx 取消状态（独立生命周期断言用）
func (f *ackingFetcher) getAckCtxErrs() []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]error{}, f.ackCtxErrs...)
}

// TestConsumeLoop_AckOnSuccess 消费成功后 Acker 收到完成通知
func TestConsumeLoop_AckOnSuccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 10)
	fetcher := &ackingFetcher{testFetcher: testFetcher{dynamic: ch}}
	strategy := &testStrategy{}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	ch <- FetchResult{Data: "msg-1"}
	ch <- FetchResult{Data: "msg-2"}

	deadline := time.Now().Add(2 * time.Second)
	for fetcher.getAckCalls() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	assert.Equal(t, []string{"msg-1", "msg-2"}, fetcher.getAcked(), "每条成功消息应恰好通知一次")
}

// TestConsumeLoop_NoAckOnStrategyError 策略未完成（返回错误）的消息不通知 Ack，循环继续
func TestConsumeLoop_NoAckOnStrategyError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 10)
	fetcher := &ackingFetcher{testFetcher: testFetcher{dynamic: ch}}
	strategy := &testStrategy{err: errors.New("settle failed")}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	ch <- FetchResult{Data: "msg-1"}
	ch <- FetchResult{Data: "msg-2"}

	// 循环不得因策略错误中断：两条消息都被策略收到
	// （策略未完成消费后循环节流 1 秒，两条消息间隔约 1 秒；上限给足余量）
	deadline := time.Now().Add(5 * time.Second)
	for len(strategy.getMessages()) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	assert.Equal(t, 2, len(strategy.getMessages()), "循环应继续处理后续消息")
	assert.Empty(t, fetcher.getAcked(), "未完成消费的消息不应通知 Ack")
	assert.Equal(t, 0, fetcher.getAckCalls(), "未完成消费不应触发 Ack 调用")
}

// TestConsumeLoop_AckErrorContinues Ack 失败不中断循环且日志可见
func TestConsumeLoop_AckErrorContinues(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 10)
	fetcher := &ackingFetcher{testFetcher: testFetcher{dynamic: ch}, ackErr: errors.New("redis down")}
	strategy := &testStrategy{}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Logger:     logger,
	}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	ch <- FetchResult{Data: "msg-1"}
	ch <- FetchResult{Data: "msg-2"}

	// 两次 Ack 尝试都发生（失败不短路后续消息）
	deadline := time.Now().Add(2 * time.Second)
	for fetcher.getAckCalls() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	assert.Equal(t, 2, fetcher.getAckCalls(), "Ack 失败不应中断循环")
	assert.Equal(t, 2, len(strategy.getMessages()), "两条消息均被处理")
	assert.Contains(t, logBuf.String(), "ack", "Ack 失败应记录日志（不可静默）")
}

// TestConsumeLoop_SettleFailureLogged 策略未完成消费（安置失败）应记 Warn
// 日志（queue 与根因可见，运维不靠 metrics 猜）
func TestConsumeLoop_SettleFailureLogged(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 10)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &testStrategy{err: errors.New("failedstore down")}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Logger:     logger,
	}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	ch <- FetchResult{Data: "msg-1"}

	deadline := time.Now().Add(3 * time.Second)
	for len(strategy.getMessages()) < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	assert.Contains(t, logBuf.String(), "failedstore down", "安置失败根因应记入日志")
	assert.Contains(t, logBuf.String(), "test-queue", "日志应带队列名")
}

// TestConsumeLoop_AckContextIndependent Ack 的 ctx 独立于循环生命周期：
// 处理完成的瞬间停机（OnMessage 内取消），Ack 仍拿到可用 ctx 完成清理——
// 否则优雅停机窗口内处理完成的消息必然重投一次。
func TestConsumeLoop_AckContextIndependent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	ch := make(chan FetchResult, 10)
	fetcher := &ackingFetcher{testFetcher: testFetcher{dynamic: ch}}

	// 策略：消息处理成功，完成的瞬间停机开始
	strategy := &cancelingStrategy{cancel: cancel, err: nil}

	cfg := LoopConfig{
		MQSystem:   "redis",
		QueueName:  "test-queue",
		EmptySleep: 10 * time.Millisecond,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
	}

	ch <- FetchResult{Data: "msg-1"}

	done := make(chan struct{})
	go func() {
		ConsumeLoop(ctx, cfg, fetcher, strategy)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("ConsumeLoop should exit after context cancel")
	}

	assert.Equal(t, 1, fetcher.getAckCalls(), "处理完成的消息应收到 Ack")
	for _, e := range fetcher.getAckCtxErrs() {
		assert.NoError(t, e, "Ack 收到的 ctx 不得已取消（独立生命周期）")
	}
}

// panicStrategy OnMessage 必 panic 的测试策略（毒消息形态）。
type panicStrategy struct {
	calls atomic.Int32
}

func (s *panicStrategy) OnMessage(_ context.Context, _ string, _ []byte) error {
	s.calls.Add(1)
	panic("poison")
}

func TestConsumeLoop_HandlerPanicMarksSpanAndRethrows(t *testing.T) {
	t.Cleanup(logutil.ResetEmitForTest) // 限频键跨轮抑制防护（count=2 幂等）

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 10)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &panicStrategy{}

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	cfg := LoopConfig{
		MQSystem:  "redis",
		QueueName: "panic-queue",
		Tracer:    tp.Tracer("test"),
		Logger:    logger,
	}

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		ch <- FetchResult{Data: `{"msg":"poison"}`}
		ConsumeLoop(ctx, cfg, fetcher, strategy)
	}()

	assert.Equal(t, "poison", recovered, "消息级 panic 应原值上抛给外层自愈循环")
	assert.Equal(t, int32(1), strategy.calls.Load(), "应恰好处理一次")

	var span sdktrace.ReadOnlySpan
	for _, s := range recorder.Ended() {
		if s.Name() == "panic-queue consume" {
			span = s
		}
	}
	require.NotNil(t, span, "消息 span 应存在")
	assert.Equal(t, codes.Error, span.Status().Code, "panic 消息的 span 状态应为 Error")
	assert.NotEmpty(t, span.Events(), "panic 应经 RecordError 落 error 事件")

	out := buf.String()
	assert.Contains(t, out, "mq consume handler panic", "应落 panic 日志")
	assert.Contains(t, out, "stack", "panic 日志应含堆栈")
}

// TestConsumeLoop_HandlerPanicSingleExceptionEvent 钉死 panic 路径 span 的
// exception 事件恰一条：消息级 span 的 End 是 recover 消化后、re-panic 前的
// 普通调用，otel sdk v1.47 End() 内置的 panic 记录不触发，手动 RecordError
// 是唯一 exception 事件。若 End 被改为 defer 调用且 re-panic（panic 展开
// 中执行），sdk 会自动再记一条——本测试红即双计形态回归。
func TestConsumeLoop_HandlerPanicSingleExceptionEvent(t *testing.T) {
	t.Cleanup(logutil.ResetEmitForTest) // 限频键跨轮抑制防护（count=2 幂等）

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan FetchResult, 10)
	fetcher := &testFetcher{dynamic: ch}
	strategy := &panicStrategy{}
	cfg := LoopConfig{
		MQSystem:  "redis",
		QueueName: "panic-queue",
		Tracer:    tp.Tracer("test"),
		Logger:    slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
	}

	func() {
		defer func() { _ = recover() }()
		ch <- FetchResult{Data: `{"msg":"poison"}`}
		ConsumeLoop(ctx, cfg, fetcher, strategy)
	}()

	var span sdktrace.ReadOnlySpan
	for _, s := range recorder.Ended() {
		if s.Name() == "panic-queue consume" {
			span = s
		}
	}
	require.NotNil(t, span, "消息 span 应存在")

	excCount := 0
	excMessage := ""
	for _, ev := range span.Events() {
		if ev.Name != "exception" {
			continue
		}
		excCount++
		for _, kv := range ev.Attributes {
			if string(kv.Key) == "exception.message" {
				excMessage = kv.Value.AsString()
			}
		}
	}
	assert.Equal(t, 1, excCount,
		"panic 路径 exception 事件应恰一条：恰一条=无双计；两条=End 在 panic 展开中被 defer 调用触发了 sdk 内置记录")
	assert.Equal(t, "panic: poison", excMessage,
		"唯一 exception 事件应是手动 RecordError 落的 panic 值")
}
