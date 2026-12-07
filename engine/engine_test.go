package engine

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestBase_HealthCheck(t *testing.T) {
	b := &Base{}
	b.State.Store(Running)
	assert.NoError(t, b.HealthCheck(context.Background()))

	b.State.Store(Idle)
	assert.Error(t, b.HealthCheck(context.Background()))
}

func TestBase_TryStart(t *testing.T) {
	b := &Base{}
	assert.True(t, b.TryStart())
	assert.Equal(t, int32(Running), b.State.Load())
	assert.False(t, b.TryStart()) // already running
}

func TestBase_RequestShutdown(t *testing.T) {
	b := &Base{}
	b.State.Store(Running)
	assert.True(t, b.RequestShutdown())
	assert.Equal(t, int32(ShuttingDown), b.State.Load())

	b2 := &Base{}
	assert.False(t, b2.RequestShutdown()) // not running
}

func TestBase_SafeGo_PanicRecovery(t *testing.T) {
	b := &Base{}
	var panicked atomic.Bool
	b.SafeGo("test", func() {
		panic("boom")
	}, func(r any) {
		panicked.Store(true)
	})
	assert.Eventually(t, func() bool { return panicked.Load() }, time.Second, 10*time.Millisecond)
}

func TestBase_SafeGo_NoPanic(t *testing.T) {
	b := &Base{}
	var executed atomic.Bool
	b.SafeGo("test", func() {
		executed.Store(true)
	}, nil)
	assert.Eventually(t, func() bool { return executed.Load() }, time.Second, 10*time.Millisecond)
}

// TestBase_SafeGo_PanicWithBasePanicHandler 测试 panicHandler 为 nil 时回退到 Base.PanicHandler
func TestBase_SafeGo_PanicWithBasePanicHandler(t *testing.T) {
	var panicked atomic.Bool
	b := &Base{
		PanicHandler: func(r any) {
			panicked.Store(true)
		},
	}
	b.SafeGo("test", func() {
		panic("boom")
	}, nil) // panicHandler 为 nil，应回退到 b.PanicHandler
	assert.Eventually(t, func() bool { return panicked.Load() }, time.Second, 10*time.Millisecond)
}

// TestBase_SafeGo_PanicWithLogger 测试 Logger 不为 nil 时记录日志
func TestBase_SafeGo_PanicWithLogger(t *testing.T) {
	var buf bytes.Buffer
	b := &Base{
		Logger: slog.New(slog.NewTextHandler(&buf, nil)),
	}
	var panicked atomic.Bool
	b.SafeGo("test", func() {
		panic("boom")
	}, func(r any) {
		panicked.Store(true)
	})
	assert.Eventually(t, func() bool { return panicked.Load() }, time.Second, 10*time.Millisecond)
	assert.Contains(t, buf.String(), "goroutine panic recovered")
}

func TestBase_SafeGoRestart_RestartsAfterPanic(t *testing.T) {
	orig := restartBackoffBase
	restartBackoffBase = time.Millisecond
	t.Cleanup(func() { restartBackoffBase = orig })

	var buf bytes.Buffer
	b := &Base{Logger: slog.New(slog.NewTextHandler(&buf, nil))}

	var calls atomic.Int32
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.SafeGoRestart(ctx, "test-restart", func() {
		if calls.Add(1) < 3 {
			panic("boom")
		}
		// 第三次正常返回 = 自愈成功终态
		close(done)
	}, nil)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("等待自愈超时")
	}
	b.WG.Wait()

	assert.Equal(t, int32(3), calls.Load(), "panic 后应重启直至正常返回")
	assert.Contains(t, buf.String(), "restarting", "重启事件应有日志")
}

func TestBase_SafeGoRestart_NoRestartOnNormalReturn(t *testing.T) {
	b := &Base{}

	var calls atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.SafeGoRestart(ctx, "test-normal", func() {
		calls.Add(1)
	}, nil)

	b.WG.Wait()
	assert.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), calls.Load(), "正常返回后不应重启")
}

func TestBase_SafeGoRestart_NoRestartAfterShutdown(t *testing.T) {
	orig := restartBackoffBase
	restartBackoffBase = 10 * time.Second // 退避窗口拉长
	t.Cleanup(func() { restartBackoffBase = orig })

	b := &Base{}
	var calls atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b.SafeGoRestart(ctx, "test-shutdown", func() {
		calls.Add(1)
		panic("boom")
	}, nil)

	// 等首轮 panic 被 recover（重启进入退避等待）
	assert.Eventually(t, func() bool { return calls.Load() == 1 }, 2*time.Second, 10*time.Millisecond)

	// 退避等待窗口内停机——重启不得发生
	cancel()

	waitDone := make(chan struct{})
	go func() {
		b.WG.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(10 * time.Second):
		t.Fatal("cancel 后 Wait 应有界返回（退避窗内经 ctx.Done 即时退出）")
	}
	assert.Equal(t, int32(1), calls.Load(), "停机后不得再重启（退避窗口内退出）")
}

func TestGoRestart_RestartsAfterPanic(t *testing.T) {
	orig := restartBackoffBase
	restartBackoffBase = time.Millisecond
	t.Cleanup(func() { restartBackoffBase = orig })

	var calls atomic.Int32
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup
	GoRestart(ctx, &wg, nil, "test-go-restart", func() {
		if calls.Add(1) < 2 {
			panic("boom")
		}
		close(done)
	}, nil, nil)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("等待自愈超时")
	}
	wg.Wait()
	assert.Equal(t, int32(2), calls.Load(), "panic 后应重启直至正常返回")
}

// TestGoRestart_PanicLoopShutdownConcurrent 持续 panic 循环 + 并发
// cancel-then-Wait：旧每轮计账下 Wait 零观察写与下一轮从零加在退避边界
// 无 happens-before（-race 探针成对触发）；全生命期计账下干净有界退出。
func TestGoRestart_PanicLoopShutdownConcurrent(t *testing.T) {
	orig := restartBackoffBase
	restartBackoffBase = time.Millisecond
	t.Cleanup(func() { restartBackoffBase = orig })

	var wg sync.WaitGroup
	var calls atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	GoRestart(ctx, &wg, nil, "test-panic-loop", func() {
		calls.Add(1)
		panic("boom")
	}, nil, nil)

	// 持续 panic 循环滚动若干轮，制造重启边界窗口
	time.Sleep(50 * time.Millisecond)
	n := calls.Load()

	cancel() // 契约停机形态：cancel-then-Wait
	waitDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
	case <-time.After(10 * time.Second):
		t.Fatal("cancel 后 Wait 未有界返回")
	}

	// 停机后新开轮有界：边界轮 ≤1（cancel 落在开轮瞬间至多再跑一轮）
	time.Sleep(100 * time.Millisecond)
	assert.LessOrEqual(t, calls.Load(), n+1, "停机后新开轮应有界（≤1）")
}

// TestGoRestart_WaitBlocksDuringPanicLoopUntilCancel panic 循环在途、
// 未 cancel 时 Wait 不得提前放行——旧计账在退避间隙计数为 0，Wait 立即
// 返回（use-after-close 洞）；全生命期计账下必须等到终退。
func TestGoRestart_WaitBlocksDuringPanicLoopUntilCancel(t *testing.T) {
	orig := restartBackoffBase
	restartBackoffBase = time.Millisecond
	t.Cleanup(func() { restartBackoffBase = orig })

	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	GoRestart(ctx, &wg, nil, "test-wait-blocks", func() {
		panic("boom")
	}, nil, nil)

	waitDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitDone)
	}()
	select {
	case <-waitDone:
		t.Fatal("panic 循环在途时 Wait 不得提前放行")
	case <-time.After(300 * time.Millisecond):
	}
	cancel()
	select {
	case <-waitDone:
	case <-time.After(10 * time.Second):
		t.Fatal("cancel 后 Wait 未返回")
	}
}
