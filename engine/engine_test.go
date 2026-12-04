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

	// 再观察一段时间：calls 不得涨到 2
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, int32(1), calls.Load(), "停机后不得再重启（退避窗口内退出）")
	b.WG.Wait()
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
