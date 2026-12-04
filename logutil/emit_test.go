package logutil

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestShouldEmit(t *testing.T) {
	t.Cleanup(ResetEmitForTest) // count=2 复跑幂等（跨轮键状态复位）
	const key = "test-emit-key"
	const step = 3

	assert.True(t, ShouldEmit(key, step), "首条即报")
	assert.False(t, ShouldEmit(key, step), "第 2 条不报")
	assert.False(t, ShouldEmit(key, step), "第 3 条不报")
	assert.True(t, ShouldEmit(key, step), "第 4 条（步长后首条）再报")
}

func TestShouldEmit_StepOneAlways(t *testing.T) {
	for i := 0; i < 3; i++ {
		assert.True(t, ShouldEmit("test-emit-always", 1), "step<=1 恒放行")
	}
}

func TestShouldEmit_KeysIndependent(t *testing.T) {
	ShouldEmit("test-emit-a", 256)
	assert.True(t, ShouldEmit("test-emit-b", 256), "不同 key 计数独立")
}

func TestShouldEmit_WindowResetResumesReporting(t *testing.T) {
	const key = "test-emit-window"
	const step = 3

	orig := emitResetWindow
	emitResetWindow = 50 * time.Millisecond
	t.Cleanup(func() { emitResetWindow = orig })

	assert.True(t, ShouldEmit(key, step), "首条即报")
	assert.False(t, ShouldEmit(key, step), "窗口内第 2 条不报")

	// 窗口过期：计数归零、下次必报（稀疏 panic 不因历史计数静默）
	time.Sleep(80 * time.Millisecond)
	assert.True(t, ShouldEmit(key, step), "窗口外首条应重报")
}
