package logutil

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestShouldEmit(t *testing.T) {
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
