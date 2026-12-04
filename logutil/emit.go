package logutil

import (
	"sync"
	"sync/atomic"
)

// emitCounts 包级 per-key 限频计数（进程生命周期内累加；重启归零可接受——
// 限频只影响日志抽样密度，不影响事件本身）。
var emitCounts sync.Map

// ShouldEmit 按步长限频：对同一 key 的调用计数，第 n 次在 n%step==1 时
// 返回 true（首条即报、此后每 step 条再报一条）。用途：毒消息反复触发
// 同键错误日志时防刷屏（engine 侧 SafeGoRestart 退避压频率，此处压条数，
// 两层互补）。step<=1 恒放行（限频关闭语义）。
func ShouldEmit(key string, step int64) bool {
	if step <= 1 {
		return true
	}
	v, _ := emitCounts.LoadOrStore(key, &atomic.Int64{})
	n := v.(*atomic.Int64).Add(1)
	return n%step == 1
}
