package logutil

import (
	"sync"
	"sync/atomic"
	"time"
)

// emitResetWindow 限频计数的重置窗口（包级变量供测试缩短注入）：同一 key
// 距上次触发超过该窗口则计数归零——稀疏 panic（偶发、间隔长）每次都报，
// 密集毒消息（退避 1s 级回流）仍按步长抽样。
var emitResetWindow = time.Minute

// emitState 单 key 的限频计数状态。
type emitState struct {
	count    atomic.Int64
	lastEmit atomic.Int64 // unixnano；0 = 尚未触发过
}

var emitStates sync.Map

// ShouldEmit 按步长限频：对同一 key 的调用计数，第 n 次在 n%step==1 时
// 返回 true（首条即报、此后每 step 条再报一条）；距上次触发超过
// emitResetWindow 时计数先归零（稀疏形态重报）。用途：毒消息反复触发
// 同键错误日志时防刷屏（engine 侧退避压频率，此处压条数，两层互补）。
// step<=1 恒放行（限频关闭语义）。计数归零与自增间的竞态可容忍——
// 限频是抽样近似，不要求精确。
func ShouldEmit(key string, step int64) bool {
	if step <= 1 {
		return true
	}
	v, _ := emitStates.LoadOrStore(key, &emitState{})
	st := v.(*emitState)

	now := time.Now().UnixNano()
	if last := st.lastEmit.Load(); last != 0 && now-last > int64(emitResetWindow) {
		st.count.Store(0)
	}

	n := st.count.Add(1)
	if n%step == 1 {
		st.lastEmit.Store(now)
		return true
	}
	return false
}

// ResetEmitForTest 复位限频状态（测试专用：count=2 复跑幂等——同键跨轮
// 抑制会让断言日志输出的用例在第二轮静默红）。
func ResetEmitForTest() {
	emitStates = sync.Map{}
}
