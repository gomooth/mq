// Package mq 是 gomooth MQ 家族的根包：统一消息接口（IProducer/
// IConsumeServer/Message/RegisterOption 等）与 re-export 面，消费方
// （模板与服务）只应 import 本包与各驱动仓（mq-kafka/mq-redis/
// mq-httpsqs/mq-rabbit）。
//
// 本仓其余平铺包（types/attempt_tracker/consume/engine/retry/metrics/
// traceutil/logutil）为四驱动仓共享的内核，自 pkg/mq/internal 公开化
// 而来（五仓结构下 internal 对独立驱动仓不可见）——它们是 gomooth
// 组织内的公开契约面：接口变更需根仓发版、驱动仓升级引用。
package mq
