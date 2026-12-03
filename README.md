# gomooth/mq

gomooth MQ 家族根仓：统一消息接口（`IProducer` / `IConsumeServer` / `Message` /
`RegisterOption` 等）与四驱动仓共享的内核（`types` / `consume` / `retry` /
`engine` / `metrics` / `traceutil` / `logutil` / `attempt_tracker`）。

## 驱动仓

| 驱动仓 | 传输 |
|---|---|
| [mq-redis](../mq-redis) | Redis（LMOVE backup 协议） |
| [mq-kafka](../mq-kafka) | Kafka（sarama 消费组） |
| [mq-rabbit](../mq-rabbit) | RabbitMQ（amqp091-go） |
| [mq-httpsqs](../mq-httpsqs) | HTTPSQS（HTTP 简单队列服务） |

## 投递语义不变式

**消息消费完成 = handler 处理成功，或重试耗尽且已安置（经
`FailedHandlerFunc` 落库 / `DeadLetterHandler` 死信安置）。**

在此之前的任何时刻消息都不算消费完成，引擎须保证其可重投；在此之后引擎
才算消费完成并清理自身状态。全家族统一 **at-least-once** 投递语义，消费方
handler 必须幂等。不做 exactly-once 承诺（kafka 亦无）。

各引擎用自身传输的原生机制实现这句话，不是互相复制实现形态：redis 的
backup 协议、rabbit 的 ack 机制、kafka 的 offset commit。

## 引擎语义对照

| 引擎 | 投递保证 | 重试缺省 | trace 方案 | 已知限制 |
|---|---|---|---|---|
| redis | at-least-once：消息原子转入 backup 后投递，消费完成后 `LREM` 移除；停机/安置失败时消息保留 backup（非破坏性轮转重投，头部消息持续安置失败会阻塞后续——按序取舍） | 3 | JSON payload 注入（`traceutil`） | 单实例视角；多实例同队列消费需 backup 租约/可见性超时（未实现，等首个多实例部署触发） |
| rabbit | 崩溃即丢：当前 autoAck=true，消息出队即确认（at-most-once on crash）；处理失败走同步重试 + 失败回调落库闭环 | 0 | 无 | manual-ack + QoS 对齐改造中，本表将随发版更新 |
| kafka | at-least-once：消费组 offset commit（MemoryRetryStore 下水位线延迟提交） | 0 | record headers | 异步重试用 Redis 持久化存储时，Redis 属额外基础设施依赖，客户端由调用方构造注入 |
| httpsqs | 拉取即出队：Get 是破坏性读取，协议无原子备份能力（at-most-once on crash） | 3 | JSON payload 注入（`traceutil`） | 如需崩溃不丢的保证，选 redis / kafka |

## 消费完成钩子（驱动实现方）

`consume.Acker`：实现该可选接口的 `Fetcher` 会在消费完成后收到
`Ack(ctx, data)` 通知，用于清理备份队列等收尾（redis 引擎即此用法）。
`retry.SyncStrategy` / `retry.RequeueStrategy` 的 `OnMessage` 返回
`nil` 表示消费完成、非 nil 表示未完成（上下文取消或安置失败）——驱动
包装层应透传该判定，不要吞错。

## 版本与发版面

- 根包 `mq` re-export 统一接口；`types/consume/retry/...` 平铺包是四驱动仓
  共享的公开契约面：接口变更需根仓发版、驱动仓升级引用。
- 各驱动仓独立发版，依赖经 go.mod 指向根仓 tag。
