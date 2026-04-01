# MsgCenter TODO

这份清单基于当前代码实现整理，只保留“尚未完成且值得做”的事项，并按优先级排序。

## P0

- [x] 修复 `TimerMsgResendPollTask` 状态流转
  - 现状：第一次入队失败后会无条件再试一次，第二次是否真的成功没有被正确判断，最后仍可能把定时消息标成 `Succeed`。
  - 目标：只有真正成功写入 MQ/MySQL 后，才把 `t_msg_tmp_queue_timer.status` 更新为 `Succeed`；失败时要保留可恢复状态并记录日志/告警。
  - 状态：已在 `fix/timer-dispatch-reliability` 完成。

- [x] 给 `KafkaMsgConsumer.handleMqRetryAfterFailure` 和同类重试入口补齐 null 防御
  - 现状：`msgRecordMapper.getMsgById()` 为空会直接 NPE。
  - 目标：缺记录时明确分流为“补记录 / 记失败 / 告警”，不要直接异常中断。
  - 状态：已在 `fix/retry-idempotency-and-dlt` 完成，缺记录时直接转 DLT 并打日志。

- [x] 做真正的发送幂等保护
  - 现状：仅靠 `msg_record.msg_id` 唯一键不能阻止重复推送；重复消费时仍可能重复调用下游渠道。
  - 目标：在推送前增加原子状态抢占，只有拿到发送权的线程才能真正发送；已 `Succeed` 的消息直接跳过。
  - 状态：已在 `fix/retry-idempotency-and-dlt` 完成。

- [x] 重构失败重试策略
  - 目标：按失败原因分流，而不是所有异常都立刻重试。
  - 建议：
  - `RATE_LIMITED` / `TIMEOUT` / `TRANSIENT_ERROR`：指数退避重试（例如 30s / 60s / 120s / 240s / 480s）。
  - `INVALID_RECIPIENT` / `CONTENT_ERROR`：直接失败或进入 DLT，不做业务重试。
  - 保留原始优先级，不要所有失败消息一律降到 `retry` 低并发通道。
  - 状态：已在 `fix/retry-idempotency-and-dlt` 完成。

- [x] 增加 DLT（死信队列）和回放能力
  - 现状：超过最大重试次数后只改数据库状态，Kafka 中没有死信留存。
  - 目标：失败消息可告警、可查询、可回放。
  - 状态：已在 `fix/retry-idempotency-and-dlt` 完成，补齐了 `dlt-topic` 投递、Redis 索引、查询接口和回放接口。

- [x] 补上定时消息的写入一致性补偿
  - 现状：先写 DB，再写 Redis ZSET；若 ZSET 写失败，消息会静默滞留在 DB 的 `Pending`。
  - 目标：
  - 启动对账：应用启动后扫描 DB 中 `Pending` 的定时消息，补写缺失的时间点到 ZSET。
  - 周期对账：定时扫描未来时间窗口，发现 DB 有而 ZSET 没有的消息时补写。
  - 状态：已在 `fix/timer-dispatch-reliability` 完成。

- [x] 修复定时消息时间精度口径不一致
  - 现状：ZSET 写入是毫秒时间戳，但读取上界用了 `System.currentTimeMillis() / 1000`。
  - 目标：读写统一使用毫秒，避免到点判断失真。
  - 状态：已在 `fix/timer-dispatch-reliability` 完成。

- [x] 消除 `@Scheduled` 线程里的阻塞式 `sleep`
  - 现状：`TimerMsgConsumer` 和 `MysqlMsgConsumer` 在非 Leader 分支里直接 `Thread.sleep(...)`，会阻塞调度线程。
  - 目标：改为非阻塞的锁续约/重试机制，避免一次调度拖慢整条消费链。
  - 状态：`TimerMsgConsumer` 已在 `fix/timer-dispatch-reliability` 修复；`MysqlMsgConsumer` 已在 `fix/mysql-consumer-nonblocking-leader-check` 修复。

## P1

- [x] 模板缓存主动失效
  - 现状：更新/删除模板后未删除 Redis 缓存，只能等 TTL 自然过期。
  - 目标：`update/delete` 时同步删除模板缓存。
  - 状态：已在 `fix/template-cache-invalidation` 完成。

- [x] Kafka 生产者可靠性加固
  - 目标：
  - 应用侧：`acks=all`、合理 `retries`、必要时开启幂等发送。
  - 集群侧：确认 topic/broker 的 `min.insync.replicas` 配置满足可靠性要求。
  - 状态：应用侧已在 `chore/kafka-producer-reliability` 完成；集群侧 `min.insync.replicas` 仍需运维配置确认。

- [x] 接入监控与告警
  - 重点指标：
  - Kafka Consumer Lag
  - 定时消息积压量
  - 渠道发送成功率 / 失败率
  - 限流次数
  - 重试次数和 DLT 数量
  - 状态：已在 `feat/basic-message-metrics` 接入 Prometheus 暴露和应用内指标；真正的 Kafka Consumer Lag 仍需配套 exporter/Prometheus 抓取链路。

- [x] 细化 `MsgPushService` 异常模型
  - 目标：让 consumer 能按异常类型做正确分流，而不是只靠一个通用异常。
  - 建议异常类型：`RATE_LIMITED`、`TRANSIENT_ERROR`、`INVALID_RECIPIENT`、`CONTENT_ERROR`。
  - 状态：已在 `fix/retry-idempotency-and-dlt` 完成。

## P2

- [x] 统一命名规范
  - 现状：存在 `SendMsg`、`GetTemplateWithCache` 这类非 Java 小驼峰方法名。
  - 目标：统一为小驼峰，降低维护成本。
  - 状态：已在 `refactor/java-naming-conventions` 完成。

- [x] 评估 Kafka `CooperativeStickyAssignor`
  - 前提：Broker 版本和客户端版本满足要求。
  - 目标：降低 Rebalance 抖动，但这项优先级低于可靠性问题。
  - 状态：已在 `chore/cooperative-rebalance-config` 完成代码侧配置、灰度开关和启动告警；上线时需在确认 Broker 兼容后显式开启，并采用全量切换或 Blue-Green。

## 备注

- 限流链路已调整到“真实发送前”执行，不再作为当前 TODO。
- 全局配额 key 和毫秒 TTL 已修正，不再作为当前 TODO。
- 消息队列表 `send_timestamp` 透传已补齐；部署前仍需执行对应 SQL 迁移脚本。
