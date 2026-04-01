# MsgCenter Postman 回归测试文档

## 1. 测试目标

本文用于回归本次改造后的消息中心，重点覆盖：

- 模板 CRUD
- 普通消息发送
- 定时消息发送
- 消息记录查询
- DLT 查询与回放
- 模板缓存失效
- 监控端点暴露

说明：

- 本次改动是按问题拆在不同 Git 分支上的，所以回归也需要按分支执行。
- `CooperativeStickyAssignor` 和 `MysqlMsgConsumer` 非阻塞调度这两项，无法只靠 Postman 完整证明，需要补日志/配置检查。

## 2. 分支与测试范围

| 分支 | 主要验证点 |
| --- | --- |
| `fix/retry-idempotency-and-dlt` | 幂等、重试、DLT、DLT 回放、普通发送、定时发送 |
| `fix/template-cache-invalidation` | 模板更新/删除后的缓存失效 |
| `feat/basic-message-metrics` | `/actuator/health`、`/actuator/metrics`、`/actuator/prometheus` |
| `fix/mysql-consumer-nonblocking-leader-check` | MySQL 消费调度不再阻塞，需补日志观察 |
| `chore/cooperative-rebalance-config` | rebalance 开关、启动日志、自检项 |

建议执行顺序：

1. `fix/retry-idempotency-and-dlt`
2. `fix/template-cache-invalidation`
3. `feat/basic-message-metrics`
4. `fix/mysql-consumer-nonblocking-leader-check`
5. `chore/cooperative-rebalance-config`

## 3. 前置条件

### 3.1 基础依赖

- MySQL 已启动，库为 `bitstorm-svr`
- Redis 已启动
- Kafka 已启动
- 应用配置与 [application.yml](/Users/Tom/IdeaProjects/bitstorm-java-project-main%20250704/bitstorm-svr-msgcenter/src/main/resources/application.yml) 一致
- 服务启动端口：`8082`

### 3.2 启动命令

在项目根目录执行：

```bash
/Users/Tom/.trae-cn/tools/maven/latest/bin/mvn -pl bitstorm-svr-msgcenter -am spring-boot:run
```

### 3.3 Postman 环境变量

建议建立一个环境，至少包含：

- `baseUrl` = `http://localhost:8082`
- `templateId`
- `msgId`
- `dltMsgId`
- `futureTs`

### 3.4 通用断言

除明确写“预期失败”的用例外，HTTP 层都应满足：

- Status Code = `200`
- 响应体 `code = 0`

本项目统一响应体格式：

```json
{
  "code": 0,
  "message": null,
  "datetime": "2026-03-24T01:00:00",
  "data": {}
}
```

## 4. 基础测试数据

### 4.1 常量值

- 渠道：`1=Email`，`2=SMS`，`3=Lark`
- 模板状态：`1=Pending`，`2=Normal`
- 优先级：`1=low`，`2=middle`，`3=high`，`4=retry`
- 消息状态：`1=Pending`，`2=Processiong`，`3=Succeed`，`4=Failed`

### 4.2 推荐模板请求体

`POST {{baseUrl}}/msg/create_template`

```json
{
  "name": "postman-regression-template",
  "signName": "postman",
  "sourceId": "postman-source",
  "channel": 1,
  "subject": "回归测试主题",
  "content": "您好，${name}，这是一条回归测试消息。",
  "status": 1
}
```

### 4.3 推荐发送请求体

`POST {{baseUrl}}/msg/send_msg`

```json
{
  "to": "valid@example.com",
  "subject": "回归测试消息",
  "priority": 3,
  "templateId": "{{templateId}}",
  "templateData": {
    "name": "Tom"
  }
}
```

## 5. Postman 用例

### 用例 1: 创建模板

分支：

- `fix/retry-idempotency-and-dlt`
- `fix/template-cache-invalidation`

请求：

- `POST {{baseUrl}}/msg/create_template`

断言：

- `code = 0`
- `data` 为非空字符串

建议在 Tests 中保存 `templateId`：

```javascript
const json = pm.response.json();
pm.environment.set("templateId", json.data);
```

### 用例 2: 查询模板

请求：

- `GET {{baseUrl}}/msg/get_template?templateId={{templateId}}`

断言：

- `code = 0`
- `data.templateId = {{templateId}}`
- `data.status = 1`

### 用例 3: 激活模板

说明：

- 新建模板默认是 `Pending`，不激活不能发送。

请求：

- `POST {{baseUrl}}/msg/update_template`

```json
{
  "templateId": "{{templateId}}",
  "name": "postman-regression-template",
  "signName": "postman",
  "sourceId": "postman-source",
  "channel": 1,
  "subject": "回归测试主题-v2",
  "content": "您好，${name}，这是一条回归测试消息-v2。",
  "status": 2
}
```

断言：

- `code = 0`

### 用例 4: 再次查询模板，确认已变更

请求：

- `GET {{baseUrl}}/msg/get_template?templateId={{templateId}}`

断言：

- `data.status = 2`
- `data.subject = 回归测试主题-v2`

### 用例 5: 模板缓存失效验证

分支：

- `fix/template-cache-invalidation`

步骤：

1. 先执行“用例 4”，确认缓存里已经有模板
2. 再次调用 `update_template`，把 `subject` 改成 `回归测试主题-v3`
3. 立即调用 `get_template`

断言：

- 立即读取到 `subject = 回归测试主题-v3`
- 不是旧值 `v2`

说明：

- 这个用例的核心是“更新后立刻查”，不是等缓存过期后再查。

### 用例 6: 普通消息发送

分支：

- `fix/retry-idempotency-and-dlt`

请求：

- `POST {{baseUrl}}/msg/send_msg`

```json
{
  "to": "valid@example.com",
  "subject": "立即发送回归",
  "priority": 3,
  "templateId": "{{templateId}}",
  "templateData": {
    "name": "Tom"
  }
}
```

断言：

- `code = 0`
- `data` 为非空字符串

建议在 Tests 中保存 `msgId`：

```javascript
const json = pm.response.json();
pm.environment.set("msgId", json.data);
```

### 用例 7: 查询消息记录

请求：

- `GET {{baseUrl}}/msg/get_msg_record?msgId={{msgId}}`

断言：

- `code = 0`
- `data.msgId = {{msgId}}`
- `data.status` 最终应落到 `3` 或 `4`

说明：

- 发送是异步链路，第一次查到 `Pending` 是正常的。
- 建议每 2 秒查一次，最多等 30 秒。

### 用例 8: 定时消息发送

分支：

- `fix/retry-idempotency-and-dlt`

先设置未来时间戳，例如当前时间 + 60 秒，保存到 `futureTs`。

请求：

- `POST {{baseUrl}}/msg/send_msg`

```json
{
  "to": "valid@example.com",
  "subject": "定时发送回归",
  "priority": 2,
  "templateId": "{{templateId}}",
  "templateData": {
    "name": "TimerUser"
  },
  "sendTimestamp": {{futureTs}}
}
```

断言：

- `code = 0`
- 返回 `msgId`

后续检查：

1. 到点前查询 `get_msg_record`，允许仍是 `Pending`
2. 到点后持续查询，状态应进入最终态

### 用例 9: DLT 生成

分支：

- `fix/retry-idempotency-and-dlt`

目的：

- 验证 `INVALID_RECIPIENT` 不走业务重试，直接进入 DLT

请求：

- `POST {{baseUrl}}/msg/send_msg`

```json
{
  "to": "not-an-email-address",
  "subject": "死信回归",
  "priority": 3,
  "templateId": "{{templateId}}",
  "templateData": {
    "name": "BadUser"
  }
}
```

断言：

- `send_msg` 本身返回 `code = 0`
- 轮询 `get_msg_record` 后，最终 `status = 4`

说明：

- 这是异步失败，HTTP 不会直接报错。

### 用例 10: 查询 DLT 列表

分支：

- `fix/retry-idempotency-and-dlt`

请求：

- `GET {{baseUrl}}/msg/list_dlt_records?limit=20`

断言：

- `code = 0`
- `data` 为数组
- 数组中存在刚才失败消息对应的 `request.msgID`

拿到目标消息后，把 `request.msgID` 保存成 `dltMsgId`。

### 用例 11: 查询单条 DLT 详情

分支：

- `fix/retry-idempotency-and-dlt`

请求：

- `GET {{baseUrl}}/msg/get_dlt_record?msgId={{dltMsgId}}`

断言：

- `code = 0`
- `data.request.msgID = {{dltMsgId}}`
- `data.failureType = INVALID_RECIPIENT`
- `data.retryCount = 0`

### 用例 12: 回放 DLT

分支：

- `fix/retry-idempotency-and-dlt`

请求：

- `POST {{baseUrl}}/msg/replay_dlt`

```json
{
  "msgId": "{{dltMsgId}}",
  "immediate": true
}
```

断言：

- `code = 0`
- 返回体里 `data.request.msgID = {{dltMsgId}}`

后续检查：

1. 再次调用 `get_dlt_record`
2. 确认回放计数或回放时间被更新

说明：

- 如果原始请求还是非法邮箱，回放后它大概率会再次失败并重新进入 DLT，这是正常现象。
- 这个用例验证的是“回放链路可用”，不是“回放后一定成功”。

### 用例 13: 监控健康检查

分支：

- `feat/basic-message-metrics`

请求：

- `GET {{baseUrl}}/actuator/health`

断言：

- HTTP `200`
- 响应体包含 `status`

### 用例 14: 指标列表

分支：

- `feat/basic-message-metrics`

请求：

- `GET {{baseUrl}}/actuator/metrics`

断言：

- HTTP `200`
- 响应体包含 `names`

### 用例 15: Prometheus 指标暴露

分支：

- `feat/basic-message-metrics`

请求：

- `GET {{baseUrl}}/actuator/prometheus`

断言：

- HTTP `200`
- 文本中至少包含以下任一指标名：
  - `msgcenter_push_total`
  - `msgcenter_rate_limit_total`
  - `msgcenter_failure_dispatch_total`
  - `msgcenter_queue_backlog`

建议顺序：

1. 先调几次 `send_msg`
2. 再访问 `prometheus`
3. 确认指标值发生变化

## 6. Postman 无法单独证明的补充检查

### 6.1 `fix/mysql-consumer-nonblocking-leader-check`

Postman 能力边界：

- 只能间接看到接口还能正常返回
- 无法直接证明调度线程没有被 `sleep` 阻塞

补充检查方法：

1. 启动两个实例或模拟备用节点
2. 观察应用日志
3. 确认备用节点不会每次调度都卡住 10 秒
4. 确认日志表现为“快速返回，间隔重试抢锁”

### 6.2 `chore/cooperative-rebalance-config`

Postman 能力边界：

- 不能直接验证 rebalance 协议切换效果

补充检查方法：

1. 启动服务，确认日志打印出 cooperative rebalance 开关状态
2. 默认配置下应看到“disabled”提示
3. 将下面几个配置显式打开后重启服务：

```yaml
send-msg-conf:
  kafka-cooperative-rebalance-enabled: true
  kafka-static-membership-enabled: true
  kafka-group-instance-id: msgcenter-1
```

4. 确认启动日志提示：
   - 已启用 cooperative rebalance
   - 若未提供 `group.instance.id`，会打印告警
5. 真正上线前还要确认 Kafka Broker 版本 `>= 2.4`

## 7. 建议的回归结论模板

你跑完后可以按下面模板记录：

```text
分支：
测试时间：
测试人：

通过用例：
- 用例 1
- 用例 2

失败用例：
- 用例 X：现象

阻塞项：
- 例如 SMTP 账号不可用，无法验证成功发送

结论：
- 通过 / 不通过 / 有条件通过
```

## 8. 备注

- 这份文档按“分支独立回归”来写，因为当前这些改动还没有合并成一个最终分支。
- 如果后面你要我把这些分支合并成一个联调分支，我可以再给你补一版“单分支总回归文档”和 Postman Collection 导入模板。
