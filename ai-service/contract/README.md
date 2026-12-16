# Java 与 Python 内部接口

Python 监听容器端口 `8000`。Java 通过 `Authorization: Bearer <service-key>` 认证。服务密钥至少 32 字符。Python 通过 `Authorization: Bearer <tool-token>` 和 `X-Service-Key: <service-key>` 调用 Java。Java 签发短时、仅供当前请求使用的工具令牌，回调期间按当前权限验证它和 `request_id` 的绑定关系。

## Java 调用 Python

`GET /health` 返回 `{"status":"ok"}`。服务密钥缺失或太短时返回 HTTP 503。

`POST /internal/model/test` 使用下文 `model` 对象作为请求体。返回 `status`、`message` 和 `duration_ms`。模型探测使用实际 JSON 模式调用。模型或推理异常保留为 `MODEL_ERROR`，模型超时时返回 `TIMEOUT`，目标主机未获准返回 `DENIED`。

`POST /internal/workflow` 请求示例。

```json
{
  "request_id": "query-20261208-0001",
  "deadline": "2026-12-08T08:00:45Z",
  "question": "请查询上月的测试计数",
  "context": null,
  "tool_token": "<Java 签发的临时工具令牌>",
  "model": {
    "base_url": "https://model.example/v1",
    "model": "<模型名>",
    "api_key": "<模型凭据>",
    "timeout_ms": 15000,
    "timezone": "Asia/Shanghai"
  }
}
```

响应包含 `request_id`、`status`、`answer`、`clarification`、`result`、`error`、`steps` 和 `resolved_context`。`steps` 中每条包含 `node`、`status` 和 `duration_ms`。终态包括 `SUCCESS`、`NO_DATA`、`CLARIFY`、`NO_PUBLISHED`、`MODEL_ERROR`、`QUERY_ERROR`、`TIMEOUT` 和 `DENIED`。

Java 存储当前用户会话的 `resolved_context`。追问和澄清只传入同一会话上一轮的 `resolved_context`。这个对象包含 `question`、`pending_clarification`、`missing`、`source_id`、`metric_id`、`dimensions`、`filters`、`date_from`、`date_to` 和 `grain`。重新开始问数时，传入 `null`。

## Python 回调 Java

| 路径 | 请求体 | 响应体 |
| - | - | - |
| `POST /internal/tools/metadata` | `request_id` | `sources` 数组。每项包含 `id`、`name`、`dialect`、`tables` 和 `relations`。 |
| `POST /internal/tools/metrics` | `request_id` | `metrics` 数组。每项包含 `id`、`source_id`、`name`、`description`、`synonyms`、`dimensions`、`time_field`、`timezone`、`grain` 和 `unit`。 |
| `POST /internal/tools/query` | `request_id`、`source_id`、`metric_id`、`dimensions`、`filters`、`date_from`、`date_to`、`grain` | `status`、`columns`、`rows`、`row_count`、`truncated`、`sql`、`metric_notes`、`time_range`、`freshness`、`dataset_id`、`dataset_version`、`metric_id`、`metric_version`、`updated_at`、`error`、`error_code`、`repairable`。 |

所有对象 ID 采用十进制字符串，接收端也接受 JSON 整数。`filters` 中每项包含 `field`、`operator` 和 `value`。支持 `=`、`!=`、`>`、`>=`、`<`、`<=`、`IN`、`NOT_IN`、`IS_NULL`、`IS_NOT_NULL`。`date_to` 是排他右边界。`grain` 支持 `day`、`week`、`month`、`quarter`、`year` 和 `null`。回调拒绝未在约定中的结构，接到 401 或 403 时终止工作流。`columns` 的元素包含 `name`、`type`。`rows` 是二维数组，`row_count` 等于返回的行数。

Java 根据经过校验的指标计划编译、校验和执行只读 SQL。只在 Java 显式返回可修复的 `SYNTAX_ERROR` 或 `DIALECT_ERROR` 时允许重试一次。重试保留原有指标、筛选和时间语义。服务发送给模型的上下文包括用户问题、已授权指标定义、可用维度和上一轮条件。查询 SQL 和行值留在 Java 与 Python 服务之间，由 Python 用于生成可核验的结果说明。

## 本地验收

运行 `uv sync --locked` 后，在 `ai-service` 目录执行 `uv run --locked pytest -q`。测试使用真实 LangGraph、FastAPI、OpenAI SDK 和 HTTP 协议模拟传输，验证内部认证、公开模型协议路径、回调字段、权限拒绝、追问续接、时间、重试、超时和结果解释。

部署时通过环境配置 `WAREHOUSE_SERVICE_KEY`、`WAREHOUSE_JAVA_URL` 和 `WAREHOUSE_MODEL_ALLOWED_HOSTS`。模型允许列表采用逗号分隔的精确主机名，不能填写 URL。`WAREHOUSE_WORKFLOW_TIMEOUT_SECONDS` 默认 45，`WAREHOUSE_WORKFLOW_CONCURRENCY` 默认 8。实际模型和 Doris 的端到端验收通过平台的模型配置、数据集发布和问数入口进行。
