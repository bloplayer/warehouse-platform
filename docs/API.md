# 接口与执行协议

浏览器只访问 Spring Boot 的同源 `/api`。读取 `GET /api/auth/csrf` 获得 `headerName` 和 `token`，写请求同时带该头和会话 Cookie。登录后的身份从服务端安全上下文获取。错误对象为 `{code,message,requestId}`，成功和失败响应均有 `X-Request-ID`。

| 入口 | 行为 |
| --- | --- |
| `GET/POST /api/auth/bootstrap` | 查询是否初始化，一次性创建管理员。写请求为 `{username,password,token}` |
| `POST /api/auth/login`、`POST /api/auth/logout`、`GET /api/auth/me` | 创建、取消或查询登录会话 |
| `GET/POST /api/admin/sources`、`PUT /api/admin/sources/{id}` | 管理采集配置。连接测试通过 `POST …/{id}/test`，元数据与预览通过 `GET …/{id}/tables?table=库表名` |
| `POST /api/admin/uploads` | multipart 字段 `file`，回传 `fileId` |
| `GET/POST /api/admin/models`、`PUT /api/admin/models/{id}` | 管理 Spark SQL 修订。版本通过 `GET …/{id}/versions` |
| `GET/POST /api/admin/jobs`、`PUT /api/admin/jobs/{id}` | 配置采集源、映射、增量游标、模型顺序、发布名称和周期 |
| `GET/POST /api/admin/jobs/{id}/runs` | 列出记录或运行任务。可传 `start`、`end` UTC 时间。运行详情及重试为 `GET /api/admin/runs/{id}`、`POST …/{id}/retry` |
| `GET /api/admin/datasets`、`GET …/{id}/versions`、`POST …/{id}/publish` | 查看或重新发布通过质量校验的版本，重发请求为 `{runId}` |
| `GET/POST /api/admin/metrics`、`PUT …/{id}`、`POST …/{id}/publish`、`GET …/{id}/versions` | 指标草稿、发布和历史 |
| `POST /api/admin/metrics/{id}/validate` | 指标对照检查。输入 `{query:{dimensions,filters,date_from,date_to,grain},expectedRows,referenceSql?}`。参考 SQL 通过逻辑名 `dataset` 读取同一发布快照，可使用普通聚合、字段比较与字段分组。提供参考 SQL 时两次查询都须匹配预期行值，响应中含 `result`、`referenceResult` 和 `matches` |
| `GET/POST /api/admin/users`、`PATCH …/{id}`、`GET/PUT …/{id}/grants` | 用户团队和授权。授权请求为 `{datasetIds:[1]}` |
| `GET/PUT /api/admin/model`、`POST …/test` | Java 统一管理连接配置。字段 `baseUrl,model,apiKey,timeoutMs,timezone` |
| `GET /api/admin/setup`、`GET /api/admin/audit` | 初始化进度及后台审计 |
| `GET/POST /api/sessions`、`GET/POST /api/sessions/{id}/turns` | 本人会话、历史和提问。提问为 `{question,submissionKey?}`，同一个提交键绑定同一文本 |
| `GET /api/turns/{id}`、`POST …/{id}/cancel`、`GET …/{id}/csv` | 轮询、取消及导出。三个操作均校验会话所有权，结果展示和导出同时核验当前数据集权限 |

## 问数调用

Java 持久化问数编号、本人会话、问题及截止时间。Java 通过服务密钥认证调用 FastAPI 的 `POST /internal/workflow`。载荷包含 `request_id, deadline, question, context, tool_token, model`。模型密钥只在内部模型请求中注入。服务之间不在等待 Python 时持有平台事务。

Python 用 `X-Service-Key` 及 `Authorization: Bearer <tool_token>` 调用 Java 的 `POST /internal/tools/metadata`、`/metrics`、`/query`。每次回调都携带同一 `request_id`。Java 校验绑定、到期和用户是否停用，数据读取再核对已发布定义及当前授权。工具请求身份不接受用户编号。详细字段对照见 [Python 契约](../ai-service/contract/README.md)。

Python 返回 `status,answer,clarification,result,steps,resolved_context`。Java 持久化公开阶段、追问上下文和来自 Java 查询工具的真实执行结果。SQL 中的动态日期、过滤值通过 JDBC 绑定，返回的 SQL 为实际语句模板。结构化 SQL 编译不接受来自模型的 SQL 文本。解析器递归验证受支持表达式的表、列和函数。在线账号只读，单轮最多 2 次查询尝试和 12 次工具调用，Python 总时间预算最多 43 秒（Compose 默认），Java 最终截止时间 46 秒。

运行状态包括 `QUEUED`、`RUNNING`、`SUCCESS`、`NO_DATA`、`CLARIFY`、`NO_PUBLISHED`、`MODEL_ERROR`、`QUERY_ERROR`、`TIMEOUT`、`DENIED`、`CANCELLED`。取消后此短期工具授权作废，Java 关闭 Python 请求并取消 JDBC 语句。浏览器断网后可重新登录查看该任务最终状态。

## 数仓调度调用

任务的 `additionalInputs` 数组可声明最多 19 个附加全量输入，每项包含 `sourceId`、`inputName`、`schema`、`primaryKey`，数据库输入还需 `table`。主输入可使用 `INCREMENTAL` 与 `cursor`。加工模型通过 `dependsOn` 引用输入视图，使用 `params` 提供 SQL 标量参数。数据源修订变化会阻止使用旧水位及旧配置重试。

每次编排将采集映射、SQL 版本、发布目标和时间窗口固化到 `/work/runs/{runId}/job.json`。数据库密码单独以 AES-GCM 密文保存，成功或失败后清理。Java 在无数据库事务状态下向 DolphinScheduler 提交运行编号。Spark 处理并写入按运行编号命名的物理表，以原子重命名提交 `result.json`。回执记录应用编号、质量、源截止时间、完成时间、物理表和字段。Java 在单个事务中切换发布版本并处理水位，显示当前可用版本。
