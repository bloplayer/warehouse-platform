# 智能问答数仓平台

管理员配置数据源、Spark 加工和指标。平台将通过质量检查的 ADS 快照发布到 Doris。业务用户有数据集权限后，可以通过中文会话查询指标、查看执行证据和下载结果。

## 组件与运行环境

| 组件 | 运行版本 |
| --- | --- |
| 前端 | Node.js 24.23.0、Nginx 1.28.3、pnpm 11.25.0、Vue 3、TypeScript 5.8、Vite 6、Element Plus 2、ECharts 5。镜像使用摘要锁定，包的精确依赖见 `frontend/pnpm-lock.yaml` |
| Java API | Java 17、Spring Boot 3.5.16、MyBatis Starter 3.0.5、Flyway 11、JSQLParser 4.9、Maven 3.9.11。依赖见 `backend/pom.xml` |
| Python | Python 3.12.16，FastAPI、LangGraph、Pydantic 和 OpenAI SDK。镜像使用摘要锁定，包的精确版本见 `ai-service/uv.lock` |
| 数仓作业 | Spark 3.5.8、Scala 2.12.18（使用 2.12 二进制分发包）、Java 17、Spark Doris Connector 26.1.0（`spark-3.5` 产物） |
| 服务 | Doris FE/BE 3.0.8、DolphinScheduler 3.2.2、平台 MySQL 8.4.8 |
| 测试源 | MySQL 8.4.8、PostgreSQL 16.13；本地额外兼容性测试使用 MySQL 8.0.34 和 PostgreSQL 16.16 |

Docker Compose v2.20+ 支持本仓库使用的 `include`。使用 Linux x86-64 Docker Engine、支持 AVX2 的 CPU，建议 8 核、至少 16 GiB 可用内存及 40 GiB 可用磁盘空间。Docker Desktop 请给 Linux VM 分配相应资源。Doris BE 可能需要在 Linux 宿主机设置 `vm.max_map_count=2000000` 并检查文件句柄限制。部署为单 FE、单 BE、单调度工作进程的起步拓扑。Spark 通过 DolphinScheduler 的 Shell 任务执行真实 `spark-submit`，默认使用容器内 `local[2]`，可通过 `WAREHOUSE_SPARK_THREADS` 和 `WAREHOUSE_SPARK_DRIVER_MEMORY` 调整。

Spark 3.5.8 支持 Java 17，并默认发行 Scala 2.12 包。Doris Connector 的 Spark 3.5 构件对应 Scala 2.12。DolphinScheduler 内部运行时使用其镜像自带 Java，Spark 启动脚本显式切换到分离的 Java 17。 [Spark 3.5.8 文档](https://archive.apache.org/dist/spark/docs/3.5.8/) · [Doris Connector 兼容表](https://doris.apache.org/docs/dev/connection-integration/data-integration/spark-doris-connector/)

## 首次启动

```bash
cp .env.example .env
# 示例生成方式。逐项把生成值填入本机 .env，保管主密钥。
openssl rand -base64 32
openssl rand -hex 24
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

用不同随机值设置 `MASTER_KEY`（32 个随机字节的 Base64）、`BOOTSTRAP_TOKEN`、`AI_SERVICE_KEY`、平台 MySQL、Doris 和调度密码。Doris 密码使用 16–128 个安全字符，十六进制随机值可直接使用。DolphinScheduler 初始化要求 12–20 字符，可单独使用 `openssl rand -hex 9` 生成。部署的运行目录要允许 worker 与 Java 共用 UID/GID 10001。Linux 发行版开启防火墙出站规则时，给 Java 和 Spark 放通允许的业务库，给 Python 放通允许的模型。业务源的 `host:port` 加入 `WAREHOUSE_SOURCE_HOSTS`。模型地址的 `scheme://host:port` 加入 `MODEL_TARGETS`，主机名加入 `MODEL_ALLOWED_HOSTS`。没有允许条目时，外部连接默认拒绝。生产环境在入口配置 TLS，并启用 `SECURE_COOKIES=true`。

默认页面为 [本地平台](http://127.0.0.1:8080)。只将前端端口在宿主机暴露。先等 `warehouse-doris-init` 和 `warehouse-scheduler-init` 成功退出，再访问页面。按初始化向导输入一次性初始化令牌和管理员密码。管理员密码至少 12 字符，用户登录状态通过同源、HttpOnly 会话 Cookie 保存。首次启动的数据源、任务、指标与会话均为空。

## 从数据接入到首次问数

1. 在**数据源**新增 MySQL、PostgreSQL、CSV 或 Parquet。数据库填写独立的采集账号，测试连接并选择表。文件先上传，再选择返回的文件编号。单文件上限为 128 MB。
2. 在**分层模型**编辑版本化 Spark SQL。采集配置的输入别名是第一个临时视图，DWD、DWS、ADS 模型按依赖顺序注册。DWD 负责清洗、类型和去重。DWS 需明确业务粒度。ADS 选择要发布的字段并配置质量规则。
3. 在**采集调度**建立任务，填写输入映射、业务主键和加工顺序。支持 `STRING`、`BOOLEAN`、`INT`、`BIGINT`、`DOUBLE`、`DATE`、`TIMESTAMP` 和 `DECIMAL(p,s)`。手动运行后检查状态、阶段行数、质量证据和 Spark application ID。增量任务首批成功后可指定 UTC 区间补数，开始包含、结束排除。定时配置为六段 Spring Cron，由 Java 计算 UTC 触发时间，DolphinScheduler 创建实例并运行 Spark。
4. 在**发布管理**查看 ADS 版本、字段、源截止时间、完成时间和发布时间。合格的新快照自动更新发布指针。失败运行保留前一版。可以选中已通过的历史批次重新发布。
5. 在**指标管理**配置已发布数据集上的字段、维度、时间字段、时区、聚合、过滤、单位和同义词。对照人工 SQL 的预期行使用**基准校验**，检查实际返回行，再发布指标版本。比率使用当前粒度的分子合计除以分母合计，分母为零返回空值。跨表语义在管理员的 Spark 建模 SQL 中固化，建议显式加键唯一性检查。
6. 在**用户授权**创建普通用户并选择已发布的数据集。在**模型配置**输入兼容 OpenAI Chat Completions 的地址（通常以 `/v1` 结尾）、模型名和 API Key，执行连接测试。模型需要支持 JSON 对象结构化输出。
7. 用业务用户登录，打开**问数会话**。可提交问题、继续澄清、追问、取消、查看行数和截断提示、切换表格和图表或导出 CSV。用 ADS 实际查询和人工基准核对数值、日期范围和单位。

### 水位和可靠性

增量任务配置更新时间及稳定整数键，按 `(更新时间, 键)` 排序推进。同一时间戳内使用键处理分页，窗口末端排除。任务对同一实体按最新记录合并到新 ODS 物理快照，质量检查后才推进平台水位。失败重试使用原时间参数及同样的配置版本，并创建新的运行编号。显式补数合并到当前成功快照，保留正常增量水位。源端物理删除需要逻辑删除标记、明确的补数或重新全量采集。迟到更新只有在可被更新时间游标扫描，或使用补数时才会进入仓库。

所有模型都按快照写入物理表。同一任务由 MySQL 唯一活动键防止重叠，并由 worker 对运行编号作本地锁和结果复用。ODS/DWD/DWS 临时版本写入 staging 数据库；线上账号只读独立 ADS 数据库。Spark 先写入批次物理表并生成质量证明，Java 在 MySQL 事务中提交发布指针和游标。查询在开始时固定读取数据集与指标版本。

### 最小业务库权限

```sql
-- MySQL：同一应用的实例和地址由部署侧限定
CREATE USER 'collector'@'spark-host' IDENTIFIED BY '<独立随机密码>';
GRANT SELECT ON business_db.approved_table TO 'collector'@'spark-host';

-- PostgreSQL
CREATE ROLE collector LOGIN PASSWORD '<独立随机密码>';
GRANT CONNECT ON DATABASE business_db TO collector;
GRANT USAGE ON SCHEMA business_schema TO collector;
GRANT SELECT ON business_schema.approved_table TO collector;
```

Spark 写账户和在线 Doris 读取账户由 `deploy/warehouse/init-doris.sh` 分别创建。Java 依据认证用户校验当前授权，模型服务无 Doris 或 MySQL 账号。源密码和模型密钥使用 AES-256-GCM 存储。内部流程可见授权的字段、发布指标及问题上下文。结果由确定性逻辑解释，结果行不会作为模型提示发送。完整请求边界见 [接口文档](docs/API.md)。

## 构建与验收

```bash
mvn -B -ntp -f backend/pom.xml verify
mvn -B -ntp -f warehouse-jobs/pom.xml clean verify
(cd ai-service && uv lock --check && uv run --locked pytest -q)
(cd frontend && pnpm install --frozen-lockfile && pnpm build)
docker compose --env-file .env.example config --quiet
```

前端可设置 `BROWSER_EXECUTABLE` 指向本机 Chrome 或 Chromium，再运行 `pnpm test:browser`。浏览器回归配合 API 替身验证页面交互，真实问数数据按后面的独立 Compose 验收检查。

Java MySQL 集成测试默认为显式启用。把 `WAREHOUSE_IT_DB_URL`、`WAREHOUSE_IT_DB_USER`、`WAREHOUSE_IT_DB_PASSWORD` 指向允许 Flyway 写入的**空白隔离测试库**，执行 `mvn -f backend/pom.xml verify`。如需附加源库检查，设置 `WAREHOUSE_IT_SOURCE_PORT`（MySQL 数据通过 `tests/mysql/source.sql` 装载）和 `WAREHOUSE_IT_PG_PORT`（PostgreSQL 使用仅限隔离实例的本机测试角色），将对应 `127.0.0.1:端口` 加入 `WAREHOUSE_IT_SOURCE_TARGETS`。

独立 Compose 验收使用单独项目名和临时 env，避免向生产平台导入测试数据。env 中添加 `WAREHOUSE_SOURCE_HOSTS=fixture-mysql:3306,fixture-postgres:5432`、`MODEL_TARGETS=http://model-stub:8016`、`MODEL_ALLOWED_HOSTS=model-stub`，然后执行。

```bash
docker compose -p warehouse-acceptance --env-file .env.acceptance \
  -f compose.yaml -f tests/compose.sources.yaml -f ai-service/tests/compose.model-stub.yaml up -d --build
cd ai-service
uv run --locked python tests/acceptance.py --base-url http://127.0.0.1:8080 \
  --model-mode stub --seed-fixtures --fixture-source jdbc
```

验收脚本要求 `WAREHOUSE_E2E_ADMIN_USERNAME`、`WAREHOUSE_E2E_ADMIN_PASSWORD`，新部署还要求 `WAREHOUSE_E2E_BOOTSTRAP_TOKEN`。脚本可改用两套不同结构的 CSV。真实模型验收另需 `WAREHOUSE_REAL_MODEL_URL`、`WAREHOUSE_REAL_MODEL_NAME`、`WAREHOUSE_REAL_MODEL_API_KEY`，并把端点加入网络允许清单。具体命令和人工参照值见 [端到端验收指南](ai-service/tests/README.md)。

## 持久化、备份和排查

Compose 使用 `platform_mysql`、`runtime`、`doris-fe-meta`、`doris-be-data`、`scheduler-state` 等具名卷。服务重启保留配置、会话内容和版本。HTTP 登录会话为 Java 进程内的短期会话，进程重启后重新登录。部署前备份 `.env` 和主密钥到独立密钥管理位置。备份窗口先停止新问数和入仓，待活动批次退出，通过 `mysqldump --single-transaction` 备份平台库，并对 Doris FE 元数据、BE 数据、runtime 与调度卷创建一致的快照。恢复时使用相同镜像版本和主密钥，恢复数据库和卷再启动，通过平台确认发布指针引用的物理表均可查询。

| 症状 | 检查路径 |
| --- | --- |
| 页面 502 或健康检查失败 | `docker compose ps -a` 和 `docker compose logs mysql backend`，核对初始化和 Flyway |
| 批次迟迟未完成 | 看调度实例、应用编号、批次日志和失败质量规则。`docker compose logs dolphinscheduler warehouse-scheduler-init` |
| Doris BE 未就绪 | 检查 AVX2、容器内存、文件句柄、FE 和 BE 健康检查及网络 |
| 模型连接失败 | 检查 Java 与 Python 的允许清单、模型 JSON 输出能力和服务认证密钥 |
| 界面无法连接新数据源 | 核对 Docker 网络地址、端口、采集账号，以及 Java 和 Spark 共用的目标允许清单 |
| 重启后凭据无法解密 | 恢复原 `MASTER_KEY`。更换主密钥前需迁移旧密文 |

普通取消会阻断后续工具调用并取消活动 JDBC Statement。问数任务超过截止时间后返回超时。平台限制结果为 500 行和约 750 KB，数据截断后只提供当前结果。CSV 输出 UTF-8 BOM，处理引号和易被解释成公式的文本。

## 当前范围

采集任务支持一个主输入和最多 19 个全量关联输入。每项配置数据源、视图名、来源表、主键和字段映射。分层模型按依赖视图编写 Spark SQL，可以配置唯一性和汇总检查。模型 SQL 参数使用 JSON 标量，在 SQL 中通过命名参数引用。

增量主输入按更新时间和稳定键推进水位。日期补数读取左闭右开区间并合并到上一版 ODS。主键、游标和原始内容相同的记录在重放时替换旧记录。ODS 时间戳按照 UTC 读取和保存。隔离验收命令可追加 `--exercise-inputs`，检查跨库关联、日期补数与后续增量。

单实例部署。在线 SQL 采用已发布单表指标的受限结构编译和语法树白名单，CTE、子查询和即时多表关联在在线路径被拒绝。关联可以在由管理员审核的 Spark 模型中预先加工。上传文件的运行期字段映射以 Spark 实际推断与配置校验为准。Doris 版本快照没有自动过期清理，高频任务需按部署容量保留和备份历史版本。
