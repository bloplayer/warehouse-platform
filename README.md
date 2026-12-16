# Data Agent · 智能问答数仓平台

**从一份业务明细，到一句能核对答案的中文提问。** 管理员用 Spark SQL 把文件或业务库里的记录加工成 Doris 数据集，定义团队共用的指标。业务用户用中文提问，查看表格、图表、SQL 和统计口径，还能追问或导出 CSV。

> **第一道练习**　2025 年 6 月 1 日和 2 日，北区、南区各完成了多少件？
>
> 用仓库里的 [demo_service.csv](tests/demo_service.csv) 就能算出来。**46 条明细 → 40 行日汇总 → 2 行答案**，北区 **48 件**，南区 **72 件**。下文从这份文件建仓，一直到在「数据问答」中拿到结果。

| 你的目标 | 建议阅读顺序 |
| --- | --- |
| 先看懂项目 | [架构与功能](#架构与功能) · [技术栈](#技术栈) · [先用原始数据算一遍](#先用原始数据算一遍) |
| 在本机跑出第一张报表 | [本地部署](#本地部署) → [动手建仓](#动手建仓) → [发布第一个指标](#发布第一个指标) → [第一次问数](#第一次问数) |
| 学习数据开发 | [数仓的执行过程](#数仓的执行过程) · [增量采集与补数](#增量采集与补数) · [指标体系设计](#指标体系设计) |
| 研究 AI 如何查询数据 | [Text-to-SQL 执行过程](#text-to-sql-执行过程) · [接入业务库和真实模型](#接入业务库和真实模型) |
| 修改或维护代码 | [源码导读](#源码导读) · [构建与验收](#构建与验收) · [排错与维护](#排错与维护) · [三个小实验](#学完后做三个小实验) |

## 架构与功能

这个项目有两条相互衔接的路径。**入仓**在任务运行时加工数据，决定可以查到哪些事实。**问数**在用户提问时读取已经发布的快照，决定这次用什么口径、选什么时间、怎样分组。一条新问题不会重新启动 Spark。

```mermaid
flowchart TD
    UI["浏览器 · Vue 与 Nginx"] -->|同源 API| API["Spring Boot"]
    API -->|配置、版本、授权、会话| DB["平台 MySQL"]
    API -->|提交运行编号| DS["DolphinScheduler"]
    DS -->|spark-submit| SP["Spark SQL"]
    SRC["MySQL / PostgreSQL / CSV / Parquet"] -->|读取| SP
    SP -->|中间快照与异常行| ST["Doris 暂存库"]
    SP -->|写入候选 ADS| ADS["Doris 发布库"]
    SP -->|运行回执| WORK["共享卷 /work"]
    API -->|写清单、读回执| WORK
    API -->|读取已发布 ADS| ADS
    API <-->|问数工作流与工具回调| AI["FastAPI 与 LangGraph"]
    AI <-->|候选指标与结构化意图| LLM["推理模型或测试替身"]
```

**先分清三种存储。** 业务 MySQL / PostgreSQL 提供原始记录。平台 MySQL 保存配置、版本、权限、运行记录和问答证据。Doris 保存分析用的物理表。即使只上传 CSV，平台 MySQL 和 Doris 也要启动。

| 页面 | 操作 | 可检查的结果 |
| --- | --- | --- |
| 配置总览、数据源 | 连接数据库，或上传 CSV、Parquet | 连接测试、列名、主键或文件预览 |
| Spark 模型 | 编写各层 SQL，配置依赖、粒度、质量规则 | 模型修订版本和输出字段约定 |
| 同步任务 | 选择输入和模型，手动运行、定时运行、补数或重试 | 运行编号、调度实例、Spark 应用编号、行数和日志 |
| 已发布数据集 | 查看字段和版本，重新发布历史成功批次 | 当前生效的物理表与数据截止时间 |
| 语义指标 | 定义计算方式，做基准验收，发布指标 | 业务含义、维度、时间、单位和已发布版本 |
| 用户与授权、推理模型、查询审计 | 管理账号及数据集权限，测试模型，按请求定位问题 | 授权范围、连接结果、调用状态和耗时 |
| 数据问答 | 提问、澄清、追问、取消、切换柱状图或折线图、下载 CSV | 数值、执行步骤、SQL 模板、版本与截断提示 |

管理员 `ADMIN` 可以配置整个平台并查询已发布数据集。业务用户 `USER` 只看到「数据问答」，可查询范围由数据集授权决定。

## 技术栈

| 模块 | 仓库选用的技术 | 主要职责 |
| --- | --- | --- |
| [前端](frontend/package.json) | Vue 3、TypeScript、Element Plus 2、ECharts 5、Vite 6、pnpm 11.25.0 | 管理表单、会话轮询、图表与导出。镜像使用 Node 24 构建，Nginx 1.28 提供页面和反向代理 |
| [后端](backend/pom.xml) | Java 17、Spring Boot 3.5.16、Spring Security、MyBatis Starter 3.0.5、Flyway、JSQLParser 4.9 | 身份与权限、元数据版本、任务编排、指标 SQL 编译和执行 |
| [AI 服务](ai-service/pyproject.toml) | Python 3.12 镜像、FastAPI、LangGraph、Pydantic、OpenAI SDK、HTTPX | 识别意图、选指标、继承上下文、调用查询工具和解释结果 |
| [数仓作业](warehouse-jobs/pom.xml) | Spark 3.5.8、Scala 2.12.18、Java 17、Spark Doris Connector 26.1.0 | JDBC / 文件读取、清洗、聚合、质量检查与快照写入 |
| [调度与分析存储](deploy/warehouse/compose.yaml) | DolphinScheduler 3.2.2 Standalone、Apache Doris 3.0.8 | 调度器执行 Shell 任务。Doris FE 接收 SQL、管理元数据，BE 存储和计算 |
| [平台与部署](compose.yaml) | MySQL 8.4.8、Docker Compose、具名卷 | 保存平台状态，组织服务依赖与持久化 |

默认部署为单 FE、单 BE、单调度实例。Spark 在调度容器中以 `local[2]` 执行，默认 Driver 内存 `1g`。使用 Compose 学习时，无需在宿主机另装 Spark、Hadoop、Hive、JDK 或数据库。项目当前采用批处理快照，数据更新速度取决于同步任务的运行频率。

## 先用原始数据算一遍

打开 [样例文件](tests/demo_service.csv)。一行表示一条服务记录，`record_id` 标识这条记录，`work_date` 是工作日期，`region` 是区域，`quantity` 是该记录完成的件数。同一天同一区域可以有多条合法记录。下面的数字来自文件开头和末尾，别漏掉编号 41 到 46。

| 日期 | 北区明细 | 北区小计 | 南区明细 | 南区小计 | 当天合计 |
| --- | --- | ---: | --- | ---: | ---: |
| 2025-06-01 | 10 + 5 + 7 | 22 | 15 + 8 | 23 | 45 |
| 2025-06-02 | 20 + 6 | 26 | 35 + 10 + 4 | 49 | 75 |
| 两天合计 | 5 条 | **48** | 5 条 | **72** | **120** |

这里已经有两个不同的指标。问「多少条记录」应回答 10 条，问「完成了多少件」应回答 120 件。把 `COUNT` 和 `SUM` 用反，SQL 仍能执行，业务答案却会错。

**没有 Docker 也能先做这一步。** 在项目根目录运行以下 Python 3 命令，只用标准库。Windows PowerShell 和 Bash 均可粘贴整段。若本机的命令名是 `python3` 或 `py -3`，替换开头的 `python`。

```bash
python -c "
import csv
from collections import Counter
with open('tests/demo_service.csv', encoding='utf-8-sig', newline='') as f:
    rows = list(csv.DictReader(f))
daily, by_region = Counter(), Counter()
for row in rows:
    day, region = row['work_date'], row['region']
    daily[day, region] += int(row['quantity'])
for (day, region), qty in daily.items():
    if '2025-06-01' <= day < '2025-06-03':
        by_region[region] += qty
print(len(rows), len(daily), sum(daily.values()), dict(by_region))
"
```

预期输出为 `46 40 1030 {'北区': 48, '南区': 72}`。其中 1030 是整份文件的件数，120 才是所选两天的件数。后面的数仓任务和问数结果都能与这份独立计算对照。

## 本地部署

### 1. 准备环境

解压源码包，或进入已有的 `warehouse-platform` 目录。下文命令默认在同时含有 `compose.yaml`、`.env.example`、`frontend/` 和 `warehouse-jobs/` 的根目录执行。

- Linux x86-64 或 Windows Docker Desktop 的 Linux 容器模式，CPU 支持 AVX2。按仓库的单机部署建议，给 Docker 预留 8 核、至少 16 GiB 可用内存和 40 GiB 可用磁盘。
- Docker Compose v2.20 或更新版本，需要支持 `include`。先启动 Docker 引擎。首次构建需要拉取镜像和 Maven、pnpm、Python 依赖。
- 本文用 Python 3.9+ 生成本地配置。容器内的 Python 运行时独立安装。Windows 下建议使用 PowerShell，确保 `deploy/warehouse/*.sh` 为 LF 换行。

```bash
docker version
docker compose version
python --version
```

确认 `docker version` 同时输出 Client 和 Server。默认网页占用 `127.0.0.1:8080`。若默认 Doris 网段 `172.30.134.0/24` 与本机已有网络重叠，在首次启动前同时修改网段及 FE、BE 地址。

### 2. 生成独立的学习配置

第一次建议用 **CSV + 测试模型**。仓库的 [模型替身](ai-service/tests/model_stub.py) 用固定规则识别示例问句，无需外部 API Key。Spark、Doris、Java、Python 工作流都会实际参与。替身适合复现既定问句，开放式中文理解需接入真实模型。

下面的命令读取模板，生成独立随机密钥并新建 `.env.lab`。文件存在时会停止，已部署过就保留旧文件，直接进入下一步。**不要提交、分享或随意重新生成该文件。**

```bash
python -c "
from pathlib import Path
import base64, secrets
values = {
    'MASTER_KEY': base64.b64encode(secrets.token_bytes(32)).decode(),
    'DOLPHIN_ADMIN_PASSWORD': secrets.token_hex(9),
    'MODEL_TARGETS': 'http://model-stub:8016',
    'MODEL_ALLOWED_HOSTS': 'model-stub'
}
lines = []
for line in Path('.env.example').read_text(encoding='utf-8').splitlines():
    key, sep, old = line.partition('=')
    if sep and key in values:
        line = key + '=' + values[key]
    elif old.startswith('REPLACE_'):
        line = key + '=' + secrets.token_hex(24)
    lines.append(line)
with Path('.env.lab').open('x', encoding='utf-8') as f:
    f.write('\n'.join(lines) + '\n')
"
```

| 配置项 | 用途和约束 |
| --- | --- |
| `MASTER_KEY` | 32 个随机字节的 Base64 编码，供 Java 和 Spark 解密已保存凭据。恢复环境必须保留原值 |
| `BOOTSTRAP_TOKEN`、`AI_SERVICE_KEY` | 前者用于首次创建平台管理员，后者供内部服务认证。分别生成，均至少 32 个字符 |
| `PLATFORM_DB_ROOT_PASSWORD`、`PLATFORM_DB_PASSWORD` | 平台 MySQL 的管理密码和应用密码 |
| `DORIS_ROOT_PASSWORD`、`DORIS_WRITER_PASSWORD`、`DORIS_READER_PASSWORD` | 分别用于管理、入仓和查询。初始化脚本要求 16–128 个允许字符，示例使用十六进制 |
| `DOLPHIN_ADMIN_PASSWORD` | 调度器管理员密码，12–20 个字符。与平台网页登录密码分开 |
| `WAREHOUSE_SOURCE_HOSTS` | 允许采集的数据库地址，用逗号分隔 `host:port`。只上传文件时可以留空 |
| `MODEL_TARGETS`、`MODEL_ALLOWED_HOSTS` | Java 检查协议、主机和端口，Python 检查主机名。上面已经填好测试模型 |
| `WEB_BIND`、`WEB_PORT`、`SECURE_COOKIES` | 本机默认 `127.0.0.1`、`8080`、`false`。换端口后同步修改访问地址 |

### 3. 构建并检查服务

以下每行是一条完整命令。`-p warehouse-lab` 隔离本地项目，第二个 `-f` 追加测试模型。检查配置成功后再启动。后续查看日志、停止和重启时保留相同参数。

```bash
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml config --quiet
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml up -d --build
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml ps -a
```

`config --quiet` 成功时通常没有输出。首次构建和数据库初始化需要时间，可重复执行最后一行。按下面顺序判断是否就绪。

| 顺序 | 观察对象 | 预期 |
| --- | --- | --- |
| 1 | `mysql`、`doris-fe`、`dolphinscheduler` | 健康检查通过 |
| 2 | `warehouse-doris-init` | 建库和授权成功后 `Exited (0)`，随后 `doris-be` 变为健康 |
| 3 | `warehouse-scheduler-init` | 初始化调度工作流和共享目录后 `Exited (0)` |
| 4 | `backend`、`ai-service`、`frontend`、`model-stub` | 持续运行，浏览器能读取初始化状态 |

只有前端端口默认映射到宿主机。打开 [初始化状态接口](http://127.0.0.1:8080/api/auth/bootstrap)，空卷应返回 `{"initialized":false}`。如果看到 502，先等后端启动，再按[排错表](#排错与维护)查看日志。

### 4. 初始化管理员

打开 [Data Agent](http://127.0.0.1:8080)。从本机 `.env.lab` 找到 `BOOTSTRAP_TOKEN=` 右边的值，填进「初始化令牌」。自定用户名和登录密码，例如用户名 `lab_admin`。用户名为 3–64 个字符，字母或数字开头，可含点、下划线和连字符。密码至少 12 个字符，最多 72 个 UTF-8 字节。

首次创建后页面会尝试登录。看到空的数据源、任务和数据集列表属于正常状态。已有管理员的环境直接登录即可。接下来按照 **数据源 → Spark 模型 → 同步任务 → 已发布数据集 → 语义指标** 的顺序操作。

> **想先看运行效果？** 如果本机已有 uv，可以先跳到[自动验收](#在独立学习环境跑自动验收)，运行其中的文件方式。脚本会自动建好两套样例、配置测试模型并发起问数。回到管理员页面，在「语义指标」复制带随机后缀的完整指标名称，开新会话输入「查询」加这个名称，即可复查结果。下文的 46 行服务日报仍需按步骤自建。

## 动手建仓

### 1. 先决定一行代表什么

设计表时，先用一句话说清楚每一行代表的业务事实，这就是**粒度**。本例把记录加工到「每天每个区域一行」，后续既能看某天的区域分布，也能汇总到整月。如果只存全国每天的合计，问数时就无法还原区域。

| 层 | 本例的视图或模型 | 一行的含义 | 标识一行的字段 | 预期行数 |
| --- | --- | --- | --- | ---: |
| ODS 原始数据层 | `service_src` | 采集到的一条记录，物理快照还保留原始内容和批次信息 | 输入业务主键 `record_id` | 46 |
| DWD 明细层 | `dwd_service` | 一条经过字段整理的服务记录 | `record_id` | 46 |
| DWS 汇总层 | `dws_service_day` | 一个工作日、一个区域的件数与记录数 | `work_date, region` | 40 |
| ADS 应用层 | `ads_service_day` | 提供给指标查询的一行区域日报 | `work_date, region` | 40 |

**ODS 由同步任务自动创建。** 「Spark 模型」只需新增 DWD、DWS、ADS 三个模型。上表中的名称可以直接使用。这套教学模型基于样例 CSV 设计，空环境需要手动创建。

### 2. 上传明细文件

进入 **数据源 → 新增数据源**，名称填「服务记录样例」，连接类型选 `CSV`，点击「选择并上传」，选择根目录的 `tests/demo_service.csv`。等文件上传成功后保存，点击「测试」和「表与预览」。

预览看到四个列名就可以继续。CSV 预览按字符串展示，运行时的字段类型由同步任务里的映射决定。先约好输入视图叫 `service_src`，下一步写 SQL 会用到它。

### 3. 创建三个 Spark 模型

在 **Spark 模型 → 新增模型** 中依次填写下表。依赖名称和粒度字段使用可创建的多选框，**每填一个值按一次回车**。例如 `work_date` 和 `region` 是两个单独的标签。参数保留 `{}`，产出字段约定可先留空。

| 模型名称 | 数仓分层 | 依赖名称 | 数据粒度字段 |
| --- | --- | --- | --- |
| `dwd_service` | `DWD` | `service_src` | `record_id` |
| `dws_service_day` | `DWS` | `dwd_service` | `work_date`、`region` |
| `ads_service_day` | `ADS` | `dws_service_day` | `work_date`、`region` |

#### DWD · 保留明细，整理字段

把下面这段填入 `dwd_service` 的 Spark SQL。`TRIM` 去除区域首尾空格，`NULLIF` 把清理后为空串的区域转换成空值，让非空检查能发现问题。输入已按字段映射完成类型转换。

```sql
SELECT
    record_id,
    work_date,
    NULLIF(TRIM(region), '') AS region,
    quantity
FROM service_src
```

给该模型添加 `NOT_NULL` 规则，检查字段选 `work_date`、`region`、`quantity`。这样日期缺失、区域为空或件数缺失会阻止发布。若直接把缺失件数填成 0，就无法区分「确实没有完成」和「源系统漏填」。

#### DWS · 改变粒度，保存可再汇总的数值

把下面这段填入 `dws_service_day`。

```sql
SELECT
    work_date,
    region,
    SUM(quantity) AS total_qty,
    COUNT(record_id) AS record_cnt
FROM dwd_service
GROUP BY work_date, region
```

`GROUP BY` 才会把明细合并为日汇总。表单里的粒度字段只声明结果应满足的唯一性和非空约束。保留 `record_cnt` 后，跨天计算每条记录的平均件数仍有正确的分母。

例如 `2025-06-01` 北区的三条记录 `(1,10)`、`(41,5)`、`(42,7)` 变成一行 `(2025-06-01, 北区, 22, 3)`。其中 22 是件数，3 是记录数。

#### ADS · 确定发布给问数的字段

把下面这段填入 `ads_service_day`。

```sql
SELECT work_date, region, total_qty, record_cnt
FROM dws_service_day
```

这里有意保留 DWS 的粒度，显式选择四个字段。将来 DWS 新增内部核对字段，ADS 仍然只暴露这四列。即使 SQL 很短，这一层也划出了业务查询的数据范围。

在 ADS 上点「添加质量规则」，每行新增一条。下列固定阈值只适合这份内容不变的样例文件。

| 检查类型 | 聚合字段 | 聚合方式 | 最小值 | 最大值 | 验证的事实 |
| --- | --- | --- | ---: | ---: | --- |
| `ROW_COUNT` | 留空 | 留空 | 40 | 40 | 20 天 × 2 个区域 |
| `AGGREGATE` | `total_qty` | `SUM` | 1030 | 1030 | 汇总前后的件数一致 |
| `AGGREGATE` | `record_cnt` | `SUM` | 46 | 46 | 所有明细都被计入 |

三种检查各有用途。即使总行数仍为 40，重复关联也可能让件数翻倍。保留件数与记录数两个核对值，更容易发现这类错误。真实业务每天数量变化时，应换成业务允许的范围，并另做源端对账。

### 4. 配置同步任务并运行

进入 **同步任务 → 新建任务**。按下表填写。要区分输入视图、产出视图和数据集这三个名字。

| 表单项 | 本例填写值 |
| --- | --- |
| 任务名称、数据源 | 服务日报同步、服务记录样例 |
| Spark 输入视图名 | `service_src`，与 DWD 的 `FROM` 一致 |
| 同步模式、主键字段 | `FULL`、`record_id` |
| 参与运行的 Spark 模型 | 依次选择 `dwd_service` → `dws_service_day` → `ads_service_day` |
| 数据集名称 | `service_daily`，供授权和指标绑定 |
| 产出视图名称 | `ads_service_day`，必须是本任务中的 ADS 模型 |
| CSV 首行是表头、CSV 分隔符 | 开启，英文逗号 `,` |
| 输入字段变更策略 | `FAIL` |
| Cron 调度、附加关联输入 | 首次实验都留空 |

点击「添加输入字段映射」四次。来源字段与仓库字段同名时可以留空，也可逐项照填。

| 来源字段 | 仓库字段 | Spark 类型 | 为什么这样选 |
| --- | --- | --- | --- |
| `record_id` | `record_id` | `BIGINT` | 主键标识每条记录 |
| `work_date` | `work_date` | `DATE` | 只精确到工作日，便于按日期统计 |
| `region` | `region` | `STRING` | 分类、分组和过滤 |
| `quantity` | `quantity` | `BIGINT` | 这份样例按整数件数累加 |

保存后点 **运行 → 提交运行**，起止时间均留空。在「运行记录 → 运行详情」观察 `QUEUED → RUNNING → SUCCEEDED`。当界面显示「成功」，核对三件事。

1. `evidence.lineage` 中四层的 `rows` 依次应为 **46、46、40、40**，这批 ODS 的 `batchRows` 应为 46。
2. `evidence.quality` 里各项 `passed` 应为 `true`。检查 `sparkApplicationId`、`physicalTable` 和 `columns`，确认拿到真实批次的回执。
3. **已发布数据集**中出现 `service_daily`，点「字段」能找到 `work_date`、`region`、`total_qty`、`record_cnt`。合格批次会自动发布，首次成功不必再点「发布」。

## 发布第一个指标

### 1. 把业务问题写成稳定口径

数据集说明「有哪些列」，指标说明「这些列要怎样计算」。进入 **语义指标 → 新建指标**。先创建一个只做求和的指标。

| 表单项 | 填写值 | 对结果的影响 |
| --- | --- | --- |
| 指标名称、同义词 | 服务总量、完成件数 | 两种说法都能指向同一个指标 |
| 数据集 | `service_daily` | 锁定数据来源 |
| 业务含义 | 按工作日期统计已记录的服务件数，同一区域的多条记录全部累加 | 帮助选指标，也供用户检查口径 |
| 单位 | 件 | 展示单位，不改变数值 |
| 聚合方式、聚合字段 | `SUM`、`total_qty` | 对选中范围内的日报件数再求和 |
| 可用维度 | `region` | 允许按区域分组和筛选 |
| 时间字段、业务时区 | `work_date`、`Asia/Shanghai` | 决定日期过滤依据和业务日历 |
| 时间粒度 | **留空** | 默认合计整个查询区间。追问「按天」时再逐日分组 |
| 固定过滤条件 | 留空 | 本例两个区域的记录都参加统计 |

### 2. 用人工结果和参考 SQL 做基准验收

保存后点击该指标的 **基准验收**。开始日期填 `2025-06-01`，结束日期填 `2025-06-03`，时间粒度留空，分组维度选 `region`。结束日不计入，因此刚好覆盖 1 日和 2 日。

「参考 SQL」填下面这段。此处 `dataset` 是平台约定的逻辑名，后端会把它绑定到本次验收使用的同一张已发布物理表。参考 SQL 的日期需要自己写全。

```sql
SELECT region, SUM(total_qty)
FROM dataset
WHERE work_date >= '2025-06-01'
  AND work_date < '2025-06-03'
GROUP BY region
```

「人工确认的基准结果」填二维 JSON 数组，按查询列顺序填写，数值不要加引号。

```json
[["北区", 48], ["南区", 72]]
```

点击「与基准结果比较」。当 `matches=true`，指标查询和参考查询都完整返回，并逐行、逐列匹配手算结果。这里有两层验证，原始 CSV 手算能发现加工错误，参考 SQL 能发现指标聚合、分组或日期配置错误。

> **遇到不一致时**　先比较列数和顺序，再看日期、单位和数值类型。多出 `stat_period` 通常说明设置了默认时间粒度。基准 SQL 只支持从 `dataset` 读取字段、简单聚合、字段与常量的比较、`AND` 和字段分组。不要写别名、物理表名、`JOIN`、自定义 `ORDER BY` 或 `LIMIT`。后端会按分组字段排序并限制行数。

验收通过后，回到「语义指标」，点击 **发布**，确认「已发布版本」出现编号。这里的基准验收是推荐的上线步骤，当前发布接口会检查指标定义和字段，未强制要求先有成功的验收记录。后续修改只会生成新修订，重新发布才会影响问数。

## 第一次问数

### 1. 连接测试模型

管理员打开 **推理模型**，按下表填写，依次点击「测试连接」和「保存配置」。以下参数仅适用于前面叠加的测试容器。

| 配置项 | 学习环境值 |
| --- | --- |
| 兼容 OpenAI 接口地址 | `http://model-stub:8016/v1` |
| 模型名 | `acceptance-stub` |
| API Key | `warehouse-test-model-key`，仓库内置的测试值 |
| 超时（毫秒） | `15000` |
| 默认业务时区 | `Asia/Shanghai` |

`model-stub` 是 Docker 网络中的服务名，由容器访问。浏览器仍打开 `http://127.0.0.1:8080`。只想学习离线数仓和指标验收的读者，可以在配置推理模型之前完成前面全部练习。

### 2. 授权并提问

管理员可直接试查。要体验完整权限流程，进入 **用户与授权 → 创建用户**，创建角色为「业务用户」的账号，点「授权」，勾选 `service_daily` 并保存。用该账号重新登录，进入 **数据问答 → 新建会话**。

首次用替身时请原样复制下面的问题，保留日期附近的空格、「不含」和英文字段名 `region`。

> 查询服务总量，从 2025-06-01（含）到 2025-06-03（不含），按region分组。

| region | metric_value |
| --- | ---: |
| 北区 | 48 |
| 南区 | 72 |

在**同一个会话**里追问。

> 按天呢？

| stat_period | region | metric_value |
| --- | --- | ---: |
| 2025-06-01 | 北区 | 22 |
| 2025-06-01 | 南区 | 23 |
| 2025-06-02 | 北区 | 26 |
| 2025-06-02 | 南区 | 49 |

追问沿用上轮的指标、日期和区域维度，新增按天分组。`stat_period` 在客户端也可能显示为当天零点。再开一个新会话问「查询完成件数，统计全部历史范围。」应得到 **1030 件**。替身只识别有限模式，像「北区今年干得怎么样」这样的开放问题请留给真实模型。

### 3. 学会检查答案

展开「SQL 与统计口径」看聚合字段、过滤和分组，再展开「执行追踪」看请求编号与执行步骤。将页面上的数据集版本、指标版本、时间范围和数据更新信息一起记下。之后如有新批次或口径变更，就能解释为什么同一句话得到不同答案。

- 先查 `row_count` 和 `truncated`。图表与 CSV 只使用当前返回的行，结果被截断时应缩小范围或减少分组。
- 管理员可在「查询审计」中按请求编号查调用状态和耗时。下载 CSV、查看历史或切换图表时，平台会再次检查访问权限。
- 可以在学习环境撤销测试用户的 `service_daily` 授权，再刷新旧会话。旧结果应显示权限不足，重新授权后可继续实验。

## 数仓的执行过程

### 一次运行如何从配置变成表

`同步任务` 是可重复执行的配置，`runId` 是其中一次运行的标识。点击「运行」后，Java 固化该批次的输入、模型修订、时间窗口和发布目标。DolphinScheduler 接收运行编号，真正的各层依赖与计算由同一个 Spark 应用执行。

```mermaid
flowchart TD
    A["手动运行或 UTC 定时触发"] --> B["Java 保存批次和 job.json"]
    B --> C["调度器传递 run_id"]
    C --> D["Spark 读取输入并写 ODS"]
    D --> E["按依赖执行模型并逐层检查"]
    E --> F{"检查与写入全部成功？"}
    F -->|否| G["失败回执 · 保持旧版本和水位"]
    F -->|是| H["成功回执 · 包含 ADS 表名和字段"]
    H --> I{"Java 核对回执并提交事务"}
    I -->|通过| J["新版本可查 · 保存水位状态"]
    I -->|校验失败| G
```

| 位置 | 写入者 | 内容与作用 |
| --- | --- | --- |
| MySQL `warehouse_run` | Java | 本次配置摘要、状态、重试次数、调度编号和执行证据 |
| `/work/runs/<runId>/job.json` | Java | 本次 Spark 执行清单。数据库密码通过独立的加密文件引用传递 |
| `/work/uploads/` | Java | 上传的 CSV / Parquet 原文件。调度容器与后端共享 `runtime` 卷 |
| `/work/runs/<runId>/spark.log` | Shell 与 Spark | 启停、应用编号、层级行数和精简错误。运行详情读取日志尾部 |
| `/work/runs/<runId>/result.json` | Spark | 先写临时文件，再原子重命名。包含 `lineage`、`quality`、`exceptions`、`odsTables`、`watermarks` 等证据 |
| MySQL `registry`、`registry_version`、`warehouse_watermark` | Java | 记录当前定义、历史版本、已发布指针和下次采集所需的状态 |

Java 约每 5 秒检查回执。定时任务使用六段 Spring Cron，按 UTC 计算，约每 15 秒扫描一次。例如 `0 0 18 * * *` 对应 UTC 每天 18:00，即北京时间次日 02:00。调度器执行的是 [run-warehouse.sh](deploy/warehouse/run-warehouse.sh)，脚本用 `spark-submit` 启动 [WarehouseJob.scala](warehouse-jobs/src/main/scala/com/dataagent/warehouse/WarehouseJob.scala)。

### ODS 为什么有物理表和临时视图两种形态

[SourceReader.scala](warehouse-jobs/src/main/scala/com/dataagent/warehouse/SourceReader.scala) 先读取源表或文件，检查列是否齐全，再通过 `TRY_CAST` 映射到定义的类型。平台表单支持 `STRING`、`BOOLEAN`、`INT`、`BIGINT`、`DOUBLE`、`DATE`、`TIMESTAMP`、`DECIMAL(p,s)`，其中十进制精度最高为 38，且 `0 ≤ s ≤ p`。金额建议用定点数，例如 `DECIMAL(18,2)`。

| ODS 附加字段 | 它能回答的问题 |
| --- | --- |
| `_source` | 来自哪个输入视图？ |
| `_batch_id` | 哪次运行接收了这条记录？ |
| `_ingested_at` | 该批次何时采集？ |
| `_raw` | 类型转换前的原始字段和值是什么？ |

物理 ODS 保存映射字段、上述追溯字段以及增量合并后的不同版本。配置主键时，Spark 再从快照构建供下游使用的临时视图。以某条记录从 10 件修订为 12 件为例，若两次更新时间不同，物理快照中可以找到这两个版本，DWD 读取的输入视图只会拿到最新的 12 件。

1. 同一批次、同一主键及同一游标出现不同原始内容时，作业记录冲突并失败，避免任意选择。
2. 通过冲突检查后，按业务主键分区，用 `ROW_NUMBER` 排序取第一条。增量输入先比较游标时间，再比较采集时间、批次号和原始内容哈希。未配置主键时，视图直接使用快照。
3. 主键用于识别同一业务实体。若把 `work_date, region` 当作样例的输入主键，同日同区的多条合法记录会发生冲突。它们适合做 DWS 的粒度键。

### Spark 模型如何串起来

每个输入和模型输出都注册成当前 Spark 会话的临时视图。一个模型在上游依赖全部就绪后执行，输出经检查和写入后才提供给下游。运行时不会把每层 SQL 中的 `FROM` 替换成 Doris 的历史表名。

- **命名与依赖**　模型名、视图名、输出列名建议统一遵守 `[a-z][a-z0-9_]{0,63}`。Spark 开启大小写敏感和 ANSI 模式。SQL 至少引用一个声明过的上游视图，任务中不能重名、循环依赖或从下层反向依赖上层。
- **粒度约束**　DWS、ADS 必须配置粒度，DWD 可以配置。所有非空粒度列表都会触发自动的 `NOT_NULL` 和组合 `UNIQUE` 检查。仅写 `GROUP BY` 仍需填写表单粒度。
- **结构变更**　默认 `FAIL` 拒绝未声明的输入列。`ALLOW_ADDITIONS` 允许多出列，原始 JSON 仍保存这些列，缺少已声明的列仍会失败。配置 `expectedSchema` 后还会校验模型输出的字段和类型。
- **参数**　例如 SQL 参数填 `{"min_qty":0}`，SQL 中写 `WHERE quantity >= :min_qty`。值必须是 JSON 标量。`:window_start` 和 `:window_end` 由系统保留，常规运行的起点可能为 `NULL`。不要无意间把整个历史快照裁成单个增量窗口。
- **跨表建模**　一个任务有一个主输入，最多可加 19 个全量关联输入，平台最多编排 30 个模型。需要跨库分析时，在这里预先关联。声明全部依赖，并先验证关联键的唯一性。

例如要把区域所属团队补到明细，可以增加一个名为 `region_map` 的输入，包含 `region`、`team_name`，在模型里声明 `dwd_service` 和 `region_map` 两个依赖。下面是扩展示例，初次实验无需添加。

```sql
SELECT s.record_id, s.work_date, s.region, s.quantity, m.team_name
FROM dwd_service s
LEFT JOIN region_map m ON s.region = m.region
```

如果 `region_map` 里「北区」有两行，北区每条明细都会匹配两次。可以先对维表做唯一性检查，再对结果声明 `record_id` 为粒度，并对比关联前后的明细数和件数。若团队归属随时间变化，需要先明确按当前团队还是按业务发生日归属，再选择关联条件。

### 质量检查何时阻止发布

| 检查 | 通过条件 | 常见失败原因 |
| --- | --- | --- |
| `SOURCE_VALID` | 原非空值类型转换成功，指定主键和游标不为空 | 日期写错、数字列混入文字 |
| `SOURCE_KEY_CONFLICT` | 同批次同主键及游标没有相互冲突的原始内容 | 输入主键过粗、同一版本出现两个值 |
| `NOT_NULL` | 指定列为空的违规行数为 0 | 区域为空、关联未匹配 |
| `UNIQUE` | 指定列组合没有重复行 | JOIN 放大、粒度键选错 |
| `ROW_COUNT` | 总行数落在配置范围内，边界包含在内 | 上游空表、时间窗口异常 |
| `AGGREGATE` | 数值列的 `SUM / MIN / MAX / AVG` 在指定范围内 | 金额重复、汇总丢数、单位错用 |

行数和聚合检查至少填写一个边界。转换错误、主键冲突、非空和唯一性违规可以在暂存库留下带 `_reason` 的异常表，查看回执 `exceptions`。汇总阈值失败则查看 `quality` 的 `actual` 和 `passed`。只声明唯一、非空仍可能让空表通过，需要防空发布时增加 `ROW_COUNT` 最小值 1。

### 快照、发布与失败恢复

[DorisStore.scala](warehouse-jobs/src/main/scala/com/dataagent/warehouse/DorisStore.scala) 通过 JDBC 建表，使用 Doris Connector 严格写入，最后在 Doris 执行 `COUNT(*)` 与 Spark 行数核对。默认使用 `DUPLICATE KEY(_warehouse_row_id)`、按该列哈希分 4 桶、单副本。`_warehouse_row_id` 由整行内容计算得出，业务去重由 Spark 的主键逻辑完成。

| 对象 | 默认位置 | 谁能用 |
| --- | --- | --- |
| ODS、DWD、DWS、异常表和未选为发布目标的模型 | `warehouse_stage` | Spark 作业读写，在线读取账号无该库权限 |
| 选定的 ADS 发布步骤 | `warehouse` | Spark 写入，Java 使用只读账号查询已发布版本 |
| 数据集逻辑名 `service_daily` | 平台 MySQL | 授权和指标引用稳定的数据集 ID，发布版本记录实际表名 |

每次运行都使用独立表名。发布表是 `ads_` 加数据集名称前 32 个字符，再加下划线与 `SHA-256(runId)` 前 24 个十六进制字符。用户无需手工创建这些表。

**写入和发布有先后顺序。** Spark 完成物理快照和质量检查，Java 再核对运行编号、目标数据集、表名和字段。在一个 MySQL 事务中记录成功状态、切换数据集发布版本并保存水位。Doris 写表发生在此事务之前，失败可能留下未发布的物理表，线上仍通过原指针读取旧版。

| 你要解决的问题 | 采用的操作 | 对版本的影响 |
| --- | --- | --- |
| 临时网络故障，配置未变 | 失败批次点「重试运行」 | 复用原窗口并核对任务、源和模型版本，创建新的 `runId` |
| 修好了 SQL 或质量规则 | 保存新模型并再次点任务「运行」 | 使用最新模型创建新批次，旧失败批次的重试会受版本检查限制 |
| 新版业务口径有误，先恢复线上数据 | 在「已发布数据集」选择「发布」，填写属于该数据集的历史成功运行编号 | 新发布版本重新指向旧 ADS。采集水位不会随之回退，指标定义也不会自动回滚 |
| 重复点击同一任务 | 查看正在运行的批次 | MySQL 唯一活动键限制同一任务并行运行。Worker 另有运行目录锁和已有回执复用机制 |

有三个时间容易混淆。`sourceCutoff` 表示本次快照的来源截止标记，全部输入都有游标时取窗口终点，含全量输入时通常取采集开始时间。`completedAt` 表示 Spark 完成时间，`publishedAt` 表示平台发布的时间。样例的业务日期仍在 2025 年，刚刚重新导入并不会产生今天的业务数据。

## 增量采集与补数

### 为什么同时保存时间和整数键

平台支持 MySQL、PostgreSQL 主输入做 `INCREMENTAL`。CSV、Parquet 和附加输入通过管理端走全量。配置增量需要业务主键、类型为 `TIMESTAMP` 的更新时间和稳定的 `INT` 或 `BIGINT` 排序键。三者都要出现在输入映射中。

以 [MySQL 样例表](tests/mysql/source.sql) 为例，`sample_id` 是主键，`measured_at` 表示业务发生时间，`updated_at` 表示源端更新时间。问 6 月的采样量看 `measured_at`，判断哪些行需要重新采集看 `updated_at`。

```json
{
  "mode": "INCREMENTAL",
  "primaryKey": ["sample_id"],
  "cursor": {"timestampField": "updated_at", "keyField": "sample_id"}
}
```

这段是同步任务的局部配置。假设上次成功水位为 `(2025-06-22 01:00:00, 2)`。下次读取的核心条件等价于下面的 SQL，演示用的上界为 `01:00:02` UTC。

```sql
SELECT *
FROM fixture_observations.sample_record
WHERE updated_at < '2025-06-22 01:00:02'
  AND (updated_at > '2025-06-22 01:00:00'
       OR (updated_at = '2025-06-22 01:00:00' AND sample_id > 2))
```

同一秒的 3、4 号记录仍会被选中，后一秒的 5、6 号记录也会进入。若只写 `updated_at > 上次时间`，就漏了 3、4 号。实际读取还把空游标行带入校验。每次成功后取本批最大的 `(时间, 键)`，无新增时沿用旧值。排序键应能在相同时间点稳定区分记录。

### 读了几行和仓库有几行

增量只限制本次**从源库读取**的范围。Spark 还会读取上一份 ODS，把相同主键、游标和 `_raw` 的重复重放记录从旧快照排除，再合并本批数据。下游用每个主键的最新视图重算并输出新快照。新增量很小时，历史重算和快照存储仍有成本。

| 场景 | 读取规则 | 对正常水位的影响 |
| --- | --- | --- |
| 首次增量 | 读取窗口终点之前的记录，建立第一份 ODS | 成功后建立水位 |
| 常规增量 | 严格大于上次复合水位且小于窗口终点 | 成功后推进，失败保持 |
| 指定日期补数 | 首次成功后才可用，按 `[start, end)` 重读更新时间窗口并合并旧 ODS | 保留原正常水位，更新 ODS 引用 |

在仓库 JDBC 验收样例中，首次收齐 6 行后，补读 `[2025-06-22T01:00:00Z, 2025-06-22T01:00:01Z)`，命中前 4 行。数据未变时，补数应看到 `batchRows=4, rows=6`，紧接着的常规增量应看到 `batchRows=0, rows=6`。页面使用浏览器本地时间，提交时转换为 UTC。这个秒级窗口可以通过验收脚本或运行接口精确指定。

**边界情况**　迟到数据若落在旧水位之前，需要补读覆盖它的更新时间窗口。源表物理删除不会生成新记录，单纯补数也无法从旧快照推断删除，应使用逻辑删除标记并在 DWD 处理，或全量重建。任务或源连接修订变化会触发水位保护，需要新建任务建立新水位，选用未被其他任务占用的数据集名。

## 指标体系设计

### 先定义指标，再让模型选指标

可以把一个指标写成一句话模板。

> 在【哪个数据集】上，按【哪种业务时间】选取【符合哪些固定条件的记录】，对【哪个字段】做【何种聚合】，允许按【哪些维度】分析，结果用【什么单位】表示。

一条定义可以回答很多问题。「服务总量」「昨天服务总量」「昨天按区域的服务总量」可以共用同一个指标。日期和分组属于查询条件。若业务改为「只统计已验收记录」，则要把验收状态写入明确的固定口径，并检查 ADS 是否保留了区分状态所需的信息。

| 概念 | 在样例中的位置 | 影响 |
| --- | --- | --- |
| 事实 | DWD 每条服务记录中的 `quantity` | 发生了多少件业务 |
| 维度 | `region` | 允许按什么角度切分或筛选 |
| 物理粒度 | DWS / ADS 的 `["work_date","region"]` | 一行保存到多细，决定哪些问题仍可回答 |
| 时间粒度 | 指标默认值或本轮 `day / week / month / quarter / year` | 结果按哪个周期分组，可留空做区间合计 |
| 度量 | `total_qty`、`record_cnt` | 可以继续聚合的基础数值 |
| 指标 | 服务总量、服务记录数、每条记录平均件数 | 把数据集、计算公式、筛选、单位和授权范围组合起来 |
| 同义词 | 「完成件数」对应「服务总量」 | 让不同说法命中同一个定义，不重复维护公式 |

### 在同一张 ADS 上再建两个指标

沿用 `service_daily`、`work_date`、`Asia/Shanghai`、维度 `region`，默认时间粒度留空。按前面的表单分别创建、验收和发布。下表中后两行是动手扩展，平台不会自动创建。

| 指标 | 聚合方式 | 聚合字段 | 分母字段 | 整份 CSV 的人工基准 |
| --- | --- | --- | --- | ---: |
| 服务总量 | `SUM` | `total_qty` | — | 1030 件 |
| 服务记录数 | `SUM` | `record_cnt` | — | 46 条 |
| 每条记录平均件数 | `RATIO` | `total_qty` | `record_cnt` | 1030 ÷ 46 ≈ 22.39 件/条 |

**为什么服务记录数用 SUM？** ADS 的一行已经合并了若干条明细。`COUNT(record_cnt)` 统计非空的日报行数，得到 40。`SUM(record_cnt)` 才能还原 46 条明细。

**为什么平均件数用 RATIO？** 直接 `AVG(total_qty)` 得到 `1030 / 40 = 25.75`，单位是每个「日期 × 区域」的平均件数。若要回答每条记录平均完成多少件，分母应是 46。即使先算每组均值再取平均，只要组内记录数不同，仍可能失真。

以 6 月 1 日为例，北区 3 条共 22 件，南区 2 条共 23 件。

- 按记录加权的正确结果为 `(22 + 23) / (3 + 2) = 9` 件/条。
- 平均两个区域的均值为 `(22 / 3 + 23 / 2) / 2 ≈ 9.42`，两个区域获得了相同权重。
- 对「每条记录平均件数」做基准验收时，选 `[2025-06-01, 2025-06-02)`、不分组，填 `[[9]]`，参考 SQL 留空即可。手工使用精确基准，避免拿展示时的四舍五入值做精确比较。

### 七种聚合方式和适用边界

| `aggregation` | Java 编译的核心表达式 | 用途或注意事项 |
| --- | --- | --- |
| `SUM` | `SUM(field)` | 可加的件数、金额、次数 |
| `AVG` | `AVG(field)` | 对当前 ADS 行做普通平均。先确定每行的权重是否相同 |
| `MIN` | `MIN(field)` | 最小值。如最小区域日完成量 |
| `MAX` | `MAX(field)` | 最大值。日报最大值与单条明细最大值含义不同 |
| `COUNT` | `COUNT(field)` | 统计该字段非空的行数 |
| `COUNT_DISTINCT` | `COUNT(DISTINCT field)` | 统计当前范围内不同的非空值，如区域数。跨日去重人数必须保留可去重的用户标识 |
| `RATIO` | `SUM(field) / NULLIF(SUM(denominatorField), 0)` | 先在最终查询粒度汇总分子和分母，再相除。分母为零返回 `NULL`，单位填 `%` 不会自动乘 100 |

**粒度决定可回答的上限。** 这份 ADS 可以算每月服务总量，但已经没有 `record_id` 和单笔 `quantity`，无法恢复最大单笔件数。要做该指标，可在 DWS 增加 `MAX(quantity) AS max_single_qty`，在 ADS 显式输出它，重跑任务，再创建 `MAX(max_single_qty)` 指标。跨日去重人数也不能把每日去重人数直接相加。

### 固定过滤与临时筛选

固定过滤是指标定义的一部分，临时筛选描述用户这一次想看哪个子集。两者和日期条件用 `AND` 合并，用户的追问不会移除已发布口径中的固定条件。

仓库另有 [workflow_counts.csv](ai-service/tests/fixtures/workflow_counts.csv)，其中两条 `accepted` 记录分别是 7 件和 13 件，另有一条 `rejected` 记录为 1000 件。若该样例 ADS 保留原字段，定义「有效处理量」应使用 `SUM(handled_units)` 和下列固定过滤。

```json
{"filters": [{"field": "record_state", "operator": "EQ", "value": "accepted"}]}
```

全量统计得到 20 件。若 `queue_code` 已作为可用维度，查询时增加 `queue_code = 'beta'`，应得到 13 件。漏掉固定过滤，整份文件就会得到 1020 件。只在「业务含义」里写「有效」不会自动生成过滤条件。

如果 DWS 已把不同状态合并且 ADS 不含状态列，可以在 DWD 先统一有效性，或在 DWS 分别计算有效件数、总件数。需要按状态切换分析时，就把状态保留为维度，并同步调整粒度检查。

### 指标如何版本化

`Registry.save` 保存新修订，`registry_version` 留下该版定义。`Registry.publish` 将 `published_revision` 指向当前修订。指标保存时会检查目标数据集是否已发布、列是否存在、聚合参数与时间字段类型是否有效，发布和查询时还会复核。

假设今日查询使用数据集第 3 版和指标第 2 版。明天仅同步了新数据，再查可能变成「数据集 4、指标 2」。如果改变了固定过滤再发布，才会变成「数据集 4、指标 3」。**查数不同，先比较两个版本号，再比较时间范围、过滤和分组。** 更新 ADS 时如果删列或改类型，旧指标可能在下次查询校验时失败，发布前应复查依赖这些字段的指标。

## Text-to-SQL 执行过程

本项目的 Text-to-SQL 分成两段。**模型把中文问题转换成结构化查询意图，Java 根据已发布指标生成可执行的 Doris SQL。** 业务规则保存在指标定义里。模型只能选择候选指标、维度、过滤条件和日期范围，不能直接提交 SQL 文本。

### 1. 一次提问经过哪些服务

```mermaid
sequenceDiagram
    participant U as 浏览器
    participant J as Java 后端
    participant P as Python 工作流
    participant M as 推理模型
    participant D as Doris
    U->>J: 提交问题和提交键
    J-->>U: HTTP 202 与轮次编号
    J->>P: 问题、上轮条件和临时令牌
    P->>J: 请求可见数据集及已发布指标
    J-->>P: 按当前账号过滤后的元数据
    P->>M: 问题、候选指标、日期和上轮条件
    M-->>P: JSON 意图
    alt 信息不足或有歧义
        P-->>J: 澄清问题和待补充条件
    else 条件完整
        P->>J: 结构化查询命令
        J->>J: 查权限、读版本、编译和检查 SQL
        J->>D: 只读查询与绑定参数
        D-->>J: 结果行
        J-->>P: 行值、口径和版本证据
        P-->>J: 结果说明与可继承条件
    end
    U->>J: 按轮次编号轮询
    J-->>U: 状态、回答和可见结果
```

浏览器向 `POST /api/sessions/{id}/turns` 提交问题，通过 `GET /api/turns/{id}` 轮询。Java 记录属于当前用户的会话和轮次，调用 Python 的 `POST /internal/workflow`。Python 再经 `/internal/tools/metadata`、`/internal/tools/metrics`、`/internal/tools/query` 回调 Java。提交键 `submissionKey` 在同一会话中绑定同一问题，可避免网络重试创建两个轮次。

### 2. 从候选指标到 JSON 意图

[workflow.py](ai-service/warehouse_ai/workflow.py) 将问数组织成 LangGraph 节点。理解每个节点时，可以对照页面里的「执行追踪」。

| 节点 | 实际行为 |
| --- | --- |
| `understand` | 按业务时区确定今天，识别「昨天」「上月」「最近 7 天」等相对日期 |
| `retrieve` | 获取可见数据集和已发布指标。依次按名称或同义词命中长度、是否为上一轮指标、描述字符重合度排序，最多保留 32 个候选 |
| `plan` | 把候选、问题和历史条件发给模型。Pydantic 校验 JSON，再检查指标归属、维度、时间和歧义。需要澄清时直接走解释分支 |
| `execute` | 将完整的 `QueryCommand` 发给 Java，检查返回的数据集和指标是否与请求一致 |
| `repair / retry` | 仅当工具显式标记 `repairable=true` 且属于语法或方言错误时才允许一次修复，重试不能改变业务条件。默认 Doris 错误映射通常不会触发该分支 |
| `explain` | 从已返回的行值、时间区间、口径、单位和截断标记生成说明。多组结果引导用户看表格 |

这里的检索使用候选排序，无需另部署向量数据库。Java 的元数据和指标接口分别最多返回 60 个可见数据集、100 个可见指标。Python 还限制发送给模型的指标载荷大小。名称、同义词和业务含义写得明确，有助于选中正确指标。

回到「服务总量」示例。假设 `service_daily` 的数据集 ID 为 7，指标 ID 为 9，测试模型首轮返回的意图如下。实际编号由平台生成。

```json
{
  "action": "query",
  "source_id": "7",
  "metric_id": "9",
  "follow_up": false,
  "date_from": "2025-06-01",
  "date_to": "2025-06-03",
  "dimensions": ["region"]
}
```

注意三个不同的编号。同步任务里的 `sourceId` 指原始数据源，指标的 `datasetId` 指发布后的数据集，问数协议沿用 `source_id` 表示这个**已发布数据集 ID**。`metric_id` 再锁定具体计算口径。

Python 把模型意图转成工具命令，加入本轮 `request_id`，补全空列表和时间粒度。`action`、`follow_up` 属于规划阶段，不需要传给 SQL 编译器。

```json
{
  "request_id": "d7293aee-20fb-4bf6-b644-1af85e9a0296",
  "source_id": "7",
  "metric_id": "9",
  "dimensions": ["region"],
  "filters": [],
  "date_from": "2025-06-01",
  "date_to": "2025-06-03",
  "grain": null
}
```

### 3. Java 怎样编译查询

[Metrics.java](backend/src/main/java/com/warehouse/Metrics.java) 的 `compile` 先检查账号能否读取数据集 7、已发布指标 9 是否属于数据集 7，然后读取两个对象的已发布版本。下表展示 SQL 各部分的来源。

| SQL 片段 | 从何而来 |
| --- | --- |
| `FROM` | 数据集当前发布版本的 `physicalTable`，由平台定位到特定快照 |
| `SUM(total_qty) AS metric_value` | 已发布指标中的 `aggregation` 和 `field` |
| `work_date >= ? AND work_date < ?` | 指标的 `timeField` 和本轮两个日期边界 |
| 其他 `WHERE` 条件 | 指标固定过滤与本轮允许的维度筛选，具体值另行绑定 |
| `GROUP BY region` | 本轮 `dimensions`，必须属于指标允许的维度 |
| `ORDER BY region` | 编译器按分组表达式排序，便于稳定显示和比对 |
| `LIMIT 501` | 最多展示 500 行，额外读取一行判断是否截断 |

整理换行后的 SQL 模板如下。表名后缀只用于示意。这里的问号是 JDBC 参数占位符，可在结果页「SQL 与统计口径」中看到同类模板。

```sql
SELECT `region`, SUM(`total_qty`) AS `metric_value`
FROM `warehouse`.`ads_service_daily_0123456789abcdef01234567`
WHERE `work_date` >= ? AND `work_date` < ?
GROUP BY `region`
ORDER BY `region`
LIMIT 501
```

绑定的参数依次是 `2025-06-01` 和 `2025-06-03`。结果为北区 48、南区 72。若用户只看北区，意图中的临时过滤可写成 `{"field":"region","operator":"=","value":"北区"}`，编译器会增加一个条件和一个绑定值。选择分组会改变输出行结构，添加筛选会减少参与计算的数据。

### 4. 时间、追问与澄清

同一会话中，Java 选取最近一次 `SUCCESS`、`CLARIFY` 或 `NO_DATA` 的可见上下文。「按天呢？」在测试替身中会产生 `follow_up=true` 和 `grain="day"`。工作流沿用原指标、日期、区域维度，编译器把 `DATE_TRUNC(work_date, 'day')` 加入投影、分组和排序，输出列名为 `stat_period`。原来两行变成四行，件数总和仍是 120。

| 条件或问题 | 处理方式 |
| --- | --- |
| 「上月」与「最近 7 天」 | 上月按上一个自然月计算，最近 7 天包含今天。识别出唯一相对区间后，按选中指标的时区复算 |
| 时间字段为 `DATE` | 直接用业务日期比较，右边界不含当天 |
| 时间字段为 `TIMESTAMP` | 将业务时区的日期零点换算为 UTC 后过滤。按非 UTC 业务时区分组时先 `CONVERT_TZ` 再 `DATE_TRUNC` |
| 没有指定本轮时间粒度 | 回退到指标默认粒度。两处都留空才按整个区间合计 |
| 指标重名、维度不支持、只有一端日期、显式要求按天却未给范围 | 工作流可返回 `CLARIFY`，用户在当前会话补充条件 |
| 追问切换到其他指标 | 可继承时间范围和时间粒度，原指标的维度与过滤不直接沿用 |

例如上海时区的 `2025-06-01` 零点对应 UTC 的 `2025-05-31 16:00:00`。如果数据是 UTC 时间戳，直接按 UTC 的 6 月 1 日零点过滤会漏掉北京时间当天最早的 8 小时。对应测试见 [MetricCompilerTest.java](backend/src/test/java/com/warehouse/MetricCompilerTest.java)。

### 5. 查询边界与结果可信度

| 环节 | 限制 |
| --- | --- |
| 模型输入与输出 | 模型看到问题、上轮条件和候选指标等信息。提示要求输出 `query` 或 `clarify`，契约拒绝多余字段。查询结果行供内部工作流解释，不追加到外部模型提示 |
| 账号与会话 | 工具请求绑定 `request_id`、内部服务密钥及短期令牌。Java 核验账号启用状态、数据集权限和会话所有权 |
| 字段与条件 | 在线问数单轮选一个指标，最多 8 个分组维度、10 条动态筛选，`IN` 列表最多 50 项。模型提出的动态筛选限可用维度，日期通过专用字段传递 |
| SQL 结构 | [SqlGuard.java](backend/src/main/java/com/warehouse/SqlGuard.java) 用 JSQLParser 检查语法树，限制单个只读 `SELECT`、目标表、列、函数和行数。在线不开放 JOIN、CTE 和子查询。离线模型另由 Spark Catalyst 规则检查 |
| 时间与资源 | 默认 Java 轮次截止为 46 秒，Compose 中 Python 工作流预算 43 秒，Doris 单次在线查询最多约 8 秒，同时最多 4 个查询。每轮工具调用最多 12 次，模型和查询各最多 2 次 |
| 结果与导出 | Java 只接受与本轮数据库执行证据一致的成功状态。最多 500 行，行数据累计上限 750000 字节，单个长文本最多保留 4000 字符。导出复用已返回结果 |

**区分 0、空值和无数据。** 有记录且求和为零，结果是数值 0。比率分母为零，指标值为 `NULL`。过滤后没有任何记录时，分组查询自然返回空集合，无分组查询会加 `HAVING COUNT(*) > 0`，前端显示 `NO_DATA`。三种结果对应的业务含义不同。

## 接入业务库和真实模型

主 Compose 文件可独立部署，不需要任何测试容器。建议将学习环境与真实数据分开。首次单独部署时，使用[本地部署](#本地部署)中的生成命令，将文件名 `.env.lab` 改成 `.env`，同时将两个模型允许项改为下面的实际目标。已经有 `.env` 时保留现有密钥，只编辑必要的配置。

### 1. 配置允许连接的目标

以下示例中的 `example.com` 域名仅示范填写格式，请换成容器能够访问的实际主机。留空表示没有允许的对应外部目标。

```dotenv
WAREHOUSE_SOURCE_HOSTS=db.example.com:3306,pg.example.com:5432
MODEL_TARGETS=https://model.example.com:443
MODEL_ALLOWED_HOSTS=model.example.com
```

| 连接 | 在哪里填 | 示例 |
| --- | --- | --- |
| 业务库 | `WAREHOUSE_SOURCE_HOSTS` 及「数据源」 | 允许清单写 `db.example.com:3306`，页面主机填 `db.example.com`，端口填 `3306` |
| Java 允许的模型目标 | `MODEL_TARGETS` | `https://model.example.com:443`，包含端口，不带 `/v1` |
| Python 允许的模型主机 | `MODEL_ALLOWED_HOSTS` | `model.example.com`，只写主机名 |
| 实际请求的模型基地址 | 「推理模型」 | `https://model.example.com/v1`，按服务商的兼容路径填写 |

如果和学习环境共用一台机器，先按[停止方法](#停止重启与备份)执行学习项目的 `down` 释放端口与网段，或给新环境同时分配不同的端口、Doris 子网及 FE、BE 地址。仅换 Compose 项目名不能解决固定网段冲突。

```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

修改允许清单后重新执行 `docker compose up -d`，让 Compose 使用新环境变量重建受影响的服务。首次启动仍需完成管理员初始化。初始化脚本默认创建 `warehouse` 和 `warehouse_stage` 两个库，并分别为读写账号授权。

### 2. 接入数据库

在「数据源」填写库类型、主机、端口、数据库、用户名和密码。PostgreSQL 可指定 Schema。先测试，再用「表与预览」确认主键、列名和类型，然后把示例中的 CSV 输入换成数据库输入，在同步任务中填写 `表名` 或 `schema.table`。

- Java 负责测试与预览，Spark 负责批量读取。两个容器都要能访问源库。容器里的 `127.0.0.1` 指向容器自身。若数据库在 Docker Desktop 宿主机，可在该环境支持时使用 `host.docker.internal` 并将对应地址和端口列入允许清单。
- 使用专用只读采集账号。MySQL 只授予目标表的 `SELECT`。PostgreSQL 按需授予目标库的 `CONNECT`、Schema 的 `USAGE` 和目标表的 `SELECT`。源端密码和模型密钥由平台使用 AES-256-GCM 加密保存。
- 新业务建议先全量跑通并核对源表，再使用具备稳定更新时间和排序键的新任务验证增量。关联前确认两边的业务日期、时区、主键和粒度。

### 3. 接入真实推理模型

选择支持 OpenAI Chat Completions 接口和 `response_format={"type":"json_object"}` 的服务。在「推理模型」填写基地址、实际模型名、API Key、超时和时区，测试连接后保存。更换服务主机、协议或端口时需要重新填写对应密钥。

连接测试验证服务能否按要求返回 JSON。要验证业务理解，还需拿已知答案复测。建议先问「2025 年 6 月 1 日到 6 月 2 日这两天，各区域的服务总量是多少」，检查日期上界是否为 6 月 3 日，再问「只看北区呢」，检查是否变成 48 件。最后换一个未授权账号确认无法取得结果。

启用外部推理前，检查问题、候选指标描述、同义词及历史条件是否允许发送到该服务。对外提供网页时使用 HTTPS 入口并开启 `SECURE_COOKIES=true`。内部工具接口、数据库端口和共享运行目录应保留在受控网络内。

## 源码导读

### 先找到入口，再跟一条请求

从根目录看，`frontend/` 负责浏览器界面，`backend/` 是 Java 服务，`ai-service/` 是问数工作流，`warehouse-jobs/` 是 Spark 作业。`deploy/warehouse/` 负责数仓环境的构建和初始化，`tests/` 存放业务样例，`docs/` 收录接口与历史验收记录。

第一次读源码可先跟两条路径。入仓从 `Warehouse.start` 看到 `WarehouseJob.pipeline`，再回到 `Warehouse.finish`。问数从 `Conversations.ask` 看到 `Workflow.plan`，再沿工具回调找到 `Metrics.compile` 和 `Doris.execute`。

| 想弄清的问题 | 从哪里开始读 | 重点看什么 |
| --- | --- | --- |
| 页面有哪些配置项 | [App.vue](frontend/src/App.vue) → [resources.ts](frontend/src/resources.ts) → [AdminWorkspace.vue](frontend/src/views/AdminWorkspace.vue) | 菜单权限、字段名、表单如何生成请求体 |
| 请求如何登录和鉴权 | [api.ts](frontend/src/api.ts) → [Identity.java](backend/src/main/java/com/warehouse/Identity.java) → [Endpoints.java](backend/src/main/java/com/warehouse/Endpoints.java) | Cookie、CSRF、角色与路由 |
| 如何保存源和历史版本 | [Sources.java](backend/src/main/java/com/warehouse/Sources.java) → [Registry.java](backend/src/main/java/com/warehouse/Registry.java) | 上传、元数据预览、保存修订、发布指针 |
| 点击运行后发生了什么 | [Warehouse.java](backend/src/main/java/com/warehouse/Warehouse.java) → [Dolphin.java](backend/src/main/java/com/warehouse/Dolphin.java) → [启动脚本](deploy/warehouse/run-warehouse.sh) | `start`、`attachWatermark`、`submit`、`observe`、`finish` |
| 一行数据如何加工 | [Manifest.scala](warehouse-jobs/src/main/scala/com/dataagent/warehouse/Manifest.scala) → [SourceReader.scala](warehouse-jobs/src/main/scala/com/dataagent/warehouse/SourceReader.scala) → [WarehouseJob.scala](warehouse-jobs/src/main/scala/com/dataagent/warehouse/WarehouseJob.scala) | 清单校验、读取和类型转换、快照合并、`pipeline`、`checkQuality` |
| 哪些 SQL 能运行 | [StepSql.scala](warehouse-jobs/src/main/scala/com/dataagent/warehouse/StepSql.scala) · [SqlGuard.java](backend/src/main/java/com/warehouse/SqlGuard.java) · [ReferenceQuery.java](backend/src/main/java/com/warehouse/ReferenceQuery.java) | 分别负责离线模型、在线查询、管理员基准 SQL，允许范围不同 |
| 一句话如何选指标 | [ChatView.vue](frontend/src/views/ChatView.vue) → [Conversations.java](backend/src/main/java/com/warehouse/Conversations.java) → [AiClient.java](backend/src/main/java/com/warehouse/AiClient.java) → [app.py](ai-service/warehouse_ai/app.py) | 轮次、工具令牌、截止时间、工作流入口 |
| 如何理解「按天呢」 | [contracts.py](ai-service/warehouse_ai/contracts.py) · [workflow.py](ai-service/warehouse_ai/workflow.py) · [periods.py](ai-service/warehouse_ai/periods.py) · [clients.py](ai-service/warehouse_ai/clients.py) | `Intent`、`conditions`、`accept_intent`、相对时间和模型提示 |
| SQL 和结果在哪里产生 | [Metrics.java](backend/src/main/java/com/warehouse/Metrics.java) → [Doris.java](backend/src/main/java/com/warehouse/Doris.java) → [TurnCard.vue](frontend/src/views/TurnCard.vue) | `compile`、`execute`、参数绑定、结果截断与展示 |

### 数据和接口速查

平台 MySQL 的表结构由 [Flyway 初始迁移](backend/src/main/resources/db/migration/V1__platform.sql) 和 [调度字段迁移](backend/src/main/resources/db/migration/V2__scheduler_trigger.sql) 建立。排查时先确认自己拿到的是哪类 ID。

| 线索 | 关键表 | 对应接口 |
| --- | --- | --- |
| 用户 ID、数据集 ID | `account`、`dataset_grant` | `GET /api/admin/users/{id}/grants` |
| 任务 ID、运行编号 | `warehouse_run`、`warehouse_watermark` | `POST /api/admin/jobs/{id}/runs`、`GET /api/admin/runs/{id}` |
| 数据集或指标 ID、修订号 | `registry`、`registry_version` | `GET /api/admin/datasets/{id}/versions`、`GET /api/admin/metrics/{id}/versions` |
| 会话 ID、轮次 ID、请求编号 | `chat_session`、`chat_turn`、`platform_audit` | `GET /api/sessions/{id}/turns`、`GET /api/turns/{id}`、`GET /api/admin/audit` |

调试写接口时，先获取 `GET /api/auth/csrf`，携带返回的 `headerName`、`token` 和同一会话的 Cookie。登录后重新获取令牌。前端已封装这段逻辑。完整请求格式见 [平台 API](docs/API.md) 和 [Java 与 Python 内部协议](ai-service/contract/README.md)。

## 构建与验收

### 按模块检查

使用 Compose 体验项目可以跳过本节。修改源码时再安装对应模块的本地工具。Java 和 Spark 构建使用 JDK 17、Maven 3.9 系列，Python 使用 uv 和锁文件，前端使用 Node 24 和仓库指定的 pnpm。以下各组命令从仓库根目录执行。

```bash
mvn -B -ntp -f backend/pom.xml verify
mvn -B -ntp -f warehouse-jobs/pom.xml clean verify
```

```bash
cd ai-service
uv lock --check
uv run --locked pytest -q
cd ..
```

```bash
cd frontend
pnpm install --frozen-lockfile
pnpm build
pnpm test:browser
cd ..
```

- Java 的 `PlatformIT` 需要显式设置 `WAREHOUSE_IT_DB_URL`、`WAREHOUSE_IT_DB_USER`、`WAREHOUSE_IT_DB_PASSWORD`，只能指向允许 Flyway 写入的空白隔离库。Spark 的 JDBC 附加测试配置见 [数仓作业说明](warehouse-jobs/README.md)。
- 前端浏览器测试依赖本机 Chrome 或 Chromium，可设置 `BROWSER_EXECUTABLE` 指向浏览器可执行文件。它使用 API 替身验证交互，真实入仓需要下方的端到端检查。

### 在独立学习环境跑自动验收

[acceptance.py](ai-service/tests/acceptance.py) 会修改模型配置、导入样例、创建账号、授予和撤销权限。**只在隔离的学习环境运行。** 下文复用前面已初始化的 `warehouse-lab` 和模型替身。脚本会为样例生成独立后缀，可以与手工教程的数据集共存。

在同一终端设置 `WAREHOUSE_E2E_ADMIN_USERNAME` 和 `WAREHOUSE_E2E_ADMIN_PASSWORD`，使用学习环境的管理员账号。脚本会先检查是否已初始化，空白环境还需设置 `WAREHOUSE_E2E_BOOTSTRAP_TOKEN`，其值取自该环境的 `BOOTSTRAP_TOKEN`。

**Windows PowerShell** 可以从弹窗或终端读取登录凭据。

```powershell
$labCredential = Get-Credential -Message "输入学习环境的平台管理员账号和密码"
$env:WAREHOUSE_E2E_ADMIN_USERNAME = $labCredential.UserName
$env:WAREHOUSE_E2E_ADMIN_PASSWORD = $labCredential.GetNetworkCredential().Password
```

**Bash** 可以交互读取，密码不回显。

```bash
read -r -p 'Admin username: ' WAREHOUSE_E2E_ADMIN_USERNAME
read -r -s -p 'Admin password: ' WAREHOUSE_E2E_ADMIN_PASSWORD
echo
export WAREHOUSE_E2E_ADMIN_USERNAME WAREHOUSE_E2E_ADMIN_PASSWORD
```

然后任选一种验收方式。下面都以默认网页端口 8080 为例。验收完成后关闭该终端或清除凭据环境变量。

**文件方式**使用脚本自带的两套小 CSV，区别于教程中的 46 行文件。通过真实 HTTP 接口创建数据源、模型、任务、指标和会话。

```bash
cd ai-service
uv run --locked python tests/acceptance.py --base-url http://127.0.0.1:8080 --model-mode stub --seed-fixtures --fixture-source csv
cd ..
```

**数据库方式**需要在 `.env.lab` 将 `WAREHOUSE_SOURCE_HOSTS` 设置为 `fixture-mysql:3306,fixture-postgres:5432`，保留测试模型允许项，再从根目录启动两种测试源。

```bash
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f tests/compose.sources.yaml -f ai-service/tests/compose.model-stub.yaml up -d --build
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f tests/compose.sources.yaml -f ai-service/tests/compose.model-stub.yaml ps -a
```

等 `fixture-mysql`、`fixture-postgres` 健康并确认网页仍能登录，再运行下面的命令。`--exercise-inputs` 覆盖跨库关联、补数和后续增量。`--exercise-recovery` 会故意制造一次质量失败，检查旧版仍可用，再恢复模型并重跑。

```bash
cd ai-service
uv run --locked python tests/acceptance.py --base-url http://127.0.0.1:8080 --model-mode stub --seed-fixtures --fixture-source jdbc --exercise-inputs --exercise-recovery
cd ..
```

| 数据与验收项 | 预期结果 | 如何理解 |
| --- | --- | --- |
| [处理量 CSV](ai-service/tests/fixtures/workflow_counts.csv) | 20 件 | 仅累计 `accepted` 的 7 与 13 |
| [信号 CSV](ai-service/tests/fixtures/signal_readings.csv) | 13.00 分 | 对 `verified` 的 11.50 和 14.50 求均值，排除 999 |
| [MySQL 基准](tests/mysql/baseline.sql) | L1 为 27.50、L2 为 8.25，合计 35.75 | 只看 2025 年 6 月 UTC。全部 6 行合计为 139.25 |
| [PostgreSQL 基准](tests/postgres/baseline.sql) | 北坡 30、谷地 7，合计 37 | 同样按 2025 年 6 月过滤 |
| 跨库关联 | `matched_count` 合计 140 | 两套样例按日期左关联，命中的访客数为 11 + 24 + 6 + 99。此项验证关联过程，使用全部匹配日期 |
| 补数与常规增量 | 分别读入 4 行、0 行，快照均为 6 行 | 区分本批读取与累计快照，检查重复重放 |
| 故障与权限 | 失败未切换版本，撤权后历史结果和 CSV 不可用 | 同时检查取消、重复提交、模型异常和会话隔离 |

脚本为了验证连通性和边界，大部分模型按原主键直接透传字段。本教程单独用 `GROUP BY` 演示粒度变化。更多运行选项见[验收指南](ai-service/tests/README.md)。[历史验收记录](docs/VERIFICATION.md) 说明了当时的版本、镜像条件和替身测试范围。外部真实模型需要使用部署方自己的端点复核。

## 排错与维护

### 按现象选择检查位置

以下是学习环境的日志命令。若启动了数据库验收环境，后续命令也要在两个 `-f` 之间加上 `-f tests/compose.sources.yaml`。常规部署使用 `docker compose logs --tail 100 服务名`。

```bash
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml logs --tail 100 backend mysql frontend
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml logs --tail 100 doris-fe warehouse-doris-init doris-be
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml logs --tail 100 dolphinscheduler warehouse-scheduler-init
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml logs --tail 100 ai-service model-stub
```

| 现象 | 先查什么 | 下一步 |
| --- | --- | --- |
| 命令不认识 `include` 或连接不到引擎 | `docker compose version`、`docker version` | 使用支持 `include` 的 Compose，确认 Docker Desktop 已启动并处于 Linux 模式 |
| 页面 502 或加载失败 | `ps -a`、两个初始化容器退出码、`backend` 日志 | 等待依赖就绪，检查平台 MySQL、Flyway 和密钥长度。后端重建后仍 502 可重启前端 |
| Doris BE 无法启动 | AVX2、内存、网段、宿主机文件句柄和 `vm.max_map_count` | 检查 BE 日志。如日志提示映射数量不足，可按原项目建议将 Linux 宿主机 `vm.max_map_count` 调整到 2000000。Docker Desktop 要检查其 Linux VM |
| 上传返回 413 | [Nginx 配置](frontend/nginx.conf) 与 [Spring 配置](backend/src/main/resources/application.yaml) | Nginx 默认限制整个请求为 `32m`，Spring 单文件限制 `128MB`、请求限制 `129MB`。先使用低于入口限制的小文件，调整上限后重建相关服务 |
| 测试连接成功，运行却失败 | Spark 日志、源库允许清单、字段映射和主键 | 检查 Worker 网络、大小写、类型、字段是否多出或缺失，特别是 CSV 的表头与分隔符 |
| 作业长期排队或无回执 | 调度实例、`scheduler.json`、运行目录 | 确认调度容器和 Java 共享 `/work` 且 UID/GID 10001 可读写。用 `runId` 查 `spark.log` |
| 任务失败后看不到新版 | `quality`、`exceptions`、`lineage` | 找到第一个失败步骤。修改定义后新建运行，未改配置的临时故障可以重试 |
| `NO_PUBLISHED`、`DENIED` 或一直要求澄清 | 登录账号、数据集授权、指标发布版本及名称 | 核对数据集和指标均已发布，用户有当前授权，测试替身问句包含精确名称或同义词 |
| `MODEL_ERROR` 或连接失败 | 模型配置是否保存、两个允许清单、模型名和 JSON 能力 | 学习模式检查是否叠加了替身服务。真实服务检查地址、密钥、配额和返回格式 |
| `NO_DATA`、数值为零或统计偏差 | 日期上下界、时区、固定过滤、时间粒度和版本 | 用已知样例日期重试，回到 CSV 对账。用 2025 年样例问「昨天」通常查不到数据 |
| `QUERY_ERROR` 或 `TIMEOUT` | 请求编号、执行追踪、查询审计和服务日志 | 确认字段未变、Doris 可用，减少分组维度或缩短时间范围 |
| 重启后无法解密 | 原 `MASTER_KEY` 和数据卷 | 恢复与密文配套的原密钥，勿用新密钥直接替换 |

### 停止、重启与备份

只使用 CSV 的学习环境，可以用下面的命令停止并移除容器和网络，保留具名卷。

```bash
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f ai-service/tests/compose.model-stub.yaml down
```

如果还启用了 JDBC 测试源，使用包含全部 Compose 文件的命令。

```bash
docker compose -p warehouse-lab --env-file .env.lab -f compose.yaml -f tests/compose.sources.yaml -f ai-service/tests/compose.model-stub.yaml down
```

再次启动用同一套 `up -d` 参数。**需要保留数据时不要加 `-v`**。平台状态依赖 `platform_mysql`、`runtime`、`doris-fe-meta`、`doris-be-data` 和 `scheduler-state` 等卷。后端重启后需要重新登录，已保存的会话和配置仍在平台库中。

备份前暂停新入仓和问数，等活动批次结束。备份平台 MySQL，并为 Doris FE 元数据、BE 数据、共享目录及调度状态保留一致快照。密钥单独妥善保存。恢复后先确认旧发布版本指向的物理表仍可查询，再执行已知基准。

当前没有自动过期清理历史 Doris 快照的机制。规划容量时要计算历史版本、异常表和运行文件的增长，清理前确认当前发布、历史回滚和增量依赖的上一份 ODS 均不受影响。单机单副本适合学习和验收，正式环境还需要单独设计容灾、容量与并发策略。

## 学完后做三个小实验

| 实验 | 动手改什么 | 如何判断理解正确 |
| --- | --- | --- |
| 改变分组 | 同一会话先按区域问前两天，再追问「按天呢？」 | 两行变四行，合计仍为 120。能指出 SQL 多出的分组表达式 |
| 验证质量门槛 | 只在学习环境把 ADS 的最小和最大行数都改为 41，再运行。随后恢复 40 并新运行 | 故意失败时旧物理表和发布版本保持可用，修复成功后切换新版 |
| 新增一个指标 | 在 DWS 计算单笔最大值，ADS 输出新列，重跑后发布相应 MAX 指标 | 全部样例最大单笔为 41 件，出现在 6 月 20 日的南区。当天全区总量为 70 件，两者含义不同 |
