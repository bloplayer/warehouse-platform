# 本次验收记录

工作区为 `D:\Projects\DataAgent\warehouse-platform`。构建缓存、临时数据库、验收环境文件在该工作区的 `.tmp`。验收数据通过显式命令或测试导入。

| 验收项 | 实际状态 | 执行证据 |
| --- | --- | --- |
| 前端构建与交互 | 通过 | `pnpm install --offline --frozen-lockfile`、`pnpm build`、`pnpm test:browser`。真实 Chrome 配合 API 替身覆盖初始化、登录、源表预览、结果表、ECharts、CSV、取消和撤权。Linux Dockerfile 构建通过，首页、Vite 静态资源和 Nginx 转发的 Java API 均返回 HTTP 200 |
| Java 构建 | 通过 | Corretto 17.0.21.1 下运行 `mvn -B -o -ntp -f backend/pom.xml verify`。8 个单元测试覆盖参考 SQL 编译、基准数值比较、SQL 白名单、UTC 日期边界、CSV 安全、CSV 文件预览和 Parquet 表结构 |
| 平台数据库与权限 | 通过 | 在空白 MySQL 8.0.34 数据库运行 Java 17 的 `mvn -f backend/pom.xml verify`，实际执行 Flyway V1、V2，验证初始化、登录、停用、来源预览、结果归属、撤权及 CSV 拒绝。历史结果样本由测试直接写入，验证对象为权限检查 |
| Java 服务和重启 | 通过 | 在隔离库上以 Java 17 启动实际 JAR。HTTP health、Cookie/CSRF 登录、创建会话后重启并重新登录，配置与会话仍可读取 |
| PostgreSQL 真实来源 | 通过 | 在 PostgreSQL 16.16 实例预览 `conservation.reservation`，并以采集账号执行基准 SQL。预期北坡 30、谷地 7 |
| Spark 作业与真实读取 | 通过 | `mvn -B -o -ntp -f warehouse-jobs/pom.xml verify`，6 测试通过。Spark 3.5.8 实际读取 MySQL、PostgreSQL、CSV、Parquet。增量窗口用例中 MySQL 3 行、和 35.75，PostgreSQL 2 行、和 31。文件清洗聚合为 3 行、和 20 |
| Python 工作流与调用契约 | 通过 | `uv lock --check --offline`、`uv run --locked pytest -q`，17 测试通过。FastAPI 容器的健康和已认证模型测试接口已连接实际运行的模型替身 |
| Docker Compose 配置 | 通过静态检查 | `docker compose --env-file .env.example -f compose.yaml -f tests/compose.sources.yaml -f ai-service/tests/compose.model-stub.yaml config --quiet` |
| 完整 Compose 启动 | 分批通过，整套待验收 | Docker Desktop Linux Engine 29.6.2 已启动。前端、Java、平台 MySQL、两种测试源、Python、模型替身、调度器和 Doris FE/BE 均已启动。后端、前端与调度镜像已从项目 Dockerfile 构建。BE 使用经 SHA-512 校验的 Apache Doris 3.0.8 发布包和同版本 FE 基础镜像。Doris 初始化脚本成功建库，在线账号可访问发布库且被拒绝读取暂存库。初次全栈镜像拉取遇到公共镜像加速器限流，分批使用官方注册表获取镜像 |
| DolphinScheduler 提交与 Spark 启动 | 通过 | 真实调度服务完成项目、租户、工作流与令牌初始化。MySQL 探测批次由平台提交，调度实例 `1` 启动 Spark 应用 `local-1796728303685`。当时 BE 未启动，批次在产生首张 ODS 表前失败并回传终态 |
| Doris 入仓与发布 | 两套数据库四层通过 | 批次 3c0a5927-7711-401c-af0f-98e96f83cc44 的 MySQL 源数据 6 行已实际写入 Doris 并完成 ODS、DWD、DWS、ADS，质量通过。制造 ADS 质量失败后旧发布指针与物理表保持可用，修复后重跑成功。PostgreSQL 批次 c573ad7e-52d5-45e1-bb62-c9acb26745d6 共 5 行，四层全部成功 |
| 问数链路与 ADS 数值 | 模型替身端到端通过 | 实际执行下方 JDBC 与恢复命令，退出码 0。MySQL 分组合计 27.50、8.25，PostgreSQL 分组合计 30、7。通过日期区间、追问、空结果、CSV、撤权、历史隔离、模型故障、取消和重复提交检查 |
| 外部真实模型 | 待验证 | 需要部署方提供可访问的模型地址、模型名和 API Key |
| 跨库关联、补数与并发 | 通过 | 隔离 JDBC 端到端脚本追加 `--exercise-inputs`，跨库关联质量基准为 140，指定窗口重读 4 行，后续增量读取 0 行，两次快照保持 6 行。两个账号并发查询、澄清和模型超时检查通过 |
| 空卷安装和重启 | 通过（本地 BE 镜像） | 使用独立 Compose 项目、空数据卷和网络执行 `up -d --build`，首次初始化管理员并验证空列表，重启 MySQL 和 Java 后会话恢复。BE 采用校验后的同版本 Apache 发布包构建。默认 BE 镜像拉取受配置的镜像加速服务限流 |
| 空卷完整回归 | 通过（模型替身） | 在独立空卷启动后运行 `--exercise-inputs --exercise-recovery`。MySQL 运行 `666eceaf-6e89-4a33-868b-3bf36f407673` 与 PostgreSQL 运行 `4a4b972f-c2a0-4d01-ba32-7cb7fa614216` 均完成四层发布。参考 SQL、人工基准 139.25、跨库关联、补数、恢复和问数检查通过，脚本退出码为 0 |
| 最新源码回归 | 通过 | Java 8 个单元测试通过，Spark 5 个测试通过、1 个需要额外环境变量的 JDBC 测试跳过。独立真实 JDBC 场景由上面的端到端检查覆盖。前端 `pnpm build` 和 `pnpm test:browser` 通过，锁定摘要的前端和 Python Docker 镜像构建通过 |

## 端到端验证入口

参考 [启动和验收说明](../README.md) 准备独立 env，然后从仓库根目录执行。

```bash
docker compose -p warehouse-acceptance --env-file .env.acceptance \
  -f compose.yaml -f tests/compose.sources.yaml -f ai-service/tests/compose.model-stub.yaml up -d --build
docker compose -p warehouse-acceptance --env-file .env.acceptance \
  -f compose.yaml -f tests/compose.sources.yaml -f ai-service/tests/compose.model-stub.yaml ps -a
cd ai-service
uv run --locked python tests/acceptance.py --base-url http://127.0.0.1:8080 \
  --model-mode stub --seed-fixtures --fixture-source jdbc --exercise-recovery --exercise-inputs
```

Doris 与 Spark 端到端检查覆盖两个业务库、四层加工、发布后按日期和维度汇总、CSV、追问、空结果、错模型与撤权。真实模型参数独立配置，运行细节见 [验收脚本说明](../ai-service/tests/README.md)。
