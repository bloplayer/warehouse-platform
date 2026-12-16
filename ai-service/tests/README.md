# 问数端到端验收

在隔离的仓库部署中使用 `ai-service/tests/compose.model-stub.yaml` 启动模型替身。该文件通过 Compose `-f` 参数叠加在根目录配置之后。模型连接地址为 `http://model-stub:8016/v1`，模型名称为 `acceptance-stub`。将 `model-stub` 加入部署允许的模型主机列表。验收默认使用本文件夹专用模型键 `warehouse-test-model-key`。

准备 `WAREHOUSE_E2E_ADMIN_USERNAME`、`WAREHOUSE_E2E_ADMIN_PASSWORD`，首次初始化还需 `WAREHOUSE_E2E_BOOTSTRAP_TOKEN`。在 `ai-service` 下运行。

```bash
uv run --locked python tests/acceptance.py --base-url http://127.0.0.1:8080 --model-mode stub --seed-fixtures
```

验收通过实际 Java API 上传两套 CSV，建立不同的字段映射和数仓模型，调度 Spark 执行 ODS、DWD、DWS、ADS，等待质量校验及数据集发布，随后配置指标和普通用户授权。脚本校验模型请求的口径、Doris 实际结果、CSV、追问、无数据、模型故障、撤权历史和会话隔离。测试夹具和模型替身仅在显式验收运行中配置。

添加 `--exercise-recovery` 可以额外执行一次故意失败的 ADS 质量检查，验证失败未替换原发布版本，然后恢复模型并重跑。模型替身模式也会验证重复提交编号和问数取消。

数据库版验收需要额外叠加根目录下 `tests/compose.sources.yaml`，并将 `fixture-mysql:3306,fixture-postgres:5432` 加入业务数据源网络策略。将 `--fixture-source jdbc` 附加到验收命令即可。该路径使用各自的只读账号，验证两种驱动的元数据与主键，再经过同一套调度、发布和问数接口。使用 `tests/mysql/baseline.sql` 和 `tests/postgres/baseline.sql` 对照 2025 年 6 月（UTC）的分组值。MySQL 预期 `L1=27.50、L2=8.25`，PostgreSQL 预期 `北坡=30、谷地=7`。

空环境及重启检查使用独立部署环境。设置 `WAREHOUSE_E2E_ADMIN_USERNAME`、`WAREHOUSE_E2E_ADMIN_PASSWORD`、`WAREHOUSE_E2E_BOOTSTRAP_TOKEN` 后，在 `ai-service` 目录运行 `uv run --locked python tests/clean_smoke.py --initialize`。成功后重启平台数据库及后端，再运行 `uv run --locked python tests/clean_smoke.py`。首次调用会创建管理员和一个用于检查恢复的会话。

## 人工基准 SQL

将 `<published_workflow_table>`、`<published_signal_table>` 替换为两次任务发布的实际 Doris ADS 表标识符。以受授权的只读账号执行同一版本的物化表。

```sql
SELECT processed_on, SUM(handled_units) AS expected_count
FROM <published_workflow_table>
WHERE record_state = 'accepted'
GROUP BY processed_on;

SELECT reading_day, AVG(signal_level) AS expected_avg
FROM <published_signal_table>
WHERE validation_code = 'verified'
GROUP BY reading_day;
```

第一套预期 `2020-10-12` 为 `20` 件。第二套预期 `2020-07-20` 为 `13.00` 分。CSV 中分别额外包含 `1000` 和 `999.00` 的无效记录，用于验证固定过滤条件。

## 真实模型验收

JDBC 夹具验收可追加 `--exercise-inputs`，将 MySQL 主输入和 PostgreSQL 附加输入按日期关联，验证汇总值为 140，随后验证按时间窗口补数读取 4 行、正常增量读取 0 行，两次快照均保持 6 行。JDBC 替身验收还检查两个账号并发查询、澄清、模型故障与超时。

将真实模型地址、模型名、凭据分别放入 `WAREHOUSE_REAL_MODEL_URL`、`WAREHOUSE_REAL_MODEL_NAME`、`WAREHOUSE_REAL_MODEL_API_KEY`，并在部署网络策略中允许该主机。以下示例对已经发布并具备人工基准的指标执行真实模型问数。命令会更新平台模型设置并新建验收会话。

```bash
uv run --locked python tests/acceptance.py --base-url http://127.0.0.1:8080 --model-mode real \
  --question '查询已经发布的验收指标，使用全部历史范围' --expected 20
```

设置 `--seed-fixtures` 可改用本目录的两套夹具完成真实模型、Spark 和 Doris 的端到端验收。
