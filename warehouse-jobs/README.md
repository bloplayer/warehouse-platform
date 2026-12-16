# Spark 数仓任务

本模块使用 Scala 2.12、Spark 3.5.8 和 Apache Doris Spark Connector 26.1.0。默认 Compose 将 Spark 应用部署到 DolphinScheduler 3.2.2 的 worker 中，以 `spark-submit --master local[2]` 执行。Doris 3.0.8 提供 FE、BE、暂存库和问数库。业务库只作为采集源。

## 批次与发布

Java 将任务版本、数据源配置、处理依赖、运行窗口和质量规则写入 `/work/runs/<runId>/job.json`。DolphinScheduler 的工作流收到 `run_id` 参数后提交 Spark。DolphinScheduler 保存工作流和任务实例，Spark 原子写回 `result.json`。运行目录中的 `spark.log` 记录 Spark 应用编号、执行结果和各层行数。

- ODS 按批次保留来源、采集时间、批次号、原始 JSON 和映射过的字段。旧 ODS 快照和新增量批次合并产生新 ODS 快照。
- 数据源视图按主键去重，保留事件时间最新的记录。来自同一批次、同一主键和游标且内容冲突的记录进入异常表。DWD、DWS 和 ADS 使用显式的 SQL 和依赖。DWS、ADS 的粒度字段必须非空且唯一。
- 映射转换失败或配置字段缺失会阻止发布。结构漂移策略默认为 `FAIL`。`ALLOW_ADDITIONS` 允许额外源字段，额外字段仍保留在原始 JSON。
- Doris 以版本化的物理表保存快照。Spark 在写入后用 Doris 查询核对行数。Java 在质量检查通过后切换活跃发布版本，旧的物理版本可供回滚。非发布层和异常表存放在 `DORIS_STAGE_DATABASE`，问数账号仅能访问 `DORIS_DATABASE`。

## 增量与补跑

增量使用 UTC 时间和稳定整数键构成复合游标，窗口为 `[start, end)`。常规增量继续读取满足 `(timestamp, key) > 上次游标` 且 `timestamp < end` 的行，MySQL 和 PostgreSQL 都在源端应用条件。水位随成功发布提交。带起点的补跑读取指定窗口并合并到历史快照，保留常规增量的游标。全量任务无游标时以采集时间标记快照。

没有更新时间字段、时间回写到水位之前的记录和物理删除需要使用独立补跑或全量重建。CSV、Parquet 的遥远窗口过滤由 Spark 执行。共享文件必须位于 `/work/uploads`，配置的 JDBC 地址必须命中 `WAREHOUSE_SOURCE_HOSTS`。各输入定义的 `passwordRef` 指向运行目录内的 AES-256-GCM 密文，只有 worker 在执行时解密。

## 本地验证

```sh
mvn -f warehouse-jobs/pom.xml clean verify
```

默认验证 Spark SQL 结构校验、任务格式以及真实 Spark CSV、Parquet 读取和基准运算。Windows 使用兼容 Hadoop 的 `HADOOP_HOME` 和 `winutils.exe`。指定独立测试数据库地址后，同一组测试还会读取 `tests/mysql/source.sql` 和 `tests/postgres/source.sql` 中的种子数据。设置 `WAREHOUSE_TEST_MYSQL_URL`、`WAREHOUSE_TEST_POSTGRES_URL`、`WAREHOUSE_TEST_SOURCE_USER`、`WAREHOUSE_TEST_SOURCE_PASSWORD`、`WAREHOUSE_SOURCE_HOSTS` 和 `MASTER_KEY` 后运行同一命令。测试 URL 使用不带查询参数的 JDBC 地址。

Compose 的独立 Doris 数据/日志卷和 DolphinScheduler 文件数据库卷用于单节点开发验收。多节点部署由部署方配置生产 Doris、DolphinScheduler、Spark 和共享文件系统，并为各服务保留独立账号和资源限制。

Doris 3.0.8 镜像要求节点注册参数使用 IPv4。Compose 默认在独立的 `172.30.134.0/24` 网段分配稳定地址，Java 仍通过共享网络的 `doris-fe` 名称访问查询端口。如该网段与环境现有网络重叠，首次部署前同时设置 `DORIS_NETWORK_CIDR`、`DORIS_FE_IP` 和 `DORIS_BE_IP` 到另一个未占用的 `/24` 网段。已经初始化的集群需要按 Doris 节点变更流程迁移地址。
