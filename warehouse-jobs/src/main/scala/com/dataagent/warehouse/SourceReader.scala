package com.dataagent.warehouse

import com.dataagent.warehouse.Manifest._
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.spec.{GCMParameterSpec, SecretKeySpec}
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

private[warehouse] final class SourceReader(spark: SparkSession, runDirectory: Path,
                                             inputDirectory: Path = Paths.get(sys.env.getOrElse("WAREHOUSE_INPUT_ROOT", "/work/uploads"))) {
  private val bounds = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)

  private def qname(value: String): String = s"`${value.replace("`", "``")}`"
  private def jdbcIdentifier(value: String, mysql: Boolean): String = {
    demand(value.nonEmpty && value.length <= 128 && !value.exists(_.isControl), "数据库标识符无效")
    val quote = if (mysql) "`" else "\""
    quote + value.replace(quote, quote + quote) + quote
  }

  private def inside(base: Path, path: Path, message: String): Path = {
    val canonical = (if (path.isAbsolute) path else base.resolve(path)).toRealPath()
    demand(canonical.startsWith(base) && canonical != base, message)
    canonical
  }

  private def password(ref: String): String = {
    demand(ref.nonEmpty, "业务数据库缺少加密凭据引用")
    val path = inside(runDirectory, Paths.get(ref), "业务库凭据超出运行目录")
    demand(Files.isRegularFile(path) && Files.size(path) <= 16384, "业务库凭据文件无效")
    val key = Base64.getDecoder.decode(sys.env.getOrElse("MASTER_KEY", ""))
    try {
      demand(key.length == 32, "未配置有效的仓库主密钥")
      val bytes = Base64.getDecoder.decode(new String(Files.readAllBytes(path), UTF_8).trim)
      demand(bytes.length >= 28, "业务库凭据格式无效")
      val cipher = Cipher.getInstance("AES/GCM/NoPadding")
      cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, bytes.take(12)))
      new String(cipher.doFinal(bytes.drop(12)), UTF_8)
    } catch {
      case failure: JobFailure => throw failure
      case NonFatal(_) => throw new JobFailure("业务库凭据解密失败")
    } finally {
      java.util.Arrays.fill(key, 0.toByte)
    }
  }

  private def jdbc(input: Input, job: Job): DataFrame = {
    val mysql = input.kind == "MYSQL"
    val protocol = if (mysql) "mysql" else "postgresql"
    demand(input.url.startsWith(s"jdbc:$protocol://"), "采集连接协议与数据源类型不一致")
    val endpoint = URI.create(input.url.stripPrefix("jdbc:"))
    val port = if (endpoint.getPort >= 0) endpoint.getPort else if (mysql) 3306 else 5432
    val host = Option(endpoint.getHost).getOrElse("")
    val path = Option(endpoint.getRawPath).getOrElse("")
    demand(host.nonEmpty && port > 0 && port <= 65535 && path.length > 1 && !path.drop(1).contains('/') &&
      endpoint.getUserInfo == null && endpoint.getRawQuery == null && endpoint.getRawFragment == null,
      "采集连接地址无效")
    val allowed = sys.env.getOrElse("WAREHOUSE_SOURCE_HOSTS", "").split(',').map(_.trim.toLowerCase(java.util.Locale.ROOT)).toSet
    demand(allowed.contains(s"$host:$port".toLowerCase(java.util.Locale.ROOT)), "采集连接地址未获部署策略授权")
    val relation = input.table.split("\\.", -1).toSeq
    demand(relation.nonEmpty && relation.size <= 2, "源表必须是表名或命名空间加表名")
    val table = relation.map(jdbcIdentifier(_, mysql)).mkString(".")
    val source = input.fields.map(f => f.name -> f.source).toMap
    val predicate = input.cursor.map { cursor =>
      val ts = jdbcIdentifier(source(cursor.timestampField), mysql)
      val key = jdbcIdentifier(source(cursor.keyField), mysql)
      def literal(value: Instant): String = s"TIMESTAMP '${bounds.format(value)}'"
      val start = job.start.map(s => s"$ts >= ${literal(microsCeiling(s))}").toSeq
      val lower = if (input.mode == "INCREMENTAL" && job.start.isEmpty) input.watermark.map { mark =>
        val time = literal(mark.timestamp)
        s"($ts > $time OR ($ts = $time AND $key > ${mark.key}))"
      }.toSeq else Seq.empty
      val conditions = (Seq(s"$ts < ${literal(microsCeiling(job.end))}") ++ start ++ lower).mkString(" AND ")
      s" WHERE (($conditions) OR $ts IS NULL OR $key IS NULL)"
    }.getOrElse("")
    val reader = spark.read.format("jdbc")
      .option("driver", if (mysql) "com.mysql.cj.jdbc.Driver" else "org.postgresql.Driver")
      .option("url", input.url)
      .option("user", input.user)
      .option("password", password(input.passwordRef))
      .option("dbtable", s"(SELECT * FROM $table$predicate) warehouse_source")
      .option("fetchsize", if (mysql) "0" else "1000")
      .option("queryTimeout", "120")
      .option("numPartitions", "1")
    if (mysql) reader.option("connectTimeout", "10000").option("socketTimeout", "130000")
      .option("allowMultiQueries", "false").option("allowLoadLocalInfile", "false")
      .option("connectionTimeZone", "UTC").option("forceConnectionTimeZoneToSession", "true")
      .option("sessionVariables", "transaction_read_only=ON,max_execution_time=120000")
      .option("useCursorFetch", "true").option("fetchsize", "1000")
    else reader.option("connectTimeout", "10").option("socketTimeout", "130")
      .option("options", "-c TimeZone=UTC -c default_transaction_read_only=on -c statement_timeout=120000")
    reader.load()
  }

  private def filesystem(input: Input): DataFrame = {
    val base = inputDirectory.toRealPath()
    val path = inside(base, Paths.get(input.path), "采集文件超出指定的输入目录")
    demand((input.kind == "PARQUET" && Files.isDirectory(path)) || Files.isRegularFile(path), "采集路径不是受支持的文件")
    if (Files.isDirectory(path)) {
      val tree = Files.walk(path)
      try demand(!tree.iterator().asScala.exists(Files.isSymbolicLink), "采集目录包含符号链接")
      finally tree.close()
    }
    val reader = spark.read
    if (input.kind == "CSV") reader.option("header", input.csvHeader.toString).option("sep", input.delimiter)
      .option("mode", "FAILFAST").option("encoding", "UTF-8").option("multiLine", "true").csv(path.toString)
    else reader.option("mergeSchema", "true").parquet(path.toString)
  }

  def fresh(input: Input, job: Job, captured: Instant): (DataFrame, Column) = {
    val jdbcSource = input.kind == "MYSQL" || input.kind == "POSTGRESQL"
    val raw = if (jdbcSource) jdbc(input, job) else filesystem(input)
    val columns = raw.columns.toSet
    val declared = input.fields.map(_.source).toSet
    demand(declared.subsetOf(columns), s"${input.name} 缺少配置中的源字段")
    demand(input.driftPolicy != "FAIL" || declared == columns, s"${input.name} 出现未声明的源字段")
    demand(columns.size == raw.columns.length, s"${input.name} 存在重复的源字段")
    val mapped = input.fields.map { field =>
      expr(s"TRY_CAST(${qname(field.source)} AS ${field.dataType.sql})").as(field.name)
    }
    val badCasts = input.fields.map { field =>
      col(qname(field.source)).isNotNull && expr(s"TRY_CAST(${qname(field.source)} AS ${field.dataType.sql})").isNull
    }.reduce(_ || _)
    val projected = raw.select((mapped ++ Seq(lit(input.name).as("_source"), lit(job.runId).as("_batch_id"),
      lit(Timestamp.from(captured)).as("_ingested_at"),
      to_json(struct(raw.columns.map(c => col(qname(c))): _*), Map("ignoreNullFields" -> "false")).as("_raw"),
      badCasts.as("_bad_cast"))): _*)
    val required = (input.primaryKey ++ input.cursor.toSeq.flatMap(c => Seq(c.timestampField, c.keyField))).distinct
    val invalid = required.map(c => col(c).isNull).foldLeft(col("_bad_cast"))(_ || _)
    val bounded = if (jdbcSource) projected else input.cursor.map { cursor =>
      val ts = col(cursor.timestampField)
      val key = col(cursor.keyField)
      val start = job.start.map(s => ts >= lit(Timestamp.from(microsCeiling(s)))).getOrElse(lit(true))
      val lower = if (input.mode == "INCREMENTAL" && job.start.isEmpty) input.watermark.map { mark =>
        val time = lit(Timestamp.from(mark.timestamp))
        (ts > time) || ((ts === time) && (key > lit(mark.key)))
      }.getOrElse(lit(true)) else lit(true)
      projected.filter(((ts < lit(Timestamp.from(microsCeiling(job.end)))) && start && lower) || invalid)
    }.getOrElse(projected)
    (bounded, invalid)
  }
}
