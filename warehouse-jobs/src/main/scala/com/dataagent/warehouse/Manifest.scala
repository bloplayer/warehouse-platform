package com.dataagent.warehouse

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.types._

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.time.Instant
import scala.collection.JavaConverters._

private[warehouse] final class JobFailure(message: String) extends RuntimeException(message)

private[warehouse] object Manifest {
  val json = new ObjectMapper()
  val logical = "[a-z][a-z0-9_]{0,63}".r
  val physical = "[a-z][a-z0-9_]{0,100}".r
  val runIdPattern = "[A-Za-z0-9][A-Za-z0-9_-]{0,127}".r
  val metadata = Seq("_source", "_batch_id", "_ingested_at", "_raw")

  case class Field(name: String, dataType: DataType, source: String)
  case class Mark(timestamp: Instant, key: Long)
  case class Cursor(timestampField: String, keyField: String)
  case class Input(name: String, kind: String, url: String, user: String, passwordRef: String,
                   path: String, table: String, fields: Seq[Field], primaryKey: Seq[String],
                   cursor: Option[Cursor], mode: String, watermark: Option[Mark], previousOds: Option[String],
                   driftPolicy: String, csvHeader: Boolean, delimiter: String)
  case class Rule(kind: String, columns: Seq[String], column: String, operation: String,
                  lower: Option[BigDecimal], upper: Option[BigDecimal])
  case class Step(name: String, layer: String, sql: String, dependsOn: Seq[String], grain: Seq[String],
                  quality: Seq[Rule], version: String, expectedSchema: Seq[Field], driftPolicy: String,
                  params: Map[String, Any], writeMode: String)
  case class Job(runId: String, start: Option[Instant], end: Instant, inputs: Seq[Input], steps: Seq[Step],
                 dataset: String, publication: String)

  def demand(condition: Boolean, message: String): Unit = if (!condition) throw new JobFailure(message)
  def alias(value: String): String = {
    demand(logical.pattern.matcher(value).matches(), "逻辑名称必须由小写字母、数字和下划线组成")
    value
  }
  def checkedPhysical(value: String): String = {
    demand(physical.pattern.matcher(value).matches(), "物理表名称无效")
    value
  }
  def nameFor(layer: String, alias: String, runId: String): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(runId.getBytes(UTF_8))
    s"${layer.toLowerCase(java.util.Locale.ROOT)}_${alias.take(32)}_${digest.take(12).map(b => f"${b & 0xff}%02x").mkString}"
  }
  def microsCeiling(value: Instant): Instant = {
    val remainder = value.getNano % 1000
    if (remainder == 0) value else value.plusNanos(1000L - remainder)
  }
  def text(node: JsonNode, name: String, default: String = ""): String = {
    val value = node.path(name)
    if (value.isNull || value.isMissingNode) default else value.asText()
  }
  def items(node: JsonNode, name: String): Seq[JsonNode] = {
    val value = node.path(name)
    if (value.isNull || value.isMissingNode) Seq.empty
    else {
      demand(value.isArray, s"$name 必须是数组")
      value.elements().asScala.toVector
    }
  }
  def names(node: JsonNode, name: String): Seq[String] = items(node, name).map(x => alias(x.asText()))
  def nonempty(node: JsonNode, name: String): Option[JsonNode] = Option(node.get(name)).filterNot(_.isNull)
  def dataType(sql: String): DataType = {
    val upper = sql.trim.toUpperCase(java.util.Locale.ROOT)
    val decimal = "DECIMAL\\(([0-9]{1,2}),\\s*([0-9]{1,2})\\)".r
    upper match {
      case "STRING" => StringType
      case "BOOLEAN" => BooleanType
      case "INT" | "INTEGER" => IntegerType
      case "BIGINT" | "LONG" => LongType
      case "FLOAT" => FloatType
      case "DOUBLE" => DoubleType
      case "DATE" => DateType
      case "TIMESTAMP" => TimestampType
      case decimal(p, scale) if p.toInt >= 1 && p.toInt <= 38 && scale.toInt <= p.toInt => DecimalType(p.toInt, scale.toInt)
      case _ => throw new JobFailure("字段类型不受支持")
    }
  }
  private def fields(node: JsonNode, name: String): Seq[Field] = {
    val all = items(node, name).map { item =>
      val target = alias(text(item, "name"))
      Field(target, dataType(text(item, "type")), text(item, "source", target))
    }
    demand(all.map(_.name).distinct.size == all.size, "字段名称重复")
    all
  }
  private def mark(value: JsonNode): Mark = Mark(Instant.parse(text(value, "timestamp")), text(value, "key").toLong)
  private def policy(node: JsonNode): String = {
    val mode = text(node, "driftPolicy", "FAIL")
    demand(Set("FAIL", "ALLOW_ADDITIONS").contains(mode), "未知的结构漂移策略")
    mode
  }
  private def input(node: JsonNode, window: JsonNode): Input = {
    val kind = text(node, "kind")
    val mode = text(node, "mode", "FULL")
    val cols = fields(node, "schema")
    val keys = names(node, "primaryKey")
    val columns = cols.map(c => c.name -> c.dataType).toMap
    val cursor = nonempty(node, "cursor").map { c =>
      val ts = alias(text(c, "timestampField"))
      val key = alias(text(c, "keyField"))
      demand(columns.get(ts).contains(TimestampType), "增量时间字段必须是 TIMESTAMP")
      demand(columns.get(key).exists(t => t == LongType || t == IntegerType), "增量排序字段必须是整数")
      Cursor(ts, key)
    }
    demand(Set("MYSQL", "POSTGRESQL", "CSV", "PARQUET").contains(kind), "未知的数据源类型")
    demand(Set("FULL", "INCREMENTAL").contains(mode), "未知的采集模式")
    demand(cols.nonEmpty && cols.size <= 250 && cols.map(_.source).distinct.size == cols.size, "字段映射不能为空或重复")
    demand(cols.forall(c => c.source.nonEmpty && c.source.length <= 128 && !c.source.exists(_.isControl)), "源字段名称无效")
    demand(keys.distinct == keys && keys.forall(columns.contains), "主键字段无效")
    demand(mode != "INCREMENTAL" || (cursor.nonEmpty && keys.nonEmpty), "增量采集需要主键和可比较的时间游标")
    val separator = text(node, "delimiter", ",")
    demand(separator.length == 1 && !"\r\n\u0000\"".contains(separator), "CSV 分隔符无效")
    val watermark = nonempty(node, "watermark").orElse(nonempty(window, "watermark")).map(mark)
    val previous = nonempty(node, "previousOds").filterNot(_.asText().isEmpty).map(v => checkedPhysical(v.asText()))
    demand(mode != "INCREMENTAL" || watermark.isEmpty || previous.nonEmpty, "有历史游标的增量任务缺少上次 ODS 快照")
    Input(alias(text(node, "name")), kind, text(node, "url"), text(node, "user"), text(node, "passwordRef"),
      text(node, "path"), text(node, "table"), cols, keys, cursor, mode, watermark, previous,
      policy(node), node.path("csvHeader").asBoolean(true), separator)
  }
  private def rule(node: JsonNode): Rule = {
    def limit(name: String): Option[BigDecimal] = nonempty(node, name).map(n => BigDecimal(n.asText()))
    val kind = text(node, "kind")
    val columns = names(node, "columns")
    val operation = text(node, "operation", "SUM")
    val lower = limit("min")
    val upper = limit("max")
    val column = text(node, "column")
    demand(lower.forall(l => upper.forall(l <= _)), "质量规则最小值不能大于最大值")
    kind match {
      case "NOT_NULL" | "UNIQUE" => demand(columns.nonEmpty && columns.distinct == columns, "质量规则缺少字段")
      case "ROW_COUNT" => demand(lower.nonEmpty || upper.nonEmpty, "行数规则至少需要一个边界")
      case "AGGREGATE" =>
        alias(column)
        demand(Set("SUM", "MIN", "MAX", "AVG").contains(operation), "聚合检查不支持该操作")
        demand(lower.nonEmpty || upper.nonEmpty, "聚合检查至少需要一个边界")
      case _ => throw new JobFailure("未知的质量规则")
    }
    Rule(kind, columns, column, operation, lower, upper)
  }
  private def step(node: JsonNode): Step = {
    val query = text(node, "sql")
    val layer = text(node, "layer")
    val grain = names(node, "grain")
    val deps = names(node, "dependsOn")
    val mode = text(node, "writeMode", "SNAPSHOT")
    val version = text(node, "version", "1")
    demand(Set("DWD", "DWS", "ADS").contains(layer), "未知的处理层")
    demand(query.nonEmpty && query.length <= 65536, "步骤 SQL 为空或过长")
    demand(grain.distinct == grain && (layer == "DWD" || grain.nonEmpty), "DWS 和 ADS 步骤必须指定唯一粒度字段")
    demand(deps.nonEmpty && deps.distinct == deps, "步骤依赖为空或重复")
    demand(mode == "SNAPSHOT", "步骤当前只支持快照写入")
    demand(version.nonEmpty && version.length <= 64, "步骤版本无效")
    val params = nonempty(node, "params").map { value =>
      demand(value.isObject, "步骤参数必须是对象")
      value.fields().asScala.map { entry =>
        val v = entry.getValue
        demand(v.isValueNode, "步骤参数必须是标量")
        val typed: Any = if (v.isNull) null else if (v.isBoolean) v.booleanValue()
        else if (v.isIntegralNumber && v.canConvertToLong) v.longValue()
        else if (v.isNumber) v.decimalValue() else v.asText()
        alias(entry.getKey) -> typed
      }.toMap
    }.getOrElse(Map.empty[String, Any])
    demand(!params.keySet.exists(Set("window_start", "window_end")), "窗口参数保留给运行时")
    Step(alias(text(node, "name")), layer, query, deps, grain, items(node, "quality").map(rule),
      version, fields(node, "expectedSchema"), policy(node), params, mode)
  }

  def load(path: Path, expectedId: String): Job = {
    demand(Files.size(path) <= 2 * 1024 * 1024, "任务清单过大")
    val root = json.readTree(path.toFile)
    demand(text(root, "runId") == expectedId, "运行编号与目录不一致")
    val window = root.path("window")
    val start = nonempty(window, "start").filterNot(_.asText().isEmpty).map(n => Instant.parse(n.asText()))
    val end = Instant.parse(text(window, "end"))
    demand(start.forall(_.isBefore(end)), "任务日期范围无效")
    val inputs = items(root, "inputs").map(input(_, window))
    val steps = items(root, "steps").map(step)
    val names = inputs.map(_.name) ++ steps.map(_.name)
    demand(inputs.nonEmpty && inputs.size <= 20 && steps.size <= 60 && names.distinct == names,
      "任务必须有数据源，且数据源与步骤名称不得重复")
    val pub = root.path("publication")
    val published = alias(text(pub, "step"))
    demand(steps.exists(s => s.name == published && s.layer == "ADS"), "发布步骤必须指向 ADS")
    val layers = inputs.map(_.name -> 0).toMap ++ steps.map(s => s.name -> Seq("ODS", "DWD", "DWS", "ADS").indexOf(s.layer))
    steps.foreach(s => demand(s.dependsOn.forall(d => layers.get(d).exists(_ <= layers(s.name)) && d != s.name), "步骤依赖不存在或跨层倒置"))
    Job(expectedId, start, end, inputs, steps, alias(text(pub, "dataset")), published)
  }
}
