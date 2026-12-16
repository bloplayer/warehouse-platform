package com.dataagent.warehouse

import com.dataagent.warehouse.Manifest._
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.NumericType
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel

import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.StandardCopyOption.{ATOMIC_MOVE, REPLACE_EXISTING}
import java.nio.file.StandardOpenOption.{APPEND, CREATE, WRITE}
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.time.Instant
import scala.collection.mutable
import scala.util.control.NonFatal

object WarehouseJob {
  private def log(directory: Path, message: String): Unit = {
    val line = s"${Instant.now()} $message${System.lineSeparator()}"
    Files.write(directory.resolve("spark.log"), line.getBytes(UTF_8), CREATE, APPEND)
  }

  def main(args: Array[String]): Unit = {
    if (args.length != 1 || !runIdPattern.pattern.matcher(args(0)).matches()) {
      System.err.println("运行编号无效")
      sys.exit(2)
    }
    val root = Paths.get(sys.env.getOrElse("WAREHOUSE_RUN_ROOT", "/work/runs")).toRealPath()
    val directory = root.resolve(args(0)).toRealPath()
    demand(directory.getParent == root, "运行目录超出指定范围")
    val lockFile = directory.resolve("running.lock")
    val channel = FileChannel.open(lockFile, CREATE, WRITE)
    val lock = channel.tryLock()
    if (lock == null) {
      channel.close()
      System.err.println(s"${args(0)} 已被另一工作进程接管")
      sys.exit(3)
    }
    val code = try execute(directory, args(0)) finally {
      lock.release();
      channel.close()
    }
    if (code != 0) sys.exit(code)
  }

  private def execute(directory: Path, runId: String): Int = {
    val resultPath = directory.resolve("result.json")
    if (Files.exists(resultPath)) {
      val prior = json.readTree(resultPath.toFile)
      demand(text(prior, "runId") == runId, "现有运行回执与目录不一致")
      return if (text(prior, "status") == "SUCCEEDED") 0 else 1
    }
    val receipt = json.createObjectNode().put("runId", runId)
    val acceptedAt = Instant.now()
    receipt.put("startedAt", acceptedAt.toString)
    val evidence = receipt.putArray("quality")
    var spark: Option[SparkSession] = None
    try {
      val job = load(directory.resolve("job.json"), runId)
      val session = SparkSession.builder().appName(s"Warehouse-$runId")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.caseSensitive", "true")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.sql.shuffle.partitions", sys.env.getOrElse("WAREHOUSE_SHUFFLE_PARTITIONS", "4"))
        .config("spark.task.maxFailures", "1")
        .config("spark.speculation", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.redaction.regex", "(?i)secret|password|token|access[.]?key|url|jdbc")
        .config("spark.sql.redaction.options.regex", "(?i)secret|password|token|url|jdbc")
        .getOrCreate()
      spark = Some(session)
      session.sparkContext.setLogLevel("WARN")
      receipt.put("sparkApplicationId", session.sparkContext.applicationId)
      log(directory, s"runId=$runId sparkApplicationId=${session.sparkContext.applicationId}")
      receipt.put("dataset", job.dataset)
      receipt.put("sourceCutoff", (if (job.inputs.forall(_.cursor.nonEmpty)) job.end else acceptedAt).toString)
      receipt.put("windowEnd", job.end.toString)
      job.start.foreach(start => receipt.put("windowStart", start.toString))
      pipeline(job, session, directory, receipt, evidence, acceptedAt)
      receipt.put("status", "SUCCEEDED")
      log(directory, s"runId=$runId status=SUCCEEDED")
      0
    } catch {
      case NonFatal(error) =>
        val safe = error match {
          case expected: JobFailure => expected.getMessage
          case sparkError: SparkThrowable => Option(sparkError.getErrorClass).getOrElse("SPARK_EXECUTION_ERROR")
          case sqlError: java.sql.SQLException =>
            val state = Option(sqlError.getSQLState).filter(_.matches("[A-Z0-9]{5}")).map(s => s" ($s)").getOrElse("")
            "数据仓库或业务数据库连接、查询或写入失败" + state
          case _: java.io.IOException => "无法读取输入或写入运行文件"
          case _: IllegalArgumentException => "运行参数或配置无效"
          case _ => "数仓任务执行失败"
        }
        receipt.put("status", "FAILED")
        receipt.put("error", safe)
        log(directory, s"runId=$runId failed=${error.getClass.getSimpleName} detail=$safe")
        1
    } finally {
      spark.foreach { session =>
        try session.stop()
        catch {
          case NonFatal(_) => log(directory, s"runId=$runId Spark resource cleanup failed")
        }
      }
      receipt.put("completedAt", Instant.now().toString)
      val staging = directory.resolve("result.pending")
      json.writerWithDefaultPrettyPrinter().writeValue(staging.toFile, receipt)
      Files.move(staging, resultPath, ATOMIC_MOVE, REPLACE_EXISTING)
    }
  }

  private def record(evidence: ArrayNode, name: String, kind: String, columns: Seq[String],
                     actual: String, passes: Boolean): Unit = {
    val item = evidence.addObject().put("object", name).put("kind", kind).put("actual", actual).put("passed", passes)
    val fields = item.putArray("columns")
    columns.foreach(fields.add(_))
  }

  private def checkQuality(step: Step, frame: DataFrame, rows: Long, evidence: ArrayNode,
                           storeExceptions: (DataFrame, Long) => Unit): Unit = {
    val mandatory = if (step.grain.nonEmpty) Seq(
      Rule("NOT_NULL", step.grain, "", "", None, None),
      Rule("UNIQUE", step.grain, "", "", None, None)) else Seq.empty
    val rules = mandatory ++ step.quality
    rules.foreach { rule =>
      val checked = if (rule.column.nonEmpty) Seq(rule.column) else rule.columns
      demand(checked.forall(frame.columns.contains), s"${step.name} 的质量规则引用了不存在的字段")
      val violation = rule.kind match {
        case "NOT_NULL" => Some(frame.filter(rule.columns.map(c => col(c).isNull).reduce(_ || _)))
        case "UNIQUE" =>
          val keys = frame.groupBy(rule.columns.map(col): _*).agg(count(lit(1)).as("_warehouse_count"))
            .filter(col("_warehouse_count") > 1).as("duplicates")
          val data = frame.as("items")
          val matching = rule.columns.map(c => data(c).eqNullSafe(keys(c))).reduce(_ && _)
          Some(data.join(keys, matching, "left_semi"))
        case _ => None
      }
      val value = rule.kind match {
        case "NOT_NULL" | "UNIQUE" => violation.map(rows => BigDecimal(rows.count()))
        case "ROW_COUNT" => Some(BigDecimal(rows))
        case "AGGREGATE" =>
          demand(frame.schema(rule.column).dataType.isInstanceOf[NumericType], s"${step.name} 聚合质量规则需要数值字段")
          val c = col(rule.column)
          val aggregate = rule.operation match {
            case "SUM" => sum(c)
            case "MIN" => min(c)
            case "MAX" => max(c)
            case "AVG" => avg(c)
          }
          Option(frame.agg(aggregate.cast("string").as("_warehouse_value")).head().getString(0)).map(BigDecimal(_))
      }
      val ok = rule.kind match {
        case "NOT_NULL" | "UNIQUE" => value.contains(BigDecimal(0))
        case _ => value.exists(v => rule.lower.forall(v >= _) && rule.upper.forall(v <= _))
      }
      record(evidence, step.name, rule.kind, checked, value.map(_.toString).getOrElse("NULL"), ok)
      if (!ok) violation.foreach { rows =>
        storeExceptions(rows.withColumn("_reason", lit(rule.kind)), value.get.toLong)
      }
      demand(ok, s"${step.name} 未通过 ${rule.kind} 质量规则")
    }
  }

  private def pipeline(job: Job, spark: SparkSession, directory: Path, result: ObjectNode, evidence: ArrayNode,
                       captured: Instant): Unit = {
    val source = new SourceReader(spark, directory)
    val doris = new DorisStore(spark)
    val persisted = mutable.ArrayBuffer.empty[DataFrame]
    val ready = mutable.Set.empty[String]
    val odsTables = result.putObject("odsTables")
    val exceptions = result.putObject("exceptions")
    val stageTables = result.putObject("stageTables")
    val watermarks = result.putObject("watermarks")
    val lineage = result.putArray("lineage")

    def keep(frame: DataFrame): DataFrame = {
      val cached = frame.persist(StorageLevel.MEMORY_AND_DISK)
      persisted += cached
      cached
    }

    def stageName(layer: String, label: String): String = nameFor(layer, label, job.runId)

    val allNames = job.inputs.map(i => stageName("ODS", i.name)) ++ job.steps.map { step =>
      stageName(step.layer, if (step.name == job.publication) job.dataset else step.name)
    }
    demand(allNames.distinct.size == allNames.size, "同一运行内物理表名称冲突，请调整逻辑名称")

    try {
      job.inputs.foreach { input =>
        log(directory, s"runId=${job.runId} operation=SOURCE_READ_STARTED object=${input.name}")
        val (incoming, invalidExpr) = source.fresh(input, job, captured)
        val fresh = keep(incoming.withColumn("_warehouse_invalid", invalidExpr).drop("_bad_cast"))
        val malformed = fresh.filter(col("_warehouse_invalid")).drop("_warehouse_invalid")
        val invalidRows = malformed.count()
        log(directory, s"runId=${job.runId} operation=SOURCE_READ_COMPLETED object=${input.name}")
        val clean = fresh.filter(!col("_warehouse_invalid")).drop("_warehouse_invalid")
        val currentTable = stageName("ODS", input.name)
        val raw = fresh.drop("_warehouse_invalid")
        val complete = if (input.mode != "INCREMENTAL") raw else input.previousOds.map { previous =>
          demand(previous.startsWith(s"ods_${input.name.take(32)}_") && previous != currentTable,
            "上次 ODS 快照与当前数据源不匹配")
          val previousFrame = doris.read(previous)
          val mapped = input.fields.map(f => col(f.name).cast(f.dataType).as(f.name))
          val history = previousFrame.select((mapped ++ Seq(col("_source"), col("_batch_id"),
            col("_ingested_at").cast("timestamp"), col("_raw"))): _*)
          val identity = (input.primaryKey ++ input.cursor.toSeq.flatMap(c => Seq(c.timestampField, c.keyField)) :+ "_raw").distinct
          history.join(raw.select(identity.map(col): _*).distinct(), identity, "left_anti").unionByName(raw)
        }.getOrElse(raw)
        val snapshot = keep(complete)
        val total = snapshot.count()
        log(directory, s"runId=${job.runId} operation=ODS_WRITE_STARTED object=${input.name} rows=$total")
        doris.write(currentTable, snapshot, total)
        odsTables.put(input.name, currentTable)
        record(evidence, input.name, "SOURCE_VALID", input.primaryKey, invalidRows.toString, invalidRows == 0)
        if (invalidRows > 0) {
          val table = stageName("ERR", input.name)
          doris.write(table, malformed.withColumn("_reason", lit("字段转换失败或主键、游标为空")), invalidRows)
          exceptions.put(input.name, table)
          throw new JobFailure(s"${input.name} 存在无法转换的字段或空主键、游标")
        }
        val curated = if (input.primaryKey.isEmpty) snapshot else {
          val versionFields = (input.primaryKey ++ input.cursor.toSeq.flatMap(c => Seq(c.timestampField, c.keyField)) :+ "_batch_id").distinct
          val conflict = snapshot.groupBy(versionFields.map(col): _*).agg(countDistinct(col("_raw")).as("_versions"))
            .filter(col("_versions") > 1).drop("_versions")
          val conflicting = snapshot.join(conflict, versionFields, "left_semi")
          val conflicts = conflicting.count()
          record(evidence, input.name, "SOURCE_KEY_CONFLICT", input.primaryKey, conflicts.toString, conflicts == 0)
          if (conflicts > 0) {
            val table = stageName("ERR", input.name)
            doris.write(table, conflicting.withColumn("_reason", lit("同一批次、主键和游标对应不同记录")), conflicts)
            exceptions.put(input.name, table)
            throw new JobFailure(s"${input.name} 的同批次主键和游标对应多个记录")
          }
          val ordering = input.cursor.toSeq.map(c => col(c.timestampField).desc) ++
            Seq(col("_ingested_at").desc, col("_batch_id").desc, sha2(col("_raw"), 256).desc)
          val rank = Window.partitionBy(input.primaryKey.map(col): _*).orderBy(ordering: _*)
          snapshot.withColumn("_warehouse_rank", row_number().over(rank)).filter(col("_warehouse_rank") === 1)
            .drop("_warehouse_rank")
        }
        curated.createOrReplaceTempView(input.name)
        ready += input.name
        if (input.mode == "INCREMENTAL" && job.start.isEmpty) input.cursor.foreach { cursor =>
          val best = clean.select(col(cursor.timestampField), col(cursor.keyField))
            .orderBy(col(cursor.timestampField).desc, col(cursor.keyField).desc).take(1).headOption
            .map(row => Mark(row.getAs[Timestamp](0).toInstant, row.get(1).asInstanceOf[java.lang.Number].longValue()))
          best.orElse(input.watermark).foreach { mark =>
            watermarks.putObject(input.name).put("timestamp", mark.timestamp.toString).put("key", mark.key.toString)
          }
        }
        lineage.addObject().put("object", input.name).put("layer", "ODS").put("physicalTable", currentTable)
          .put("rows", total).put("batchRows", fresh.count())
        log(directory, s"runId=${job.runId} layer=ODS object=${input.name} rows=$total")
      }

      var pending = job.steps
      while (pending.nonEmpty) {
        val eligible = pending.filter(_.dependsOn.forall(ready.contains))
        demand(eligible.nonEmpty, "步骤依赖存在循环")
        eligible.foreach { step =>
          StepSql.validate(step.sql, step.dependsOn.toSet)
          val params = step.params ++ Map("window_start" -> job.start.map(s => Timestamp.from(microsCeiling(s))).orNull,
            "window_end" -> Timestamp.from(microsCeiling(job.end)))
          val frame = spark.sql(step.sql, params)
          val fields = frame.schema.fields
          val names = fields.map(c => alias(c.name)).toSeq
          demand(names.nonEmpty && names.distinct == names, s"${step.name} 的输出字段为空或重名")
          if (step.expectedSchema.nonEmpty) {
            val expected = step.expectedSchema.map(f => f.name -> f.dataType).toMap
            val actual = fields.map(f => f.name -> f.dataType).toMap
            demand(expected.forall { case (name, kind) => actual.get(name).contains(kind) } &&
              (step.driftPolicy == "ALLOW_ADDITIONS" || expected.keySet == actual.keySet), s"${step.name} 的输出结构发生漂移")
          }
          val output = keep(frame)
          val count = output.count()
          checkQuality(step, output, count, evidence, (rejected, rows) => {
            val table = stageName("ERR", step.name)
            doris.write(table, rejected, rows)
            exceptions.put(step.name, table)
          })
          val published = step.name == job.publication
          val physicalTable = stageName(step.layer, if (published) job.dataset else step.name)
          doris.write(physicalTable, output, count, publication = published)
          stageTables.put(step.name, physicalTable)
          val edge = lineage.addObject().put("object", step.name).put("layer", step.layer).put("version", step.version)
            .put("physicalTable", physicalTable).put("rows", count).put("writeMode", step.writeMode)
          step.dependsOn.foreach(edge.withArray("dependsOn").add(_))
          step.grain.foreach(edge.withArray("grain").add(_))
          output.createOrReplaceTempView(step.name)
          ready += step.name
          log(directory, s"runId=${job.runId} layer=${step.layer} object=${step.name} rows=$count")
          if (published) {
            result.put("physicalTable", physicalTable).put("rows", count)
            val schema = result.putArray("columns")
            fields.foreach(c => schema.addObject().put("name", c.name).put("type", c.dataType.sql))
          }
        }
        pending = pending.filterNot(s => ready(s.name))
      }
    } finally persisted.reverseIterator.foreach(_.unpersist())
  }
}
