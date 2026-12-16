package com.dataagent.warehouse

import com.dataagent.warehouse.Manifest._
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import java.sql.{DriverManager, Statement}
import java.util.Properties

private[warehouse] final class DorisStore(spark: SparkSession) {
  private val host = sys.env.getOrElse("DORIS_HOST", "doris-fe")
  private val queryPort = sys.env.getOrElse("DORIS_QUERY_PORT", "9030").toInt
  private val httpPort = sys.env.getOrElse("DORIS_HTTP_PORT", "8030").toInt
  private val database = alias(sys.env.getOrElse("DORIS_DATABASE", "warehouse"))
  private val stageDatabase = alias(sys.env.getOrElse("DORIS_STAGE_DATABASE", "warehouse_stage"))
  private val user = sys.env.getOrElse("DORIS_WRITER_USER", "warehouse_writer")
  private val password = sys.env.getOrElse("DORIS_WRITER_PASSWORD", "")
  private val replicas = sys.env.getOrElse("DORIS_REPLICAS", "1").toInt
  private val buckets = sys.env.getOrElse("DORIS_BUCKETS", "4").toInt
  private val syntheticKey = "_warehouse_row_id"

  demand(host.matches("[a-zA-Z0-9.-]+") && queryPort > 0 && queryPort <= 65535 && httpPort > 0 && httpPort <= 65535,
    "Doris 服务地址配置无效")
  demand(password.nonEmpty && replicas > 0 && replicas <= 9 && buckets > 0 && buckets <= 128, "Doris 写入配置不完整")
  demand(database != stageDatabase, "Doris 暂存库必须独立于问数库")

  private def withStatement[T](f: Statement => T): T = {
    val options = new Properties()
    options.setProperty("user", user)
    options.setProperty("password", password)
    options.setProperty("connectTimeout", "10000")
    options.setProperty("socketTimeout", "130000")
    options.setProperty("allowMultiQueries", "false")
    options.setProperty("allowLoadLocalInfile", "false")
    options.setProperty("sslMode", "DISABLED")
    val conn = DriverManager.getConnection(s"jdbc:mysql://$host:$queryPort/$database", options)
    try {
      val statement = conn.createStatement()
      try {
        statement.setQueryTimeout(120)
        f(statement)
      } finally statement.close()
    } finally conn.close()
  }

  private def ddlType(value: DataType): String = value match {
    case StringType => "STRING"
    case BooleanType => "BOOLEAN"
    case ByteType => "TINYINT"
    case ShortType => "SMALLINT"
    case IntegerType => "INT"
    case LongType => "BIGINT"
    case FloatType => "FLOAT"
    case DoubleType => "DOUBLE"
    case DateType => "DATE"
    case TimestampType | TimestampNTZType => "DATETIME(6)"
    case d: DecimalType => s"DECIMAL(${d.precision},${d.scale})"
    case _ => throw new JobFailure("输出的字段类型无法持久化，请显式转换为常用标量类型")
  }

  private def field(name: String): String = {
    demand(name.matches("[a-z_][a-z0-9_]{0,63}"), "输出字段名称无效")
    s"`$name`"
  }
  private def table(name: String, namespace: String): String = s"`$namespace`.`${checkedPhysical(name)}`"
  private def options(name: String, namespace: String): Map[String, String] = Map(
    "doris.table.identifier" -> s"$namespace.${checkedPhysical(name)}",
    "doris.fenodes" -> s"$host:$httpPort",
    "user" -> user,
    "password" -> password,
    "doris.request.retries" -> "1",
    "doris.request.connect.timeout.ms" -> "10000",
    "doris.request.read.timeout.ms" -> "120000",
    "doris.request.query.timeout.s" -> "120"
  )

  def read(name: String): DataFrame = {
    // DATETIME snapshots encode UTC wall time. Align the JDBC and Spark sessions before decoding them.
    spark.read.format("jdbc")
      .option("url", s"jdbc:mysql://$host:$queryPort/$stageDatabase")
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("dbtable", table(name, stageDatabase))
      .option("user", user).option("password", password)
      .option("connectionTimeZone", "UTC").option("forceConnectionTimeZoneToSession", "true")
      .option("connectTimeout", "10000").option("socketTimeout", "130000").option("queryTimeout", "120")
      .load().drop(syntheticKey)
  }

  def write(name: String, frame: DataFrame, expectedRows: Long, publication: Boolean = false): Unit = {
    val namespace = if (publication) database else stageDatabase
    val physicalTable = table(name, namespace)
    val columns = frame.schema.fields.map(c => s"${field(c.name)} ${ddlType(c.dataType)} NULL")
    demand(columns.nonEmpty && columns.length <= 252 && !frame.columns.contains(syntheticKey), "输出字段数不受支持")
    val definition = (s"`$syntheticKey` VARCHAR(64) NOT NULL" +: columns).mkString(", ")
    withStatement { statement =>
      // A previous worker may have died before the atomically written completion receipt.
      statement.execute(s"DROP TABLE IF EXISTS $physicalTable")
      statement.execute(s"""CREATE TABLE $physicalTable ($definition) ENGINE=OLAP
                            |DUPLICATE KEY(`$syntheticKey`) DISTRIBUTED BY HASH(`$syntheticKey`) BUCKETS $buckets
                            |PROPERTIES ("replication_num" = "$replicas")""".stripMargin)
    }
    if (expectedRows > 0) {
      val hash = sha2(to_json(struct(frame.columns.map(c => col(field(c))): _*), Map("ignoreNullFields" -> "false")), 256)
      val prepared = frame.select((hash.as(syntheticKey) +: frame.columns.map(c => col(field(c))).toSeq): _*)
      prepared.write.format("doris").options(options(name, namespace)).mode(SaveMode.Append)
        .option("doris.write.fields", prepared.columns.mkString(","))
        .option("doris.sink.properties.format", "json")
        .option("doris.sink.properties.strict_mode", "true")
        .option("doris.sink.properties.max_filter_ratio", "0")
        .option("doris.sink.max-retries", "0")
        .save()
    }
    val actual = withStatement { statement =>
      val rs = statement.executeQuery(s"SELECT COUNT(*) FROM $physicalTable")
      try { rs.next(); rs.getLong(1) } finally rs.close()
    }
    demand(actual == expectedRows, "Doris 持久化行数与 Spark 结果不一致")
  }
}
