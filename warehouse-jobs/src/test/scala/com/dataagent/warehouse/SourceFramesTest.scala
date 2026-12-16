package com.dataagent.warehouse

import com.dataagent.warehouse.Manifest._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.sql.{DriverManager, Timestamp}
import java.time.Instant
import java.security.SecureRandom
import java.util.{Base64, Calendar, TimeZone}
import javax.crypto.Cipher
import javax.crypto.spec.{GCMParameterSpec, SecretKeySpec}

class SourceFramesTest {
  private def spark(folder: Path): SparkSession = {
    val session = SparkSession.builder().master("local[2]").appName("warehouse-source-fixtures")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "127.0.0.1")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.local.dir", folder.resolve("spark").toString)
      .config("spark.sql.warehouse.dir", folder.resolve("spark-warehouse").toUri.toString)
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.ansi.enabled", "true")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    session
  }

  @Test
  def csvAndParquetRespectEqualTimestampBoundaryAndProduceBaseline(@TempDir folder: Path): Unit = {
    val session = spark(folder)
    try {
      import session.implicits._
      val boundary = Instant.parse("2026-01-08T04:00:00Z")
      val later = boundary.plusSeconds(1)
      val end = boundary.plusSeconds(2)
      Files.write(folder.resolve("fixture.csv"),
        """source_id,event_time,reading
          |799,2026-01-08 04:00:00,80
          |800,2026-01-08 04:00:00,90
          |801,2026-01-08 04:00:00,8
          |900,2026-01-08 04:00:01,5
          |901,2026-01-08 04:00:02,200
          |""".stripMargin.getBytes(UTF_8))
      val parquet = folder.resolve("fixture.parquet")
      Seq((10L, Timestamp.from(boundary), 100L), (11L, Timestamp.from(later), 7L),
        (12L, Timestamp.from(end), 1000L)).toDF("reference", "measured_at", "quantity").write.parquet(parquet.toString)
      val fixtureReader = new SourceReader(session, folder, folder)
      val template = Input("first_observation", "CSV", "", "", "", "fixture.csv", "",
        Seq(Field("id", LongType, "source_id"), Field("occurred_at", TimestampType, "event_time"),
          Field("measure", LongType, "reading")), Seq("id"), Some(Cursor("occurred_at", "id")), "INCREMENTAL",
        Some(Mark(boundary, 800L)), Some("ods_first_observation_abc"), "FAIL", csvHeader = true, delimiter = ",")
      val second = template.copy(name = "second_observation", kind = "PARQUET", path = "fixture.parquet",
        fields = Seq(Field("id", LongType, "reference"), Field("occurred_at", TimestampType, "measured_at"),
          Field("measure", LongType, "quantity")), watermark = Some(Mark(boundary, 10L)))
      val spec = Job("test_1", None, end, Seq(template, second), Seq.empty, "test", "test_ads")
      Seq(template, second).foreach { input =>
        val (loaded, invalid) = fixtureReader.fresh(input, spec, end)
        assertEquals(0L, loaded.filter(invalid).count())
        loaded.filter(!invalid).createOrReplaceTempView(input.name)
      }
      val query = """WITH observations AS (
                    | SELECT id, measure FROM first_observation UNION ALL
                    | SELECT id, measure FROM second_observation)
                    | SELECT COUNT(*) AS rows, SUM(measure) AS total FROM observations""".stripMargin
      StepSql.validate(query, Set("first_observation", "second_observation"))
      val observed = session.sql(query).head()
      assertEquals(3L, observed.getLong(0))
      assertEquals(20L, observed.getLong(1))
    } finally session.stop()
  }

  @Test
  def mysqlAndPostgresPushDownIncrementalBoundsAndMatchHandCalculatedTotals(@TempDir folder: Path): Unit = {
    val mysql = sys.env.get("WAREHOUSE_TEST_MYSQL_URL")
    val postgres = sys.env.get("WAREHOUSE_TEST_POSTGRES_URL")
    assumeTrue(mysql.nonEmpty && postgres.nonEmpty, "Requires the two isolated source fixtures")
    val cipher = Cipher.getInstance("AES/GCM/NoPadding")
    val key = Base64.getDecoder.decode(sys.env("MASTER_KEY"))
    val nonce = new Array[Byte](12)
    new SecureRandom().nextBytes(nonce)
    cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce))
    val sourcePassword = sys.env("WAREHOUSE_TEST_SOURCE_PASSWORD").getBytes(UTF_8)
    val secrets = folder.resolve("source-reference")
    Files.write(secrets, Base64.getEncoder.encode(nonce ++ cipher.doFinal(sourcePassword)))
    val username = sys.env.getOrElse("WAREHOUSE_TEST_SOURCE_USER", "fixture_reader")
    val session = spark(folder)
    try {
      val reader = new SourceReader(session, folder, folder)
      val mysqlFields = Seq(Field("id", LongType, "sample_id"), Field("measured", TimestampType, "measured_at"),
        Field("lab", StringType, "lab_code"), Field("amount", DecimalType(12, 2), "amount"),
        Field("changed", TimestampType, "updated_at"))
      val pgFields = Seq(Field("id", LongType, "ref"), Field("day", DateType, "event_day"),
        Field("location", StringType, "site_name"), Field("amount", IntegerType, "visitors"),
        Field("changed", TimestampType, "changed_on"))
      val fixtures = Seq(
        ("MYSQL", mysql.get, "sample_record", "updated_at", mysqlFields, 1L, 3L, "35.75"),
        ("POSTGRESQL", postgres.get, "conservation.reservation", "changed_on", pgFields, 701L, 2L, "31")
      )
      fixtures.foreach { case (kind, url, table, changed, fields, key, countExpected, sumExpected) =>
        // A fixture initialized under the host time zone may have stored TIMESTAMP values shifted relative to its SQL literals.
        val conn = DriverManager.getConnection(url, username, new String(sourcePassword, UTF_8))
        val boundary = try {
          val query = conn.createStatement()
          try {
            query.execute(if (kind == "MYSQL") "SET SESSION time_zone = '+00:00'" else "SET TIME ZONE 'UTC'")
            val result = query.executeQuery(s"SELECT MIN($changed) FROM $table")
            try {
              result.next()
              result.getTimestamp(1, Calendar.getInstance(TimeZone.getTimeZone("UTC"))).toInstant
            } finally result.close()
          } finally query.close()
        } finally conn.close()
        val input = Input("source_fixture", kind, url, username, secrets.toString, "", table, fields, Seq("id"),
          Some(Cursor("changed", "id")), "INCREMENTAL", Some(Mark(boundary, key)),
          Some("ods_source_fixture_abc"), "FAIL", csvHeader = true, delimiter = ",")
        val cutoff = boundary.plusSeconds(1)
        val manifest = Job("jdbc_test", None, cutoff, Seq(input), Seq.empty, "test", "test_ads")
        val (rows, invalid) = reader.fresh(input, manifest, cutoff)
        assertEquals(0L, rows.filter(invalid).count())
        val result = rows.filter(!invalid).agg(count(lit(1)), sum(col("amount")).cast("string")).head()
        assertEquals(countExpected, result.getLong(0), kind)
        assertEquals(sumExpected, result.getString(1), kind)
      }
    } finally session.stop()
  }
}
