package com.dataagent.warehouse

import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.Instant

class ManifestAndSqlTest {
  @Test
  def supportsCtesCorrelatedQueriesAndBoundParameters(): Unit = {
    StepSql.validate(
      """WITH filtered AS (SELECT * FROM intake WHERE occurred_at >= :window_start)
        |SELECT d.segment, SUM(d.total) AS subtotal FROM filtered d
        |WHERE EXISTS (SELECT 1 FROM valid_channels v WHERE v.code = d.channel)
        |GROUP BY d.segment""".stripMargin,
      Set("intake", "valid_channels"))
  }

  @Test
  def nestedRelationsMustBeDeclared(): Unit = {
    assertThrows(classOf[JobFailure], () =>
      StepSql.validate("SELECT id, (SELECT MAX(id) FROM private_records) AS secret FROM intake", Set("intake")))
    assertThrows(classOf[JobFailure], () =>
      StepSql.validate("WITH private_records AS (SELECT 1) SELECT * FROM alternate.intake", Set("intake")))
  }

  @Test
  def rejectsNonReadOnlyPlansAndExternalRelations(): Unit = {
    assertThrows(classOf[JobFailure], () => StepSql.validate("INSERT INTO intake SELECT 1", Set("intake")))
    assertThrows(classOf[JobFailure], () =>
      StepSql.validate("SELECT * FROM parquet.`/external/data.parquet`", Set("intake")))
    assertThrows(classOf[JobFailure], () => StepSql.validate("SELECT id FROM range(5)", Set("intake")))
  }

  @Test
  def parsesIndependentIncrementalCursorsAndVersionedSteps(@TempDir folder: Path): Unit = {
    val manifest = folder.resolve("job.json")
    val source = """
      |{
      | "runId":"job_42",
      | "window":{"end":"2026-01-10T00:00:00Z"},
      | "inputs":[{
      |  "name":"intake","kind":"PARQUET","path":"fixture.parquet","mode":"INCREMENTAL",
      |  "schema":[{"name":"id","type":"BIGINT"},{"name":"occurred_at","type":"TIMESTAMP","source":"Created At"}],
      |  "primaryKey":["id"],"cursor":{"timestampField":"occurred_at","keyField":"id"},
      |  "watermark":{"timestamp":"2026-01-08T04:00:00Z","key":"800"},"previousOds":"ods_intake_abc"
      | }],
      | "steps":[
      |  {"name":"fact","version":"3","layer":"DWD","sql":"SELECT id FROM intake","dependsOn":["intake"]},
      |  {"name":"daily","version":"2","layer":"ADS","sql":"SELECT id FROM fact","dependsOn":["fact"],"grain":["id"]}
      | ],
      | "publication":{"dataset":"demo","step":"daily"}
      |}
      |""".stripMargin
    Files.write(manifest, source.getBytes(UTF_8))
    val parsed = Manifest.load(manifest, "job_42")
    assertEquals(Manifest.Mark(Instant.parse("2026-01-08T04:00:00Z"), 800L), parsed.inputs.head.watermark.get)
    assertEquals("Created At", parsed.inputs.head.fields(1).source)
    assertEquals("daily", parsed.publication)
    assertEquals("3", parsed.steps.head.version)
    assertTrue(Manifest.nameFor("ADS", "demo", "job_42").matches("ads_demo_[a-f0-9]{24}"))
    assertThrows(classOf[JobFailure], () => Manifest.load(manifest, "another_run"))
  }
}
