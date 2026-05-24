package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.functions.{col, count, lit, max, min, sum}
import org.apache.spark.sql.types._

/**
 * Edge-case coverage for aggregate pushdown.
 *
 * TEST-003 (Float/Double SUM/MIN/MAX), TEST-008 (Byte/Short/Long aggregates, COUNT over a
 * String column, null_guard parity in pushed SUM/COUNT), and TEST-012 (DROPMALFORMED /
 * PERMISSIVE interaction with a pushed aggregate).
 */
class AggregatePushdownEdgeSpec extends FixateTestBase {

  // ---- TEST-003: Float and Double SUM/MIN/MAX ----

  test("TEST-003: Float SUM/MIN/MAX aggregate pushdown is pushed and correct") {
    // f(7): each 7-byte field is a fixed-width float; leading zeros are padding, e.g.
    // "0010.50" parses to 10.50.
    val content =
      "0010.50\n" +
      "0020.25\n" +
      "0030.75\n"
    val path = writeGzipFile("agg_float.gz", content)

    val schema = new StructType()
      .add("f", FloatType, false, new MetadataBuilder().putLong("length", 7).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    val aggDf = df.agg(sum(col("f")), min(col("f")), max(col("f")))
    planOf(aggDf) should include("PushedAggregation")

    val r = aggDf.collect()(0)
    // SUM(float) -> double in Spark's partial schema.
    r.getDouble(0) shouldBe (10.50 + 20.25 + 30.75) +- 1e-4
    r.getFloat(1) shouldBe (10.50f +- 1e-4f)
    r.getFloat(2) shouldBe (30.75f +- 1e-4f)
  }

  test("TEST-003: Double SUM/MIN/MAX aggregate pushdown is pushed and correct") {
    // d(9): fixed-width doubles.
    val content =
      "0001.5000\n" +
      "0002.2500\n" +
      "0003.7500\n"
    val path = writeGzipFile("agg_double.gz", content)

    val schema = new StructType()
      .add("d", DoubleType, false, new MetadataBuilder().putLong("length", 9).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    val aggDf = df.agg(sum(col("d")), min(col("d")), max(col("d")))
    planOf(aggDf) should include("PushedAggregation")

    val r = aggDf.collect()(0)
    r.getDouble(0) shouldBe (1.50 + 2.25 + 3.75) +- 1e-9
    r.getDouble(1) shouldBe (1.50 +- 1e-9)
    r.getDouble(2) shouldBe (3.75 +- 1e-9)
  }

  // ---- TEST-008: Byte/Short/Long aggregates ----

  test("TEST-008: SUM/MIN/MAX over Byte, Short, and Long columns is pushed and correct") {
    // byt(2) sht(4) lng(6)
    val content =
      "01  10000100\n" +
      "02  20000200\n" +
      "03  30000300\n"
    val path = writeGzipFile("agg_intkinds.gz", content)

    val schema = new StructType()
      .add("byt", ByteType, false, new MetadataBuilder().putLong("length", 2).build())
      .add("sht", ShortType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("lng", LongType, false, new MetadataBuilder().putLong("length", 6).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    val aggDf = df.agg(
      sum(col("byt")), min(col("byt")), max(col("byt")),
      sum(col("sht")), min(col("sht")), max(col("sht")),
      sum(col("lng")), min(col("lng")), max(col("lng"))
    )
    planOf(aggDf) should include("PushedAggregation")

    val r = aggDf.collect()(0)
    r.getLong(0) shouldBe 6L          // SUM(byte) -> long
    r.getByte(1) shouldBe 1.toByte
    r.getByte(2) shouldBe 3.toByte
    r.getLong(3) shouldBe 60L         // SUM(short) -> long
    r.getShort(4) shouldBe 10.toShort
    r.getShort(5) shouldBe 30.toShort
    r.getLong(6) shouldBe 600L        // SUM(long)
    r.getLong(7) shouldBe 100L
    r.getLong(8) shouldBe 300L
  }

  // ---- TEST-008: COUNT(col) over a String column ----

  test("TEST-008: COUNT(col) over a String column is pushed and counts non-null values") {
    // name(5): one row is the null sentinel "NULL ".
    val content =
      "Alice\n" +
      "NULL \n" +
      "Carol\n"
    val path = writeGzipFile("agg_count_str.gz", content)

    val schema = new StructType()
      .add("name", StringType, true, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("nullGuard", "NULL").schema(schema).load(path)
    val aggDf = df.agg(count(col("name")), count(lit(1)))
    planOf(aggDf) should include("PushedAggregation")

    val r = aggDf.collect()(0)
    r.getLong(0) shouldBe 2L   // COUNT(name): excludes the NULL-sentinel row
    r.getLong(1) shouldBe 3L   // COUNT(*): every row
  }

  // ---- TEST-008: null_guard (global sentinel) parity in pushed SUM/COUNT ----

  test("TEST-008: global null_guard parity in pushed SUM and COUNT") {
    // amt(4): one value matches the global null_guard sentinel " -- ".
    val content =
      "0010\n" +
      " -- \n" +
      "0030\n"
    val path = writeGzipFile("agg_nullguard.gz", content)

    val schema = new StructType()
      .add("amt", IntegerType, true, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("null_guard", " -- ").schema(schema).load(path)
    val aggDf = df.agg(sum(col("amt")), count(col("amt")), count(lit(1)))
    val plan = planOf(aggDf)
    plan should include("PushedAggregation")

    val r = aggDf.collect()(0)
    r.getLong(0) shouldBe 40L   // SUM ignores the sentinel-null row (10 + 30)
    r.getLong(1) shouldBe 2L    // COUNT(amt) excludes the null row
    r.getLong(2) shouldBe 3L    // COUNT(*) counts all rows
  }

  // ---- TEST-012: parse-mode interaction with a pushed aggregate ----

  test("TEST-012: DROPMALFORMED with a pushed aggregate excludes malformed rows") {
    // id(3) val(4): the middle row's val is non-numeric and must be dropped before SUM.
    val content =
      "0010010\n" +
      "002abcd\n" +
      "0030030\n"
    val path = writeGzipFile("agg_dropmalformed.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("mode", "DROPMALFORMED").schema(schema).load(path)
    val aggDf = df.agg(sum(col("v")), count(lit(1)))
    // Aggregate pushdown is declined under DROPMALFORMED (the native accumulator fast-path
    // cannot drop a malformed record), so Spark does the full parse + drop + aggregate. The
    // result must still be correct. See docs/known_issues.md TEST-012 / the FIX in pushAggregation.
    planOf(aggDf) should not include ("PushedAggregation")

    val r = aggDf.collect()(0)
    r.getLong(0) shouldBe 40L   // 10 + 30; malformed row dropped by Spark
    r.getLong(1) shouldBe 2L    // count(*) over the surviving rows
  }

  test("TEST-012: PERMISSIVE with a pushed aggregate treats a malformed numeric as null") {
    // id(3) val(4): the middle row's val is non-numeric; PERMISSIVE keeps the row with a
    // null value, so SUM ignores it but COUNT(*) still counts the row.
    val content =
      "0010010\n" +
      "002abcd\n" +
      "0030030\n"
    val path = writeGzipFile("agg_permissive.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, true, new MetadataBuilder().putLong("length", 3).build())
      .add("v", IntegerType, true, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("mode", "PERMISSIVE").schema(schema).load(path)
    val aggDf = df.agg(sum(col("v")), count(col("v")), count(lit(1)))
    planOf(aggDf) should include("PushedAggregation")

    val r = aggDf.collect()(0)
    r.getLong(0) shouldBe 40L   // SUM ignores the null-coerced malformed value
    r.getLong(1) shouldBe 2L    // COUNT(v) excludes the null
    r.getLong(2) shouldBe 3L    // COUNT(*) counts every row
  }
}
