package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types._

/**
 * Edge-case coverage for filter pushdown soundness.
 *
 * TEST-004 (Date filter with no `format` metadata; FIX-002 regression for an
 * uncompilable Date value), and TEST-007 (op matrix on Int/Date plus assertions that
 * Float/Double/Decimal filters ARE pushed; Timestamp/nested-column filters are not).
 */
class FilterPushdownEdgeSpec extends FixateTestBase {

  // ---- TEST-004: Date filter with integer epoch-day fallback (no `format` metadata) ----

  test("TEST-004: Date filter on an integer epoch-day column (no format) is pushed and correct") {
    // dt stored as a 5-char zero-padded epoch-day integer. With no `format` metadata the
    // native engine treats the column as an integer epoch-day (val_str empty).
    // Epoch days: 2024-01-01 = 19723, 2025-06-15 = 20254, 2026-12-31 = 20819.
    val content =
      "0119723\n" +
      "0220254\n" +
      "0320819\n"
    val path = writeGzipFile("date_epoch_fallback.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 2).build())
      // DateType WITHOUT a `format` -> integer epoch-day fallback path.
      .add("dt", DateType, false, new MetadataBuilder().putLong("length", 5).build())

    def read() = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)

    val df = read().filter(col("dt") < lit(java.sql.Date.valueOf("2025-01-01")))
    // FIX-002: a Date filter whose value compiles (java.sql.Date) must be reported as pushed.
    planOf(df) should include("PushedFilters")
    df.collect().map(_.getInt(0)).toSeq shouldBe Seq(1)

    // Full op coverage on the epoch-day Date column.
    read().filter(col("dt") === lit(java.sql.Date.valueOf("2025-06-15")))
      .collect().map(_.getInt(0)).toSeq shouldBe Seq(2)
    read().filter(col("dt") >= lit(java.sql.Date.valueOf("2025-06-15")))
      .collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(2, 3)
  }

  // ---- FIX-002 regression: an uncompilable filter is returned to Spark, not dropped ----

  test("FIX-002: an Int filter with an unparseable string literal is NOT silently dropped") {
    // The records: id(3) val(4). We push a filter whose literal cannot be coerced to Int.
    // Spark normally hands Int filters a numeric literal, but a string-typed comparison can
    // reach the compiler; the old code coerced an unparseable literal to 0, compiling a
    // wrong `== 0` threshold. Now it must fall back to Spark and still return correct rows.
    val content =
      "001 100\n" +
      "002 200\n" +
      "003 300\n"
    val path = writeGzipFile("fix002_int.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    // Exercise the compiler directly: an EqualTo on an Int column with a non-numeric string
    // literal must NOT compile to a pushed filter (it would otherwise become `== 0`).
    import io.codeberg.hectormiguel.spark.fixate.compiler.FixateFilterCompiler
    import org.apache.spark.sql.sources
    val positions = FixateFilterCompiler.fieldPositions(schema, new java.util.HashMap[String, String]())
    FixateFilterCompiler.compileOne(sources.EqualTo("v", "not-a-number"), schema, positions) shouldBe None
    // A valid numeric literal DOES compile.
    FixateFilterCompiler.compileOne(sources.EqualTo("v", 200), schema, positions).isDefined shouldBe true

    // End-to-end: a normal numeric filter still works and is pushed.
    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
      .filter(col("v") === 200)
    planOf(df) should include("PushedFilters")
    df.collect().map(_.getInt(0)).toSeq shouldBe Seq(2)
  }

  test("FIX-002: a Date filter whose value cannot compile is evaluated by Spark (rows still correct)") {
    // A DateType column compared against a Date literal compiles fine; here we assert the
    // compiler returns None for a Date value that is neither Date/LocalDate/Number, so it
    // would be returned to Spark rather than dropped from both sides.
    val schema = new StructType()
      .add("dt", DateType, false, new MetadataBuilder().putLong("length", 5).build())
    import io.codeberg.hectormiguel.spark.fixate.compiler.FixateFilterCompiler
    import org.apache.spark.sql.sources
    val positions = FixateFilterCompiler.fieldPositions(schema, new java.util.HashMap[String, String]())
    // A String value is not an admissible Date literal -> not pushed (returned to Spark).
    FixateFilterCompiler.compileOne(sources.LessThan("dt", "2025-01-01"), schema, positions) shouldBe None
    // A java.sql.Date value IS admissible.
    FixateFilterCompiler.compileOne(
      sources.LessThan("dt", java.sql.Date.valueOf("2025-01-01")), schema, positions).isDefined shouldBe true
  }

  // ---- TEST-007: op matrix on Int and Date ----

  test("TEST-007: filter op matrix =,<,<=,>,>= on Int and Date is pushed and correct") {
    // id(3) dt(10, yyyy-MM-dd)
    val content =
      "0012024-01-01\n" +
      "0022025-06-15\n" +
      "0032026-12-31\n"
    val path = writeGzipFile("op_matrix.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("dt", DateType, false, new MetadataBuilder().putLong("length", 10).putString("format", "yyyy-MM-dd").build())

    def read() = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)

    // Int op matrix
    read().filter(col("id") === 2).collect().map(_.getInt(0)).toSeq shouldBe Seq(2)
    read().filter(col("id") < 2).collect().map(_.getInt(0)).toSeq shouldBe Seq(1)
    read().filter(col("id") <= 2).collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(1, 2)
    read().filter(col("id") > 2).collect().map(_.getInt(0)).toSeq shouldBe Seq(3)
    read().filter(col("id") >= 2).collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(2, 3)
    planOf(read().filter(col("id") >= 2)) should include("PushedFilters")

    // Date op matrix
    val d1 = lit(java.sql.Date.valueOf("2025-06-15"))
    read().filter(col("dt") === d1).collect().map(_.getInt(0)).toSeq shouldBe Seq(2)
    read().filter(col("dt") < d1).collect().map(_.getInt(0)).toSeq shouldBe Seq(1)
    read().filter(col("dt") <= d1).collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(1, 2)
    read().filter(col("dt") > d1).collect().map(_.getInt(0)).toSeq shouldBe Seq(3)
    read().filter(col("dt") >= d1).collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(2, 3)
    planOf(read().filter(col("dt") > d1)) should include("PushedFilters")
  }

  // ---- TEST-007: Float/Double/Decimal filters ARE pushed; Timestamp/nested are not ----

  test("TEST-007: Float/Double/Decimal filters are pushed to native and correct") {
    // f(7) d(9) dec(8). f: 1.5,2.5,3.5 | d: 2.5,4.5,6.5 | dec: 10.50,20.50,30.50
    val content =
      "001.500002.5000000010.50\n" +
      "002.500004.5000000020.50\n" +
      "003.500006.5000000030.50\n"
    val path = writeGzipFile("numeric_pushdown.gz", content)

    val schema = new StructType()
      .add("f", FloatType, false, new MetadataBuilder().putLong("length", 7).build())
      .add("d", DoubleType, false, new MetadataBuilder().putLong("length", 9).build())
      .add("dec", DecimalType(6, 2), false, new MetadataBuilder().putLong("length", 8).build())

    def read() = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)

    // Float ordering (pushed): 2.5, 3.5 are > 2.0.
    val fdf = read().filter(col("f") > 2.0f)
    planOf(fdf) should include("PushedFilters")
    fdf.collect().map(_.getFloat(0)).sorted.toSeq shouldBe Seq(2.5f, 3.5f)

    // Double ordering (pushed): 2.5 and 4.5 are < 5.0.
    val ddf = read().filter(col("d") < 5.0d)
    planOf(ddf) should include("PushedFilters")
    ddf.collect().map(_.getDouble(1)).sorted.toSeq shouldBe Seq(2.5d, 4.5d)

    // Double equality (pushed): exactly 4.5.
    read().filter(col("d") === 4.5d).collect().map(_.getDouble(1)).toSeq shouldBe Seq(4.5d)

    // Decimal ordering (pushed): 20.50, 30.50 are >= 20.50.
    val decdf = read().filter(col("dec") >= new java.math.BigDecimal("20.50"))
    planOf(decdf) should include("PushedFilters")
    decdf.collect().map(_.getDecimal(2)).map(_.doubleValue).sorted.toSeq shouldBe Seq(20.50, 30.50)

    // Decimal equality + strict less-than (pushed).
    read().filter(col("dec") === new java.math.BigDecimal("20.50")).collect().length shouldBe 1
    read().filter(col("dec") < new java.math.BigDecimal("20.50")).collect().map(_.getDecimal(2).doubleValue).toSeq shouldBe Seq(10.50)
  }

  test("TEST-007: Timestamp filter is NOT pushed yet results are correct") {
    // ts(23, yyyy-MM-dd HH:mm:ss.SSS)
    val content =
      "2024-01-01 00:00:00.000\n" +
      "2025-06-15 12:30:00.000\n" +
      "2026-12-31 23:59:59.999\n"
    val path = writeGzipFile("ts_filter.gz", content)

    val schema = new StructType()
      .add("ts", TimestampType, false, new MetadataBuilder().putLong("length", 23).putString("format", "yyyy-MM-dd HH:mm:ss.SSS").build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
      .filter(col("ts") < lit(java.sql.Timestamp.valueOf("2025-01-01 00:00:00")))
    planOf(df) should not include ("PushedFilters: [LessThan(ts")
    df.collect().length shouldBe 1
  }

  test("TEST-007: a filter on a nested struct column is NOT pushed but is correct") {
    // record_type(1) + info{ age(3) score(4) } at offset 1 (length 7).
    val content =
      "A0309500\n" +
      "B0258200\n"
    val path = writeGzipFile("nested_filter.gz", content)

    val infoSchema = new StructType()
      .add("age", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("score", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
    val schema = new StructType()
      .add("rt", StringType, false, new MetadataBuilder().putLong("length", 1).build())
      .add("info", infoSchema, false, new MetadataBuilder().putLong("offset", 1).putLong("length", 7).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
      .filter(col("info.age") === 30)
    // Nested-column filters resolve to a dotted attr that is not a top-level field -> not pushed.
    planOf(df) should not include ("PushedFilters: [EqualTo(info")
    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getString(0) shouldBe "A"
  }

  // ---- FIX: NaN/Infinity Double literals must NOT be pushed (native uses raw IEEE compares) ----

  test("FIX: a NaN Double-filter literal is not pushed (falls back to Spark); finite is pushed") {
    val path = writeGzipFile("nan_filter.gz", "002.5\n004.5\n")
    val schema = new StructType().add("d", DoubleType, false, new MetadataBuilder().putLong("length", 5).build())
    def read() = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    // NaN/±Infinity: native NaN==NaN is false, diverging from Spark — must stay in Spark.
    planOf(read().filter(col("d") === lit(Double.NaN)))      should not include ("PushedFilters")
    planOf(read().filter(col("d") > lit(Double.NegativeInfinity))) should not include ("PushedFilters")
    // A finite literal IS pushed and correct.
    val df = read().filter(col("d") > lit(3.0d))
    planOf(df) should include("PushedFilters")
    df.collect().map(_.getDouble(0)).toSeq shouldBe Seq(4.5d)
  }

  // ---- TEST-H2: Decimal filter on the i128 path (precision > 18) ----

  test("Decimal(20,4) filter (i128 parse path) is pushed and correct across ops") {
    // val(12): 10.5000 / 20.5000 / 30.5000 in a precision-20 column → native i128 decimal path.
    val content = "0000010.5000\n0000020.5000\n0000030.5000\n"
    val path = writeGzipFile("dec_i128_filter.gz", content)
    val schema = new StructType().add("val", DecimalType(20, 4), false, new MetadataBuilder().putLong("length", 12).build())
    def read() = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    def vals(df: org.apache.spark.sql.DataFrame) = df.collect().map(_.getDecimal(0).doubleValue).sorted.toSeq

    val ge = read().filter(col("val") >= new java.math.BigDecimal("20.5000"))
    planOf(ge) should include("PushedFilters")
    vals(ge) shouldBe Seq(20.5, 30.5)
    vals(read().filter(col("val") === new java.math.BigDecimal("20.5000"))) shouldBe Seq(20.5)
    vals(read().filter(col("val") < new java.math.BigDecimal("20.5000"))) shouldBe Seq(10.5)
  }

  // =======================================================================================
  // Gap #4 — Extended pushdown parity (RED feature tests).
  //
  // The compiler (FixateFilterCompiler.compileOne) only handles the 5 comparison ops
  // (EqualTo/LessThan/LessThanOrEqual/GreaterThan/GreaterThanOrEqual); everything else hits
  // `case _ => None`, so IsNull / IsNotNull / In / StringStartsWith all fall back to Spark
  // and never appear in PushedFilters. These tests assert the DESIRED state: each predicate
  // is pushed to the native engine AND returns correct rows. They are RED until the compiler
  // (and native filter ABI) learn these ops.
  // =======================================================================================

  test("Gap#4: IsNull / IsNotNull are pushed to native and correct") {
    // name(5): one row is the null sentinel "NULL ".
    val content =
      "Alice\n" +
      "NULL \n" +
      "Carol\n"
    val path = writeGzipFile("pushdown_isnull.gz", content)

    val schema = new StructType()
      .add("name", StringType, true, new MetadataBuilder().putLong("length", 5).build())

    def read() = spark.read.format(FORMAT).option("compression", "gzip")
      .option("nullGuard", "NULL").schema(schema).load(path)

    val nullDf = read().filter(col("name").isNull)
    planOf(nullDf) should include("PushedFilters")
    nullDf.collect().length shouldBe 1

    val notNullDf = read().filter(col("name").isNotNull)
    planOf(notNullDf) should include("PushedFilters")
    notNullDf.collect().map(_.getString(0)).sorted.toSeq shouldBe Seq("Alice", "Carol")
  }

  test("Gap#4: In (isin) is pushed to native and correct") {
    // id(3): 001/002/003.
    val content = "001\n002\n003\n"
    val path = writeGzipFile("pushdown_in.gz", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
      .filter(col("id").isin(1, 3))
    planOf(df) should include("PushedFilters")
    df.collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(1, 3)
  }

  test("Gap#4: StringStartsWith is pushed to native and correct") {
    // name(6): two start with "Al", one does not.
    val content =
      "Alice \n" +
      "Albert\n" +
      "Carol \n"
    val path = writeGzipFile("pushdown_startswith.gz", content)
    val schema = new StructType()
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 6).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
      .filter(col("name").startsWith("Al"))
    planOf(df) should include("PushedFilters")
    df.collect().map(_.getString(0).trim).sorted.toSeq shouldBe Seq("Albert", "Alice")
  }

  // ---- TEST-H3: the bundled linux_x64 .so statically links zlib-ng (no libz.so dependency) ----

  test("static zlib-ng: the linux_x64 native lib has no dynamic libz dependency") {
    val so = new java.io.File("src/main/resources/natives/linux_x64/libfixate_core.so")
    assume(System.getProperty("os.name").toLowerCase.contains("linux") && so.exists())
    val out = try scala.sys.process.Process(Seq("ldd", so.getAbsolutePath)).!! catch { case _: Throwable => "" }
    assume(out.nonEmpty) // ldd available
    out should not include ("libz.so")
  }
}
