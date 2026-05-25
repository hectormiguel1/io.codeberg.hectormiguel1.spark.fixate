package io.codeberg.hectormiguel.spark.fixate

import java.util

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.expressions.{Expression, Expressions, Extract, GeneralScalarExpression}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.PartitionReader
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{functions => F}
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import io.codeberg.hectormiguel.spark.fixate.compiler.FixateFilterCompiler

/**
 * Proposal 00 — SupportsPushDownV2Filters (V2 Predicate API) and Proposal 02 —
 * SupportsRuntimeV2Filtering. Validates the capabilities the legacy V1 list API could NOT
 * express: native OR composition, NOT, and AND/OR trees, plus runtime (DPP) predicate delivery.
 */
class PredicatePushdownSpec extends FixateTestBase {

  private val RECLEN = 10
  // id = 5-digit index; tag = "AAAAA" for even i, "BBBBB" for odd i.
  private def schema: StructType = new StructType()
    .add("id", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 5).build())
    .add("tag", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 5).putLong("length", 5).build())

  private def records(n: Int): String =
    (0 until n).map(i => f"$i%05d" + (if (i % 2 == 0) "AAAAA" else "BBBBB")).mkString

  private def read(path: String) =
    spark.read.format(FORMAT)
      .option("compression", "none").option("record_length", RECLEN.toString)
      .schema(schema).load(path)

  test("OR composition pushes down and filters natively (V1 could not push OR)") {
    val path = writeTextFile("pred_or.dat", records(20))
    val df = read(path).filter(col("id") === "00002" || col("id") === "00003")
    val plan = planOf(df)
    plan should include("PushedFilters") // the OR was pushed, not left to a post-scan Filter
    df.select("id").collect().map(_.getString(0)).toSet shouldBe Set("00002", "00003")
  }

  test("NOT pushes down and filters natively") {
    val path = writeTextFile("pred_not.dat", records(10))
    val df = read(path).filter(!(col("id") === "00000"))
    df.count() shouldBe 9L
    df.select("id").collect().map(_.getString(0)) should not contain "00000"
  }

  test("AND-of-OR tree composes correctly natively") {
    val path = writeTextFile("pred_and_or.dat", records(20))
    // (id=00002 OR id=00003) AND tag startsWith "AAA": 00002 is even (AAAAA) ✓, 00003 odd (BBBBB) ✗.
    val df = read(path).filter(
      (col("id") === "00002" || col("id") === "00003") && col("tag").startsWith("AAA"))
    df.select("id").collect().map(_.getString(0)).toSet shouldBe Set("00002")
  }

  test("IN pushes down (V2)") {
    val path = writeTextFile("pred_in.dat", records(20))
    val df = read(path).filter(col("id").isin("00004", "00008", "00015"))
    df.select("id").collect().map(_.getString(0)).toSet shouldBe Set("00004", "00008", "00015")
  }

  // ---- SupportsRuntimeV2Filtering: runtime Predicate delivery (DPP) ----

  test("filterAttributes advertises In-pushable columns (V2 runtime)") {
    val path = writeTextFile("rt_attrs.dat", records(4))
    val scan = new FixateScan(schema, schema, optsOf(path), -1, Array.empty[Predicate], None)
    scan.filterAttributes().map(_.fieldNames()(0)).toSet shouldBe Set("id", "tag")
  }

  test("a runtime V2 In predicate prunes rows through the native engine") {
    val path = writeTextFile("rt_prune.dat", records(50))
    val scan = new FixateScan(schema, schema, optsOf(path), -1, Array.empty[Predicate], None)
    // Spark would deliver this at runtime from the broadcast side of a join.
    val inPred = new Predicate("IN", Array[Expression](
      Expressions.column("id"),
      Expressions.literal("00005"), Expressions.literal("00007"), Expressions.literal("00042")))
    scan.filter(Array[Predicate](inPred))

    val batch = scan.toBatch()
    val factory = batch.createReaderFactory()
    var count = 0
    batch.planInputPartitions().foreach { p =>
      val r: PartitionReader[InternalRow] = factory.createReader(p)
      try while (r.next()) count += 1 finally r.close()
    }
    count shouldBe 3 // only the 3 ids in the runtime key set survive the native filter
  }

  private def optsOf(path: String): CaseInsensitiveStringMap = {
    val m = new util.HashMap[String, String]()
    m.put("path", path); m.put("record_length", RECLEN.toString); m.put("compression", "none")
    new CaseInsensitiveStringMap(m)
  }

  // ---- V2 function-call leaves: CHAR_LENGTH, ENDS_WITH, year/month/day (Extract) ----

  // name(5) + d(8, yyyyMMdd) = 13-byte record.
  private def fnSchema: StructType = new StructType()
    .add("name", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 5).build())
    .add("d", DateType, nullable = false,
      new MetadataBuilder().putLong("offset", 5).putLong("length", 8).putString("format", "yyyyMMdd").build())

  private def fnPositions = FixateFilterCompiler.fieldPositions(fnSchema, {
    val m = new util.HashMap[String, String](); m.put("record_length", "13"); m
  })

  test("CHAR_LENGTH leaf compiles to op 9 (byte length, no String)") {
    val p = new Predicate("=", Array[Expression](
      new GeneralScalarExpression("CHAR_LENGTH", Array[Expression](Expressions.column("name"))),
      Expressions.literal(Integer.valueOf(2))))
    val pf = FixateFilterCompiler.compilePredicateLeaf(p, fnSchema, fnPositions)
    pf.isDefined shouldBe true
    pf.get.op shouldBe 9.toByte
    pf.get.valInt shouldBe 2
    pf.get.precision shouldBe 0.toByte // EqualTo sub-op
  }

  test("ENDS_WITH leaf compiles to op 10 (suffix memcmp)") {
    val p = new Predicate("ENDS_WITH", Array[Expression](Expressions.column("name"), Expressions.literal("DE")))
    val pf = FixateFilterCompiler.compilePredicateLeaf(p, fnSchema, fnPositions)
    pf.isDefined shouldBe true
    pf.get.op shouldBe 10.toByte
    pf.get.valStr shouldBe "DE"
  }

  test("year(date)=2025 compiles to SubstringEq (op 11) on a compact yyyyMMdd format") {
    val p = new Predicate("=", Array[Expression](
      new Extract("YEAR", Expressions.column("d")), Expressions.literal(Integer.valueOf(2025))))
    val pf = FixateFilterCompiler.compilePredicateLeaf(p, fnSchema, fnPositions)
    pf.isDefined shouldBe true
    pf.get.op shouldBe 11.toByte
    pf.get.valInt shouldBe 0      // year byte offset
    pf.get.valStr shouldBe "2025"
  }

  test("month(date)=1 compiles to a [4,2] byte window on yyyyMMdd") {
    val p = new Predicate("=", Array[Expression](
      new Extract("MONTH", Expressions.column("d")), Expressions.literal(Integer.valueOf(1))))
    val pf = FixateFilterCompiler.compilePredicateLeaf(p, fnSchema, fnPositions)
    pf.isDefined shouldBe true
    pf.get.op shouldBe 11.toByte
    pf.get.valInt shouldBe 4       // month byte offset in yyyyMMdd
    pf.get.valStr shouldBe "01"    // zero-padded to width 2
  }

  test("month(date) on a non-compact yyyy-MM-dd format declines (Spark handles it)") {
    val dashSchema = new StructType()
      .add("d", DateType, nullable = false,
        new MetadataBuilder().putLong("offset", 0).putLong("length", 10).putString("format", "yyyy-MM-dd").build())
    val pos = FixateFilterCompiler.fieldPositions(dashSchema, {
      val m = new util.HashMap[String, String](); m.put("record_length", "10"); m
    })
    val p = new Predicate("=", Array[Expression](
      new Extract("MONTH", Expressions.column("d")), Expressions.literal(Integer.valueOf(1))))
    FixateFilterCompiler.compilePredicateLeaf(p, dashSchema, pos) shouldBe None
  }

  test("length(col) end-to-end filters correctly through the native engine") {
    // 3 records of 10 bytes (name[5] + id[5]); trailing-space trim makes the trimmed name
    // length vary: "AB   "→2, "ABCDE"→5, "A    "→1.
    val path = writeTextFile("fn_len.dat", "AB   00000ABCDE00001A    00002")
    val schema = new StructType()
      .add("name", StringType, nullable = false, new MetadataBuilder().putLong("offset", 0).putLong("length", 5).build())
      .add("id", StringType, nullable = false, new MetadataBuilder().putLong("offset", 5).putLong("length", 5).build())
    val df = spark.read.format(FORMAT).option("compression", "none").option("record_length", "10")
      .schema(schema).load(path)
    df.filter(F.length(col("name")).equalTo(2)).count() shouldBe 1L // "AB"
    df.filter(F.length(col("name")).geq(4)).count() shouldBe 1L      // "ABCDE"
  }
}
