package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.sources
import org.apache.spark.sql.types._
import io.codeberg.hectormiguel.spark.fixate.compiler.FixateFilterCompiler

/**
 * Unit-level (no native engine) RED specs for FixateFilterCompiler value-coercion edge cases
 * surfaced by the audits. These drive `compileOne` directly so they isolate the Scala-side
 * coercion logic from end-to-end parsing.
 *
 * Gap IDs / sources:
 *  - AUDIT-C004 (audit-haiku, LOW): buildIntVal silently truncates a Long > Int.MaxValue.
 *  - AUDIT-C003 (audit-haiku, LOW): buildDoubleVal accepts a signed-zero (-0.0) literal even
 *    though the native comparator uses raw IEEE compares.
 *  - AUDIT-D001 (audit-haiku, MED): a pushed filter on a column whose (offset+length) runs
 *    past the declared record_length is compiled and pushed without validation.
 */
class FilterCompilerEdgeSpec extends FixateTestBase {

  private def positionsOf(schema: StructType): Map[String, (Int, Int)] =
    FixateFilterCompiler.fieldPositions(schema, new java.util.HashMap[String, String]())

  // ---------------------------------------------------------------------------------------
  // AUDIT-C004 (LOW) — an Int-column filter literal that does not fit in Int must NOT be
  // pushed with a silently-truncated value. `n.intValue()` on 2147483648L wraps to
  // Int.MinValue, so a pushed `EqualTo(int_col, 2147483648L)` would silently become
  // `EqualTo(int_col, -2147483648)`. Desired: the compiler declines to push (None), leaving
  // Spark to evaluate the (always-false-for-Int-column, but semantically correct) predicate.
  // ---------------------------------------------------------------------------------------

  test("AUDIT-C004: an out-of-Int-range Long literal on an Int column is not pushed (no silent truncation)") {
    val schema = new StructType()
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
    val positions = positionsOf(schema)

    // 2^31 = 2147483648 > Int.MaxValue. intValue() would wrap to Int.MinValue.
    val compiled = FixateFilterCompiler.compileOne(
      sources.EqualTo("v", 2147483648L), schema, positions)
    // DESIRED: not pushed (avoids the wrapped -2147483648 threshold) -> RED today.
    compiled shouldBe None
  }

  test("AUDIT-C004: a below-Int.MinValue Long literal on an Int column is not pushed") {
    val schema = new StructType()
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
    val positions = positionsOf(schema)
    val compiled = FixateFilterCompiler.compileOne(
      sources.GreaterThan("v", -2147483649L), schema, positions)
    compiled shouldBe None
  }

  test("AUDIT-C004: a Short-column literal outside Short range is not pushed") {
    val schema = new StructType()
      .add("s", ShortType, false, new MetadataBuilder().putLong("length", 6).build())
    val positions = positionsOf(schema)
    // 40000 > Short.MaxValue (32767); intValue() keeps it as 40000 which then truncates to a
    // garbage Short on the native side. Desired: decline to push.
    val compiled = FixateFilterCompiler.compileOne(
      sources.EqualTo("s", 40000), schema, positions)
    compiled shouldBe None
  }

  test("AUDIT-C004: a Byte-column literal outside Byte range is not pushed") {
    val schema = new StructType()
      .add("b", ByteType, false, new MetadataBuilder().putLong("length", 3).build())
    val positions = positionsOf(schema)
    val compiled = FixateFilterCompiler.compileOne(
      sources.EqualTo("b", 300), schema, positions)
    compiled shouldBe None
  }

  test("AUDIT-C004: an in-range Int literal still compiles (control / GREEN)") {
    val schema = new StructType()
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
    val positions = positionsOf(schema)
    FixateFilterCompiler.compileOne(sources.EqualTo("v", 200), schema, positions).isDefined shouldBe true
    // The largest in-range Int literal must still compile.
    FixateFilterCompiler.compileOne(
      sources.EqualTo("v", Int.MaxValue.toLong), schema, positions).isDefined shouldBe true
  }

  // ---------------------------------------------------------------------------------------
  // AUDIT-C003 (LOW) — a signed-zero (-0.0) Double/Float filter literal. The native engine
  // uses raw IEEE compares; -0.0 vs 0.0 are bit-distinct. buildDoubleVal currently rejects
  // only NaN/±Infinity, so -0.0 is pushed. To match Spark's -0.0 == 0.0 semantics on the
  // native side, the safest behavior is to NOT push a signed-zero literal (fall back to
  // Spark), OR to normalize -0.0 -> +0.0 before pushing. We assert the literal, if pushed,
  // is normalized to +0.0 (raw bits of +0.0), and if not pushed, that is acceptable too.
  // ---------------------------------------------------------------------------------------

  test("AUDIT-C003: a -0.0 Double literal is either not pushed or normalized to +0.0") {
    val schema = new StructType()
      .add("d", DoubleType, false, new MetadataBuilder().putLong("length", 5).build())
    val positions = positionsOf(schema)
    val compiled = FixateFilterCompiler.compileOne(
      sources.EqualTo("d", -0.0d), schema, positions)
    // DESIRED: not pushed, or pushed with a normalized +0.0 comparand (no -0.0 bit pattern).
    // TODAY: pushed with valDouble == -0.0 (raw bits of -0.0) -> RED.
    compiled match {
      case None => succeed
      case Some(pf) =>
        java.lang.Double.doubleToRawLongBits(pf.valDouble) shouldBe
          java.lang.Double.doubleToRawLongBits(0.0d)
    }
  }

  test("AUDIT-C003: a -0.0f Float literal is either not pushed or normalized to +0.0") {
    val schema = new StructType()
      .add("f", FloatType, false, new MetadataBuilder().putLong("length", 5).build())
    val positions = positionsOf(schema)
    val compiled = FixateFilterCompiler.compileOne(
      sources.EqualTo("f", -0.0f), schema, positions)
    compiled match {
      case None => succeed
      case Some(pf) =>
        java.lang.Double.doubleToRawLongBits(pf.valDouble) shouldBe
          java.lang.Double.doubleToRawLongBits(0.0d)
    }
  }

  // ---------------------------------------------------------------------------------------
  // AUDIT-D001 (MED) — a pushed filter whose source byte window runs past the declared
  // record_length should not be compiled-and-pushed unvalidated. Here the column `b` is
  // declared at offset 10 length 4 (window [10,14)) but record_length is only 8. The native
  // engine would slice a short record and silently exclude/include the wrong rows.
  //
  // Desired: a filter whose (offset+length) exceeds record_length is NOT pushed (left to
  // Spark, which evaluates against the correctly-parsed/null field). buildFieldPositions has
  // no access to record_length here, so this is RED until the scan builder / compiler grows
  // an offset-vs-record_length validation step.
  // ---------------------------------------------------------------------------------------

  test("AUDIT-D001: a filter on a column window past record_length is not pushed") {
    // a(8) then b(4) at offset 8 -> window [8,12). We pretend record_length is 8 (fixed),
    // so b's window runs past the record. fieldPositions returns the raw offsets; the
    // compiler should consult record_length and decline.
    val schema = new StructType()
      .add("a", IntegerType, false, new MetadataBuilder().putLong("length", 8).build())
      .add("b", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
    val opts = new java.util.HashMap[String, String]()
    opts.put("record_length", "8")
    val positions = FixateFilterCompiler.fieldPositions(schema, opts)

    // There is no record_length-aware compile entry point today, so this documents the gap:
    // the compiler happily produces a PushedFilter for b even though its window [8,12) is past
    // record_length 8. DESIRED: None.
    val compiled = FixateFilterCompiler.compileOne(
      sources.EqualTo("b", 1), schema, positions)
    compiled shouldBe None
  }
}
