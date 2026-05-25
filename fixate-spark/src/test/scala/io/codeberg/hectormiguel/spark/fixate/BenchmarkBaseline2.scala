package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import org.apache.spark.sql.{DataFrame, Encoder, Encoders, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.types._

/**
 * Baseline 2 — an *optimized* hand-rolled JVM fixed-width parser, representing what a
 * competent engineer would write instead of the naive substring `.map` (Baseline 1):
 *
 *   - `.mapPartitions` instead of `.map`: amortizes per-partition setup and lets us reuse
 *     a single `Row` + values array across the whole partition (the encoder copies each
 *     row to an `InternalRow` before we advance, so reuse is safe).
 *   - a reused per-line `char[]` scratch buffer (no per-row allocation of the line copy).
 *   - index slicing for trimming and field extraction (no `String.substring` per field).
 *   - a tight digit-loop integer parser reached via a fall-through type switch (no
 *     `Long.parseLong(substring)` and no boxing churn for the integral family).
 *
 * It still emits Spark `Row`s, so it pays the RowEncoder + object-type boxing floor — which
 * is exactly the point: this is the fair "hand-tuned JVM" comparison, distinct from
 * Baseline 1 (naive) and from Fixate (off-heap native UnsafeRow, zero per-row allocation).
 *
 * Only the flat scalar layout is hand-optimized here; the nested struct/array layout (not
 * the focus of these benchmarks) falls back to Baseline 1 so it still runs correctly.
 */
object BenchmarkBaseline2 {

  // Type tags driving the fall-through parse switch (avoids per-field DataType matching).
  private final val T_STR   = 0
  private final val T_INT   = 1
  private final val T_LONG  = 2
  private final val T_DEC   = 3
  private final val T_BOOL  = 4
  private final val T_DBL   = 5
  private final val T_FLT   = 6
  private final val T_SHORT = 7
  private final val T_BYTE  = 8
  private final val T_DATE  = 9
  private final val T_TS    = 10

  // hasFormat distinguishes the formatted Date/Timestamp columns (parsed from a yyyy-MM-dd[…]
  // string) from the no-format integer-epoch fallback columns (dateint = epoch days, tsint =
  // epoch micros), which Fixate parses via its integer-epoch path. Calling Date.valueOf /
  // Timestamp.valueOf on an integer-epoch field throws, so the tag alone is not enough.
  private case class FieldSpec(offset: Int, length: Int, tag: Int, hasFormat: Boolean)

  /** Builds the optimized-baseline DataFrame for the flat layout; delegates nested to Baseline 1. */
  def buildBaseline(spark: SparkSession, schema: StructType, typeDir: File, flat: Boolean): DataFrame = {
    if (!flat) {
      return BenchmarkBaseline.buildBaseline(spark, schema, typeDir, flat)
    }
    val path = new File(typeDir, "benchmark_*.gz").getAbsolutePath
    implicit val encoder: Encoder[Row] = Encoders.row(schema)
    val specs = buildSpecs(schema)
    val nFields = schema.fields.length

    spark.read.text(path).mapPartitions { iter =>
      // Reused across the whole partition: one values array + one Row wrapper + one
      // char scratch buffer. The downstream encoder consumes each Row before we advance,
      // so mutating these in place is safe and removes nearly all per-row allocation.
      val values = new Array[Any](nFields)
      val row = new GenericRowWithSchema(values, schema)
      var scratch = new Array[Char](4096)
      iter.map { r =>
        val line = r.getString(0)
        val len = line.length
        if (len > scratch.length) scratch = new Array[Char](len)
        line.getChars(0, len, scratch, 0)
        var i = 0
        while (i < specs.length) {
          values(i) = parseField(scratch, len, specs(i))
          i += 1
        }
        row.asInstanceOf[Row]
      }
    }
  }

  /** Derives (offset, length, type tag) per top-level field from the schema metadata. */
  private def buildSpecs(schema: StructType): Array[FieldSpec] = {
    var running = 0
    schema.fields.map { f =>
      val md = f.metadata
      val len = if (md.contains("length")) md.getLong("length").toInt else 0
      val off = if (md.contains("offset")) md.getLong("offset").toInt else running
      running = off + len
      val hasFormat = md.contains("format")
      val tag = f.dataType match {
        case StringType     => T_STR
        case IntegerType    => T_INT
        case LongType       => T_LONG
        case _: DecimalType => T_DEC
        case BooleanType    => T_BOOL
        case DoubleType     => T_DBL
        case FloatType      => T_FLT
        case ShortType      => T_SHORT
        case ByteType       => T_BYTE
        case DateType       => T_DATE
        case TimestampType  => T_TS
        case other          => throw new UnsupportedOperationException(s"Baseline2: unsupported type $other")
      }
      FieldSpec(off, len, tag, hasFormat)
    }
  }

  private def parseField(buf: Array[Char], lineLen: Int, spec: FieldSpec): Any = {
    val end0 = spec.offset + spec.length
    if (end0 > lineLen) return defaultFor(spec.tag)
    // Trim by index — no substring allocation.
    var s = spec.offset
    var e = end0
    while (s < e && buf(s) == ' ') s += 1
    while (e > s && buf(e - 1) == ' ') e -= 1
    if (s == e) return defaultFor(spec.tag)

    spec.tag match {
      case T_STR   => new String(buf, s, e - s)
      // Integral family: one digit loop, then narrow (the "fall-through" numeric switch).
      case T_INT   => Int.box(parseLongIdx(buf, s, e).toInt)
      case T_LONG  => Long.box(parseLongIdx(buf, s, e))
      case T_SHORT => Short.box(parseLongIdx(buf, s, e).toShort)
      case T_BYTE  => Byte.box(parseLongIdx(buf, s, e).toByte)
      case T_BOOL  => Boolean.box(parseBool(buf, s, e))
      // float/decimal/temporal still need a String to parse — inherent to producing a Row.
      case T_DBL   => java.lang.Double.valueOf(new String(buf, s, e - s))
      case T_FLT   => java.lang.Float.valueOf(new String(buf, s, e - s))
      case T_DEC   => new java.math.BigDecimal(new String(buf, s, e - s))
      // Formatted Date/TS parse the string (yyyy-MM-dd / yyyy-MM-dd HH:mm:ss.SSS, both
      // accepted by valueOf). No-format columns are integer-epoch (dateint = epoch days,
      // tsint = epoch micros) and must be built from the integer, mirroring Fixate's fallback.
      case T_DATE  => if (spec.hasFormat) java.sql.Date.valueOf(new String(buf, s, e - s)) else dateFromEpochDays(parseLongIdx(buf, s, e))
      case T_TS    => if (spec.hasFormat) java.sql.Timestamp.valueOf(new String(buf, s, e - s)) else tsFromEpochMicros(parseLongIdx(buf, s, e))
      case _       => null
    }
  }

  /** epoch-day integer -> java.sql.Date (tz-independent via LocalDate), Fixate's no-format Date path. */
  private def dateFromEpochDays(days: Long): java.sql.Date =
    java.sql.Date.valueOf(java.time.LocalDate.ofEpochDay(days))

  /** epoch-micros integer -> java.sql.Timestamp, Fixate's no-format Timestamp path. */
  private def tsFromEpochMicros(micros: Long): java.sql.Timestamp = {
    val secs = Math.floorDiv(micros, 1000000L)
    val rem  = Math.floorMod(micros, 1000000L)
    java.sql.Timestamp.from(java.time.Instant.ofEpochSecond(secs, rem * 1000L))
  }

  /** Defaults match Baseline 1 so the two baselines produce identical DataFrames. */
  private def defaultFor(tag: Int): Any = tag match {
    case T_STR   => ""
    case T_INT   => Int.box(0)
    case T_LONG  => Long.box(0L)
    case T_SHORT => Short.box(0.toShort)
    case T_BYTE  => Byte.box(0.toByte)
    case T_BOOL  => Boolean.box(false)
    case _       => null // dec/dbl/flt/date/ts default to null
  }

  /** Tight digit-loop long parser over a char index range (tolerates a leading sign). */
  private def parseLongIdx(buf: Array[Char], start: Int, end: Int): Long = {
    var i = start
    var neg = false
    if (i < end && (buf(i) == '-' || buf(i) == '+')) {
      neg = buf(i) == '-'
      i += 1
    }
    var acc = 0L
    while (i < end) {
      val c = buf(i)
      if (c >= '0' && c <= '9') acc = acc * 10 + (c - '0')
      i += 1
    }
    if (neg) -acc else acc
  }

  /** "true" (case-insensitive) -> true, anything else -> false (matches Baseline 1). */
  private def parseBool(buf: Array[Char], s: Int, e: Int): Boolean = {
    (e - s) == 4 &&
      (buf(s) == 't' || buf(s) == 'T') &&
      (buf(s + 1) == 'r' || buf(s + 1) == 'R') &&
      (buf(s + 2) == 'u' || buf(s + 2) == 'U') &&
      (buf(s + 3) == 'e' || buf(s + 3) == 'E')
  }
}
