package io.codeberg.hectormiguel.spark.fixate.compiler

import org.apache.spark.sql.sources
import org.apache.spark.sql.types._
import org.apache.spark.sql.connector.expressions.{Expression, Extract, GeneralScalarExpression, Literal, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.unsafe.types.UTF8String
import java.lang.{Boolean => JBoolean}
import java.math.{BigDecimal => JBigDecimal}
import java.nio.{ByteBuffer, ByteOrder}
import java.time.LocalDate
import java.util.{Map => JMap}
import scala.collection.mutable.LinkedHashMap
import io.codeberg.hectormiguel.spark.fixate.jni.FixateFieldType

/**
 * Representation of a filter pushed down to the native engine.
 *
 * @param fieldIdx Index of the field in the pruned schema.
 * @param typeCode Native type code of the field.
 * @param op Filter operation code.
 * @param valInt Filter integer value.
 * @param valLong Filter long value.
 * @param valStr Filter string value.
 */
case class PushedFilter(
    fieldIdx: Int,
    typeCode: Byte,
    op: Byte,
    valInt: Int,
    valLong: Long,
    valStr: String,
    srcOffset: Int,
    srcLength: Int,
    // Float/Double comparand (serialized into the val_long slot as an f64); Decimal carries
    // the literal in valStr plus the column precision/scale so the native side parses both
    // field and literal to the same unscaled basis.
    valDouble: Double = 0.0,
    precision: Byte = 0,
    scale: Byte = 0,
    // Gap #4: raw operand bytes for the In value-set blob (numeric: packed little-endian i64
    // array; String: (i32 length, bytes) entries). When non-null this is written verbatim to
    // the val_str_ptr/val_str_len slots instead of valStr's UTF-8 encoding.
    valBytes: Array[Byte] = null
)

/**
 * Compiler to compile pushed down Spark filters into Native Filter structs.
 */
object FixateFilterCompiler {
  /**
   * Compiles the pushed down Spark filters.
   *
   * @param pushedFilters Array of Spark filters.
   * @param schema Pruned schema.
   * @return Array of compiled PushedFilter objects.
   */
  def compileFilters(
      pushedFilters: Array[sources.Filter],
      schema: StructType,
      options: JMap[String, String]
  ): Array[PushedFilter] = {
    if (pushedFilters == null) return Array.empty
    // Resolve each column's byte position from the ORIGINAL schema so a filter on a
    // column pruned from the output still locates its bytes in the raw record.
    val positions = buildFieldPositions(schema, options)
    pushedFilters.flatMap(f => compileOne(f, schema, positions))
  }

  /**
   * FIX-002: Single source of truth for whether a filter is pushable AND for the compiled
   * form. `pushFilters` and `compileFilters` both route through this so a filter is reported
   * to Spark as pushed if and only if it actually compiles to a PushedFilter. Anything that
   * cannot compile (unsupported op/type, unresolvable column, or a value that fails to coerce)
   * returns None and is left to Spark for post-scan evaluation rather than being silently
   * dropped from both sides.
   *
   * @param filter The Spark source filter.
   * @param schema Schema whose offsets/positions the filter resolves against (original schema).
   * @param positions Precomputed column (offset, length) map.
   * @return Some(PushedFilter) if it compiles, None otherwise.
   */
  def compileOne(
      filter: sources.Filter,
      schema: StructType,
      positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] = filter match {
    case sources.EqualTo(attr, value)            => buildPushedFilter(attr, 0.toByte, value, schema, positions)
    case sources.LessThan(attr, value)           => buildPushedFilter(attr, 1.toByte, value, schema, positions)
    case sources.LessThanOrEqual(attr, value)    => buildPushedFilter(attr, 2.toByte, value, schema, positions)
    case sources.GreaterThan(attr, value)        => buildPushedFilter(attr, 3.toByte, value, schema, positions)
    case sources.GreaterThanOrEqual(attr, value) => buildPushedFilter(attr, 4.toByte, value, schema, positions)
    // Gap #4 — extended pushdown ops (opcodes match the native FilterType enum):
    //   IsNull=5, IsNotNull=6, In=7, StringStartsWith=8.
    case sources.IsNull(attr)                    => buildOperandlessFilter(attr, 5.toByte, schema, positions)
    case sources.IsNotNull(attr)                 => buildOperandlessFilter(attr, 6.toByte, schema, positions)
    case sources.In(attr, values)                => buildInFilter(attr, values, schema, positions)
    case sources.StringStartsWith(attr, prefix)  => buildStartsWithFilter(attr, prefix, schema, positions)
    case _                                       => None
  }

  /**
   * V2 (Proposal 00): compiles a single LEAF V2 `Predicate` (a comparison, IS_NULL/IS_NOT_NULL,
   * IN, or STARTS_WITH over a top-level column and literal operands) to a PushedFilter, reusing
   * the exact same per-type builders and guardrails (FIX-002 all-or-nothing, AUDIT-D001 window,
   * FIX-015 NaN, etc.) as the V1 path. AND/OR/NOT are handled by FixatePredicateCompiler, which
   * calls this for the leaves. Returns None for anything not pushable (col-vs-col, nested ref,
   * unsupported op/type, non-literal operand) so the whole predicate falls back to Spark.
   */
  def compilePredicateLeaf(
      p: Predicate,
      schema: StructType,
      positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] = {
    val ch = p.children()
    p.name() match {
      case op @ ("=" | "<" | "<=" | ">" | ">=") if ch.length == 2 =>
        compileComparison(op, ch(0), ch(1), schema, positions)
      case "IS_NULL" if ch.length == 1 =>
        refName(ch(0)).flatMap(a => buildOperandlessFilter(a, 5.toByte, schema, positions))
      case "IS_NOT_NULL" if ch.length == 1 =>
        refName(ch(0)).flatMap(a => buildOperandlessFilter(a, 6.toByte, schema, positions))
      case "STARTS_WITH" if ch.length == 2 =>
        for {
          attr <- refName(ch(0)); v <- litValue(ch(1)) if v != null
          pf <- buildStartsWithFilter(attr, v.toString, schema, positions)
        } yield pf
      case "ENDS_WITH" if ch.length == 2 =>
        for {
          attr <- refName(ch(0)); v <- litValue(ch(1)) if v != null
          pf <- buildEndsWithFilter(attr, v.toString, schema, positions)
        } yield pf
      case "IN" if ch.length >= 2 =>
        refName(ch(0)).flatMap { attr =>
          val vals = ch.drop(1).map(litValue)
          if (vals.exists(_.isEmpty)) None
          else buildInFilter(attr, vals.map(_.get), schema, positions)
        }
      case _ => None
    }
  }

  /**
   * Compiles a comparison whose left side may be a plain column OR a pushable scalar function:
   *   - CHAR_LENGTH(col) <cmp> N  → byte-length comparison (memrchr, no String).
   *   - SUBSTRING(col, pos, len) = literal  (equality only) → byte-window memcmp.
   *   - year/month/day(col) = N  (Extract, equality only) → byte-window memcmp on a COMPACT
   *     fixed-width date format (yyyyMMdd…); non-constant-width formats decline (fall back).
   */
  private def compileComparison(
      op: String, lhs: Expression, rhs: Expression, schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] = {
    refName(lhs) match {
      case Some(attr) => // plain column comparison (existing path)
        litValue(rhs).flatMap(v => buildPushedFilter(attr, cmpOpCode(op), v, schema, positions))
      case None => lhs match {
        case g: GeneralScalarExpression if g.name() == "CHAR_LENGTH" && g.children().length == 1 =>
          for {
            attr <- refName(g.children()(0)); n <- litValue(rhs).flatMap(asInt)
            pf <- buildCharLengthFilter(attr, cmpOpCode(op), n, schema, positions)
          } yield pf
        case ex: Extract if op == "=" =>
          buildDatePartEq(ex, rhs, schema, positions)
        case _ => None
      }
    }
  }

  private def cmpOpCode(name: String): Byte = name match {
    case "="  => 0; case "<"  => 1; case "<=" => 2; case ">"  => 3; case ">=" => 4
  }

  private def asInt(v: Any): Option[Int] = v match {
    case n: Number => Some(n.intValue())
    case _         => None
  }

  /** Extracts a single-part (top-level) column name from a V2 NamedReference; None for a nested
   *  or non-reference expression (we only push top-level columns). */
  private def refName(e: Expression): Option[String] = e match {
    case r: NamedReference if r.fieldNames().length == 1 => Some(r.fieldNames()(0))
    case _ => None
  }

  /** Converts a V2 literal operand to the external value the per-type builders expect (Catalyst
   *  stores Strings as UTF8String; Dates as epoch-day Int; Decimals as Spark Decimal — all of
   *  which the builders already handle). None for a non-literal operand (e.g. col-vs-col). */
  private def litValue(e: Expression): Option[Any] = e match {
    case l: Literal[_] => l.value() match {
      case u: UTF8String => Some(u.toString)
      case other         => Some(other)
    }
    case _ => None
  }

  /**
   * FIX-002: Exposes the column-position resolution so the scan builder can drive
   * `compileOne` to decide pushability using the exact same admissibility logic as the
   * compiler (no separate, drift-prone isFilterSupported heuristic).
   */
  def fieldPositions(
      schema: StructType,
      options: JMap[String, String]
  ): Map[String, (Int, Int)] = buildFieldPositions(schema, options)

  /**
   * Builds a PushedFilter helper instance, carrying the column's source byte offset/
   * length so the native engine can read it without the (possibly pruned) blueprint.
   */
  private def buildPushedFilter(
      attr: String, op: Byte, value: Any, schema: StructType,
      positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] = {
    val fieldIdx = schema.fieldNames.indexOf(attr)
    if (fieldIdx < 0) return None
    val (off, len) = positions.getOrElse(attr, return None)

    // AUDIT-D001: when a fixed record_length is declared, a filter whose source window
    // (off + len) exceeds it must NOT be pushed — the native engine would slice a short
    // record and keep/drop the wrong rows. Decline so Spark evaluates the predicate against
    // the correctly-parsed/null field. record_length 0 (delimited / unknown) skips the check.
    val recordLength = positions.get(RecordLengthKey).map(_._1).getOrElse(0)
    if (recordLength > 0 && off + len > recordLength) return None

    val field = schema.fields(fieldIdx)
    field.dataType match {
      case StringType =>
        Some(PushedFilter(fieldIdx, FixateFieldType.String, op, 0, 0L, if (value != null) value.toString else "", off, len))
      case IntegerType =>
        // FIX-002: an unparseable literal must NOT default to 0 (that would silently change
        // the threshold); a None propagates "not pushed" so Spark filters post-scan.
        // AUDIT-C004: an out-of-Int-range literal must NOT be pushed (intValue() would wrap),
        // so buildBoundedIntVal declines when the value does not fit the target column type.
        buildBoundedIntVal(value, Int.MinValue.toLong, Int.MaxValue.toLong)
          .map(v => PushedFilter(fieldIdx, FixateFieldType.Int, op, v, 0L, null, off, len))
      case ShortType =>
        buildBoundedIntVal(value, Short.MinValue.toLong, Short.MaxValue.toLong)
          .map(v => PushedFilter(fieldIdx, FixateFieldType.Short, op, v, 0L, null, off, len))
      case ByteType =>
        buildBoundedIntVal(value, Byte.MinValue.toLong, Byte.MaxValue.toLong)
          .map(v => PushedFilter(fieldIdx, FixateFieldType.ByteType, op, v, 0L, null, off, len))
      case LongType =>
        buildLongVal(value).map(v => PushedFilter(fieldIdx, FixateFieldType.Long, op, 0, v, null, off, len))
      case FloatType =>
        // Compare at f32 precision: round the comparand to f32 (the native side narrows the
        // parsed field to f32 too), so both sides share the column's stored precision.
        buildDoubleVal(value).map(d =>
          PushedFilter(fieldIdx, FixateFieldType.Float, op, 0, 0L, null, off, len, valDouble = d.toFloat.toDouble))
      case DoubleType =>
        buildDoubleVal(value).map(d =>
          PushedFilter(fieldIdx, FixateFieldType.Double, op, 0, 0L, null, off, len, valDouble = d))
      case dt: DecimalType =>
        // Carry the literal as a plain (non-scientific) string; the native side parses it and
        // the field to the same precision/scale and compares the unscaled integers.
        buildDecimalStr(value).map(s =>
          PushedFilter(fieldIdx, FixateFieldType.Decimal, op, 0, 0L, s, off, len,
            precision = dt.precision.toByte, scale = dt.scale.toByte))
      case BooleanType if op == 0 => // only EqualTo is pushed for booleans
        val b = value match {
          case bv: JBoolean => bv.booleanValue()
          case s: String             => s.equalsIgnoreCase("true")
          case _                     => false
        }
        Some(PushedFilter(fieldIdx, FixateFieldType.Boolean, op, if (b) 1 else 0, 0L, null, off, len))
      case DateType =>
        // val_str carries the parse format (overloaded for date filters; empty => the
        // field is an integer epoch-day). val_int carries the epoch-day threshold.
        epochDaysOf(value).map { days =>
          val fmt = if (field.metadata.contains("format")) field.metadata.getString("format") else ""
          PushedFilter(fieldIdx, FixateFieldType.Date, op, days, 0L, fmt, off, len)
        }
      case _ =>
        None
    }
  }

  /**
   * Gap #4: resolves a column's (fieldIdx, off, len, typeCode) for the operand-carrying ops
   * below, applying the same fieldIdx/position/record_length validation as buildPushedFilter.
   * Returns None when the column is absent or its window runs past a declared record_length.
   */
  private def resolveColumn(
      attr: String, schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[(Int, Int, Int, StructField)] = {
    val fieldIdx = schema.fieldNames.indexOf(attr)
    if (fieldIdx < 0) return None
    val (off, len) = positions.getOrElse(attr, return None)
    val recordLength = positions.get(RecordLengthKey).map(_._1).getOrElse(0)
    if (recordLength > 0 && off + len > recordLength) return None
    Some((fieldIdx, off, len, schema.fields(fieldIdx)))
  }

  /** Gap #4: builds an operand-less IsNull/IsNotNull pushed filter for any top-level column. */
  private def buildOperandlessFilter(
      attr: String, op: Byte, schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] =
    resolveColumn(attr, schema, positions).map { case (idx, off, len, field) =>
      PushedFilter(idx, nativeTypeCodeOf(field), op, 0, 0L, null, off, len)
    }

  /** Gap #4: builds a StringStartsWith pushed filter (String columns only); the prefix is
   * carried in valStr (serialized as UTF-8 bytes, like the string-comparison ops). */
  private def buildStartsWithFilter(
      attr: String, prefix: String, schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] =
    resolveColumn(attr, schema, positions).flatMap { case (idx, off, len, field) =>
      if (field.dataType != StringType || prefix == null) None
      else Some(PushedFilter(idx, FixateFieldType.String, 8.toByte, 0, 0L, prefix, off, len))
    }

  /** V2 function call: endswith(col, suffix) — memcmp of the field's trailing bytes (op 10). */
  private def buildEndsWithFilter(
      attr: String, suffix: String, schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] =
    resolveColumn(attr, schema, positions).flatMap { case (idx, off, len, field) =>
      if (field.dataType != StringType || suffix == null) None
      else Some(PushedFilter(idx, FixateFieldType.String, 10.toByte, 0, 0L, suffix, off, len))
    }

  /** V2 function call: length(col) <cmp> N — trimmed byte-length comparison (op 9). The
   *  comparison sub-op (0=Eq..4=Ge) rides in the `precision` slot (unused for String). */
  private def buildCharLengthFilter(
      attr: String, cmpOp: Byte, n: Int, schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] =
    resolveColumn(attr, schema, positions).flatMap { case (idx, off, len, field) =>
      if (field.dataType != StringType || n < 0) None
      else Some(PushedFilter(idx, FixateFieldType.String, 9.toByte, n, 0L, null, off, len, precision = cmpOp))
    }

  /** V2 function call: year/month/day(dateCol) = N — a byte-window equality (op 11, SubstringEq)
   *  on a COMPACT fixed-width date format (e.g. yyyyMMdd), turning a full date parse into a small
   *  memcmp. Declines for non-constant-width formats (e.g. yyyy-MM-dd month/day) — Spark handles
   *  those. val_int = byte offset of the component within the field; val_str = the zero-padded
   *  expected digits. */
  private def buildDatePartEq(
      ex: Extract, rhs: Expression, schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] = {
    val attrOpt = refName(ex.source())
    if (attrOpt.isEmpty) return None
    resolveColumn(attrOpt.get, schema, positions).flatMap { case (idx, off, len, field) =>
      if (field.dataType != DateType || !field.metadata.contains("format")) None
      else datePartWindow(field.metadata.getString("format"), ex.field()).flatMap { case (subOff, width) =>
        litValue(rhs).flatMap(asInt).filter(_ >= 0).flatMap { n =>
          val expected = "%0" + width + "d" format n
          // Decline if the literal needs more digits than the component width (can never match
          // exactly via a fixed-width memcmp).
          if (expected.length != width) None
          else Some(PushedFilter(idx, FixateFieldType.Date, 11.toByte, subOff, 0L, expected, off, len))
        }
      }
    }
  }

  /** Maps a date component to its (byteOffset, width) within a COMPACT date format. YEAR works for
   *  any format whose first token is the 4-digit year (incl. yyyy-MM-dd); MONTH/DAY only for the
   *  separator-free compact forms where their byte position is constant. None ⇒ decline. */
  private def datePartWindow(format: String, part: String): Option[(Int, Int)] = part match {
    case "YEAR"  if format.startsWith("yyyy") || format.startsWith("uuuu") => Some((0, 4))
    case "MONTH" if format.startsWith("yyyyMM") || format.startsWith("uuuuMM") => Some((4, 2))
    case "DAY"   if format.startsWith("yyyyMMdd") || format.startsWith("uuuuMMdd") => Some((6, 2))
    case _ => None
  }

  /** Gap #4: builds an In (membership) pushed filter. The value set is serialized to a raw
   * binary blob in valBytes (numeric columns: packed little-endian i64; String columns:
   * (i32 length, bytes) entries) and the element count is carried in valInt. Declines (None)
   * if any element fails to coerce/fit, leaving the whole In to Spark. */
  private def buildInFilter(
      attr: String, values: Array[Any], schema: StructType, positions: Map[String, (Int, Int)]
  ): Option[PushedFilter] = {
    if (values == null || values.isEmpty) return None
    resolveColumn(attr, schema, positions).flatMap { case (idx, off, len, field) =>
      field.dataType match {
        case IntegerType | LongType | ShortType | ByteType =>
          val (min, max) = field.dataType match {
            case IntegerType => (Int.MinValue.toLong, Int.MaxValue.toLong)
            case ShortType   => (Short.MinValue.toLong, Short.MaxValue.toLong)
            case ByteType    => (Byte.MinValue.toLong, Byte.MaxValue.toLong)
            case _           => (Long.MinValue, Long.MaxValue)
          }
          val longs = values.map(v => buildLongVal(v).filter(x => x >= min && x <= max))
          if (longs.exists(_.isEmpty)) None
          else {
            val bb = ByteBuffer.allocate(longs.length * 8).order(ByteOrder.LITTLE_ENDIAN)
            longs.foreach(o => bb.putLong(o.get))
            Some(PushedFilter(idx, nativeTypeCodeOf(field), 7.toByte, longs.length, 0L, null, off, len, valBytes = bb.array()))
          }
        case StringType =>
          val strs = values.map(v => if (v != null) Some(v.toString) else None)
          if (strs.exists(_.isEmpty)) None
          else {
            val encoded = strs.map(_.get.getBytes("UTF-8"))
            val total = encoded.map(_.length + 4).sum
            val bb = ByteBuffer.allocate(total).order(ByteOrder.LITTLE_ENDIAN)
            encoded.foreach { b => bb.putInt(b.length); bb.put(b) }
            Some(PushedFilter(idx, FixateFieldType.String, 7.toByte, encoded.length, 0L, null, off, len, valBytes = bb.array()))
          }
        case _ => None
      }
    }
  }

  /** Maps a column's Spark DataType to the native FixateFieldType code (Gap #4 helper). */
  private def nativeTypeCodeOf(field: StructField): Byte = field.dataType match {
    case IntegerType   => FixateFieldType.Int
    case LongType      => FixateFieldType.Long
    case ShortType     => FixateFieldType.Short
    case ByteType      => FixateFieldType.ByteType
    case StringType    => FixateFieldType.String
    case DoubleType    => FixateFieldType.Double
    case FloatType     => FixateFieldType.Float
    case BooleanType   => FixateFieldType.Boolean
    case DateType      => FixateFieldType.Date
    case _: DecimalType => FixateFieldType.Decimal
    case _             => FixateFieldType.String
  }

  /** Converts a Spark DateType filter value to epoch days, accepting the external
   * java.sql.Date / LocalDate forms (and a numeric epoch-day fallback). */
  private def epochDaysOf(value: Any): Option[Int] = value match {
    case d: java.sql.Date        => Some(d.toLocalDate.toEpochDay.toInt)
    case ld: LocalDate => Some(ld.toEpochDay.toInt)
    case n: Number               => Some(n.intValue())
    case _                       => None
  }

  /** Resolves each top-level column's (offset, length) the same way the schema
   * compiler does: metadata "offset"/"length", else col.<name>.length and a running offset. */
  private def buildFieldPositions(
      schema: StructType,
      options: JMap[String, String]
  ): Map[String, (Int, Int)] = {
    val out = LinkedHashMap[String, (Int, Int)]()
    var running = 0
    for (field <- schema.fields) {
      val md = field.metadata
      val len = if (md.contains("length")) md.getLong("length").toInt
        else options.getOrDefault(s"col.${field.name}.length", "0").toInt
      val off = if (md.contains("offset")) md.getLong("offset").toInt else running
      out.put(field.name, (off, len))
      running = off + len
    }
    // AUDIT-D001: thread the declared fixed record_length (option "record_length", 0 when
    // absent/delimited) into the positions map under a reserved key so compileOne can decline
    // to push a filter whose source window (offset+length) runs past the record. Field names
    // cannot collide with this key (it contains '$' delimiters not valid in a Spark column).
    val recordLength =
      try options.getOrDefault("record_length", "0").toInt catch { case _: NumberFormatException => 0 }
    out.put(RecordLengthKey, (recordLength, 0))
    out.toMap
  }

  /** Reserved positions-map key carrying the fixed record_length (AUDIT-D001). */
  private val RecordLengthKey = "$record_length$"

  /**
   * AUDIT-C004: Coerces a filter value to an Int comparand, but ONLY if it fits within the
   * target column type's [min, max] range. The value is first resolved as a Long (no lossy
   * intValue() truncation) and then bounds-checked; an out-of-range or unparseable literal
   * returns None so the filter is not pushed (and Spark evaluates the semantically-correct
   * predicate post-scan) rather than being silently wrapped to a wrong threshold.
   */
  private def buildBoundedIntVal(value: Any, min: Long, max: Long): Option[Int] =
    buildLongVal(value).filter(v => v >= min && v <= max).map(_.toInt)

  /**
   * Coerces filter values to long. FIX-002: returns None for unparseable/null values
   * (see buildIntVal) rather than silently defaulting to 0.
   */
  private def buildLongVal(value: Any): Option[Long] = value match {
    case n: Number => Some(n.longValue())
    case s: String => try Some(s.trim.toLong) catch { case _: NumberFormatException => None }
    case _         => None
  }

  /** Coerces a Float/Double filter value to a Double comparand; None (not pushed) on
   * null/unparseable, so Spark evaluates it post-scan. NaN/±Infinity are also NOT pushed:
   * the native comparator uses raw IEEE compares (NaN != NaN), which diverges from Spark's
   * NaN-aware filter semantics — so those fall back to Spark to stay correct. */
  private def buildDoubleVal(value: Any): Option[Double] = {
    val d = value match {
      case n: Number => Some(n.doubleValue())
      case s: String => try Some(s.trim.toDouble) catch { case _: NumberFormatException => None }
      case _         => None
    }
    // AUDIT-C003: the native comparator uses raw IEEE compares, so a signed-zero (-0.0)
    // literal would be pushed with the -0.0 bit pattern and never match a stored +0.0 (and
    // vice-versa), diverging from Spark's -0.0 == 0.0 semantics. Normalize -0.0 -> +0.0 by
    // adding 0.0 (which collapses the negative zero) so the pushed comparand carries +0.0's
    // bits. NaN/±Infinity are still declined.
    d.filter(v => !v.isNaN && !v.isInfinite).map(v => v + 0.0)
  }

  /** Coerces a Decimal filter value to a plain (non-scientific) decimal string the native
   * decimal parser accepts; None (not pushed) on null/unsupported forms. */
  private def buildDecimalStr(value: Any): Option[String] = value match {
    case bd: JBigDecimal              => Some(bd.toPlainString)
    case d: Decimal => Some(d.toJavaBigDecimal.toPlainString)
    case bd: BigDecimal                        => Some(bd.bigDecimal.toPlainString)
    case n: Number                             => Some(BigDecimal(n.toString).bigDecimal.toPlainString)
    case s: String => try Some(BigDecimal(s.trim).bigDecimal.toPlainString) catch { case _: NumberFormatException => None }
    case _                                     => None
  }
}
