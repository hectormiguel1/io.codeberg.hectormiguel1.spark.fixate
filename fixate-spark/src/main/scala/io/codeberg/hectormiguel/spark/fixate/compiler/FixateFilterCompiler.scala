package io.codeberg.hectormiguel.spark.fixate.compiler

import org.apache.spark.sql.sources
import org.apache.spark.sql.types._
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
    srcLength: Int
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
      options: java.util.Map[String, String]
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
    case _                                       => None
  }

  /**
   * FIX-002: Exposes the column-position resolution so the scan builder can drive
   * `compileOne` to decide pushability using the exact same admissibility logic as the
   * compiler (no separate, drift-prone isFilterSupported heuristic).
   */
  def fieldPositions(
      schema: StructType,
      options: java.util.Map[String, String]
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

    val field = schema.fields(fieldIdx)
    field.dataType match {
      case StringType =>
        Some(PushedFilter(fieldIdx, FixateFieldType.String, op, 0, 0L, if (value != null) value.toString else "", off, len))
      case IntegerType =>
        // FIX-002: an unparseable literal must NOT default to 0 (that would silently change
        // the threshold); a None propagates "not pushed" so Spark filters post-scan.
        buildIntVal(value).map(v => PushedFilter(fieldIdx, FixateFieldType.Int, op, v, 0L, null, off, len))
      case ShortType =>
        buildIntVal(value).map(v => PushedFilter(fieldIdx, FixateFieldType.Short, op, v, 0L, null, off, len))
      case ByteType =>
        buildIntVal(value).map(v => PushedFilter(fieldIdx, FixateFieldType.ByteType, op, v, 0L, null, off, len))
      case LongType =>
        buildLongVal(value).map(v => PushedFilter(fieldIdx, FixateFieldType.Long, op, 0, v, null, off, len))
      case BooleanType if op == 0 => // only EqualTo is pushed for booleans
        val b = value match {
          case bv: java.lang.Boolean => bv.booleanValue()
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

  /** Converts a Spark DateType filter value to epoch days, accepting the external
   * java.sql.Date / java.time.LocalDate forms (and a numeric epoch-day fallback). */
  private def epochDaysOf(value: Any): Option[Int] = value match {
    case d: java.sql.Date        => Some(d.toLocalDate.toEpochDay.toInt)
    case ld: java.time.LocalDate => Some(ld.toEpochDay.toInt)
    case n: Number               => Some(n.intValue())
    case _                       => None
  }

  /** Resolves each top-level column's (offset, length) the same way the schema
   * compiler does: metadata "offset"/"length", else col.<name>.length and a running offset. */
  private def buildFieldPositions(
      schema: StructType,
      options: java.util.Map[String, String]
  ): Map[String, (Int, Int)] = {
    val out = scala.collection.mutable.LinkedHashMap[String, (Int, Int)]()
    var running = 0
    for (field <- schema.fields) {
      val md = field.metadata
      val len = if (md.contains("length")) md.getLong("length").toInt
        else options.getOrDefault(s"col.${field.name}.length", "0").toInt
      val off = if (md.contains("offset")) md.getLong("offset").toInt else running
      out.put(field.name, (off, len))
      running = off + len
    }
    out.toMap
  }

  /**
   * Coerces filter values to integer. FIX-002: returns None (rather than a misleading 0)
   * for null or any value that cannot be parsed, so the caller treats the filter as not
   * pushed instead of compiling a wrong `== 0` style threshold.
   */
  private def buildIntVal(value: Any): Option[Int] = value match {
    case n: Number => Some(n.intValue())
    case s: String => try Some(s.trim.toInt) catch { case _: NumberFormatException => None }
    case _         => None
  }

  /**
   * Coerces filter values to long. FIX-002: returns None for unparseable/null values
   * (see buildIntVal) rather than silently defaulting to 0.
   */
  private def buildLongVal(value: Any): Option[Long] = value match {
    case n: Number => Some(n.longValue())
    case s: String => try Some(s.trim.toLong) catch { case _: NumberFormatException => None }
    case _         => None
  }
}
