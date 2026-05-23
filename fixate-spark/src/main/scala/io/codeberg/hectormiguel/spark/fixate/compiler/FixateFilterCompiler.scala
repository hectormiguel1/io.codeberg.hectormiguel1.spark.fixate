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

    pushedFilters.flatMap {
      case sources.EqualTo(attr, value)            => buildPushedFilter(attr, 0.toByte, value, schema, positions)
      case sources.LessThan(attr, value)           => buildPushedFilter(attr, 1.toByte, value, schema, positions)
      case sources.LessThanOrEqual(attr, value)    => buildPushedFilter(attr, 2.toByte, value, schema, positions)
      case sources.GreaterThan(attr, value)        => buildPushedFilter(attr, 3.toByte, value, schema, positions)
      case sources.GreaterThanOrEqual(attr, value) => buildPushedFilter(attr, 4.toByte, value, schema, positions)
      case _                                       => None
    }
  }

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

    val dataType = schema.fields(fieldIdx).dataType
    dataType match {
      case StringType =>
        Some(PushedFilter(fieldIdx, FixateFieldType.String, op, 0, 0L, if (value != null) value.toString else "", off, len))
      case IntegerType =>
        Some(PushedFilter(fieldIdx, FixateFieldType.Int, op, buildIntVal(value), 0L, null, off, len))
      case LongType =>
        Some(PushedFilter(fieldIdx, FixateFieldType.Long, op, 0, buildLongVal(value), null, off, len))
      case _ =>
        None
    }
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
   * Coerces filter values to integer.
   */
  private def buildIntVal(value: Any): Int = value match {
    case n: Number => n.intValue()
    case s: String => s.toInt
    case _ => 0
  }

  /**
   * Coerces filter values to long.
   */
  private def buildLongVal(value: Any): Long = value match {
    case n: Number => n.longValue()
    case s: String => s.toLong
    case _ => 0L
  }
}
