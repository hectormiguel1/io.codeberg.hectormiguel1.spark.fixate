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
    valStr: String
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
  def compileFilters(pushedFilters: Array[sources.Filter], schema: StructType): Array[PushedFilter] = {
    if (pushedFilters == null) return Array.empty
    
    pushedFilters.flatMap {
      case sources.EqualTo(attr, value) =>
        buildPushedFilter(attr, 0.toByte, value, schema)
      case sources.LessThan(attr, value) =>
        buildPushedFilter(attr, 1.toByte, value, schema)
      case sources.LessThanOrEqual(attr, value) =>
        buildPushedFilter(attr, 2.toByte, value, schema)
      case sources.GreaterThan(attr, value) =>
        buildPushedFilter(attr, 3.toByte, value, schema)
      case sources.GreaterThanOrEqual(attr, value) =>
        buildPushedFilter(attr, 4.toByte, value, schema)
      case _ =>
        None
    }
  }

  /**
   * Builds a PushedFilter helper instance.
   */
  private def buildPushedFilter(attr: String, op: Byte, value: Any, schema: StructType): Option[PushedFilter] = {
    val fieldIdx = schema.fieldNames.indexOf(attr)
    if (fieldIdx < 0) return None
    
    val dataType = schema.fields(fieldIdx).dataType
    dataType match {
      case StringType =>
        Some(PushedFilter(fieldIdx, FixateFieldType.String, op, 0, 0L, if (value != null) value.toString else ""))
      case IntegerType =>
        val intVal = buildIntVal(value)
        Some(PushedFilter(fieldIdx, FixateFieldType.Int, op, intVal, 0L, null))
      case LongType =>
        val longVal = buildLongVal(value)
        Some(PushedFilter(fieldIdx, FixateFieldType.Long, op, 0, longVal, null))
      case _ =>
        None
    }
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
