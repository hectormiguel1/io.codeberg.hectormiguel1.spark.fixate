package io.codeberg.hectormiguel.spark.fixate.compiler

import org.apache.spark.sql.types._
import org.apache.spark.sql.connector.expressions.NamedReference
import org.apache.spark.sql.connector.expressions.Expression
import org.apache.spark.sql.connector.expressions.aggregate._
import io.codeberg.hectormiguel.spark.fixate.jni.FixateFieldType
import java.util.{Map => JMap}
import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

/** Native aggregate operation codes (must match the Odin engine's FixateAggDef.op). */
object FixateAggOp {
  val CountStar: Byte = 0
  val Sum: Byte = 1
  val Min: Byte = 2
  val Max: Byte = 3
  val Count: Byte = 4
}

/**
 * One pushed aggregate, fully self-describing for the native engine.
 *
 * @param op One of FixateAggOp.
 * @param typeCode Source column FixateFieldType (0 for COUNT(*)).
 * @param precision Source decimal precision (0 if not decimal).
 * @param scale Source decimal scale (0 if not decimal).
 * @param srcOffset Byte offset of the source field within the record (0 for COUNT(*)).
 * @param srcLength Byte length of the source field (0 for COUNT(*)).
 * @param nullValue Per-column null sentinel string ("null_value" metadata), so the native
 *                  agg treats matching values as null exactly like the full-parse path.
 */
case class FixateAggDef(
    op: Byte, typeCode: Byte, precision: Byte, scale: Byte,
    srcOffset: Int, srcLength: Int, nullValue: Option[String] = None,
    format: Option[String] = None)

/**
 * Result of accepting an aggregate pushdown.
 *
 * @param defs The per-aggregate native definitions, in aggregateExpressions order.
 * @param partialSchema The partial-aggregate output schema Spark must see (readSchema);
 *                      each partition emits one row of this shape and Spark merges them.
 */
case class FixateAggSpec(defs: Array[FixateAggDef], partialSchema: StructType)

/**
 * Translates a Spark DSv2 Aggregation into a native aggregate spec, or None when any
 * part is unsupported (forcing Spark to keep doing the aggregation itself).
 *
 * Supported: global aggregates only (no GROUP BY), non-distinct COUNT(*), COUNT(col),
 * SUM/MIN/MAX over numeric columns. Partial-result types follow Spark's own rules so
 * the Spark-side final merge lines up.
 */
object FixateAggregateCompiler {

  def compile(
      aggregation: Aggregation,
      schema: StructType,
      options: JMap[String, String]
  ): Option[FixateAggSpec] = {
    if (aggregation.groupByExpressions().nonEmpty) return None
    val aggs = aggregation.aggregateExpressions()
    if (aggs.isEmpty) return None

    val positions = buildFieldPositions(schema, options)
    val defs = new ArrayBuffer[FixateAggDef](aggs.length)
    val fields = new ArrayBuffer[StructField](aggs.length)

    var i = 0
    while (i < aggs.length) {
      compileOne(aggs(i), schema, positions, i) match {
        case Some((d, f)) => defs += d; fields += f
        case None         => return None
      }
      i += 1
    }
    Some(FixateAggSpec(defs.toArray, StructType(fields.toArray)))
  }

  private def compileOne(
      func: AggregateFunc,
      schema: StructType,
      positions: Map[String, (Int, Int)],
      idx: Int
  ): Option[(FixateAggDef, StructField)] = func match {
    case _: CountStar =>
      Some((FixateAggDef(FixateAggOp.CountStar, 0, 0, 0, 0, 0),
        StructField(s"count_star_$idx", LongType, nullable = false)))

    case c: Count if !c.isDistinct =>
      colInfo(c.column(), schema, positions).map { info =>
        (FixateAggDef(FixateAggOp.Count, info.typeCode, info.precision, info.scale, info.offset, info.length, info.nullValue, info.format),
          StructField(s"count_${info.name}", LongType, nullable = false))
      }

    case s: Sum if !s.isDistinct =>
      colInfo(s.column(), schema, positions).flatMap { info =>
        sumType(info.dataType).map { st =>
          (FixateAggDef(FixateAggOp.Sum, info.typeCode, info.precision, info.scale, info.offset, info.length, info.nullValue, info.format),
            StructField(s"sum_${info.name}", st, nullable = true))
        }
      }

    case m: Min =>
      colInfo(m.column(), schema, positions).filter(i => isMinMaxable(i.dataType)).map { info =>
        (FixateAggDef(FixateAggOp.Min, info.typeCode, info.precision, info.scale, info.offset, info.length, info.nullValue, info.format),
          StructField(s"min_${info.name}", info.dataType, nullable = true))
      }

    case m: Max =>
      colInfo(m.column(), schema, positions).filter(i => isMinMaxable(i.dataType)).map { info =>
        (FixateAggDef(FixateAggOp.Max, info.typeCode, info.precision, info.scale, info.offset, info.length, info.nullValue, info.format),
          StructField(s"max_${info.name}", info.dataType, nullable = true))
      }

    case _ => None
  }

  private case class ColInfo(
      name: String, dataType: DataType, typeCode: Byte,
      precision: Byte, scale: Byte, offset: Int, length: Int,
      nullValue: Option[String], format: Option[String])

  private def colInfo(
      expr: Expression,
      schema: StructType,
      positions: Map[String, (Int, Int)]
  ): Option[ColInfo] = expr match {
    case ref: NamedReference if ref.fieldNames().length == 1 =>
      val name = ref.fieldNames()(0)
      schema.fields.find(_.name == name).flatMap { field =>
        positions.get(name).flatMap { case (offset, length) =>
          fieldType(field.dataType).map { tc =>
            val (p, s) = field.dataType match {
              case dt: DecimalType => (dt.precision.toByte, dt.scale.toByte)
              case _               => (0.toByte, 0.toByte)
            }
            val nullValue =
              if (field.metadata != null && field.metadata.contains("null_value"))
                Some(field.metadata.getString("null_value"))
              else None
            val rawFormat =
              if (field.metadata != null && field.metadata.contains("format"))
                field.metadata.getString("format")
              else ""
            // For a Timestamp column, apply the per-column timezone resolution so MIN/MAX/COUNT
            // over it respect the same instant as the full-parse path. Other types pass through.
            val format = field.dataType match {
              case TimestampType =>
                val timezone =
                  if (field.metadata != null && field.metadata.contains("timezone"))
                    Some(field.metadata.getString("timezone"))
                  else None
                val eff = FixateSchemaCompiler.effectiveTimestampFormat(rawFormat, timezone)
                if (eff.nonEmpty) Some(eff) else None
              case _ =>
                if (rawFormat.nonEmpty) Some(rawFormat) else None
            }
            ColInfo(name, field.dataType, tc, p, s, offset, length, nullValue, format)
          }
        }
      }
    case _ => None
  }

  /**
   * Type of the pushed-SUM partial column the scan exposes to Spark, or None to DECLINE
   * pushing the SUM (Spark then computes it itself, correctly).
   *
   * This must be the type Spark's aggregate-pushdown rewrite expects as the re-applied
   * `Sum`'s child, NOT Spark's SUM *result* type. Spark 3.5's V2 rewrite produces
   * `Sum(addCastIfNeeded(pushedCol, sum.child.dataType))`: it ALWAYS casts the pushed partial
   * column back to the ORIGINAL `Sum.child` type before re-summing.
   *
   * For a DECIMAL column this makes pushed SUM unfixable (C3): a per-partition partial total
   * routinely exceeds the column's own precision (SUM of five `Decimal(9,0)` 999999999s =
   * 4999999995, 10 digits). Both partial-type choices then yield NULL:
   *   - declare partial `Decimal(p,s)`  -> the native partial value overflows precision p on read;
   *   - declare partial `Decimal(p+10,s)` -> Spark's forced `cast(pushedCol AS Decimal(p,s))`
   *     narrows and overflows.
   * Since Spark always narrows to `Sum.child` (the original `Decimal(p,s)`), no partial type
   * survives, so we DECLINE decimal SUM pushdown and let Spark sum it (with its own lossless
   * widening to Decimal(p+10,s)). MIN/MAX/COUNT over decimals still push — their partials are
   * actual element values that fit in `Decimal(p,s)`.
   *
   * Integral/float SUMs keep Spark's widened SUM result type (Long/Double): those reductions
   * are exact in the wider type and the existing pushdown tests rely on it.
   */
  private def sumType(dt: DataType): Option[DataType] = dt match {
    case ByteType | ShortType | IntegerType | LongType => Some(LongType)
    case _: DecimalType => None // decline: Spark's narrowing partial-cast overflows (C3)
    case FloatType | DoubleType => Some(DoubleType)
    case _ => None
  }

  private def isNumeric(dt: DataType): Boolean = dt match {
    case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType | _: DecimalType => true
    case _ => false
  }

  /** Types Fixate can MIN/MAX natively: the numerics plus the ordered Date/Timestamp
   * (compared as epoch days/micros) and Boolean (false < true). */
  private def isMinMaxable(dt: DataType): Boolean = dt match {
    case DateType | TimestampType | BooleanType => true
    case other                                  => isNumeric(other)
  }

  private def fieldType(dt: DataType): Option[Byte] = dt match {
    // String is included so COUNT(col) can push (it only needs null detection, which the
    // native CountCol path does for any leaf type). SUM/MIN/MAX still decline on String via
    // their sumType / isMinMaxable filters, so String never reaches a numeric accumulator.
    case StringType     => Some(FixateFieldType.String)
    case IntegerType    => Some(FixateFieldType.Int)
    case LongType       => Some(FixateFieldType.Long)
    case _: DecimalType => Some(FixateFieldType.Decimal)
    case DoubleType     => Some(FixateFieldType.Double)
    case FloatType      => Some(FixateFieldType.Float)
    case ShortType      => Some(FixateFieldType.Short)
    case ByteType       => Some(FixateFieldType.ByteType)
    case DateType       => Some(FixateFieldType.Date)
    case TimestampType  => Some(FixateFieldType.Timestamp)
    case BooleanType    => Some(FixateFieldType.Boolean)
    case _              => None
  }

  /** Resolves each top-level column's (offset, length) the same way the schema
   * compiler does: metadata "offset"/"length", else col.<name>.length option and a
   * running offset. */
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
    out.toMap
  }
}
