package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import org.apache.spark.sql.{DataFrame, Encoder, Encoders, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema
import org.apache.spark.sql.types._

object BenchmarkBaseline {

  /**
   * A *fair* naive baseline for column-reduced queries: parses ONLY the requested
   * columns out of each fixed-width line (a real hand-written parser wouldn't
   * materialize all 110 fields just to keep a few). `fullSchema` must carry each
   * field's offset/length metadata.
   */
  def projectedBaseline(
      spark: SparkSession,
      fullSchema: StructType,
      cols: Seq[String],
      typeDir: File
  ): DataFrame = {
    val path = new File(typeDir, "benchmark_*.gz").getAbsolutePath
    val projSchema = StructType(cols.map(c => fullSchema(fullSchema.fieldIndex(c))))
    // (offset, length, parseFn) per projected column, resolved once on the driver.
    val specs: Array[(Int, Int, String => Any)] = cols.map { c =>
      val f = fullSchema(fullSchema.fieldIndex(c))
      (f.metadata.getLong("offset").toInt, f.metadata.getLong("length").toInt, parseFnFor(f.dataType))
    }.toArray
    implicit val encoder: Encoder[Row] = Encoders.row(projSchema)

    spark.read.text(path).map { row =>
      val line = row.getString(0)
      val values = new Array[Any](specs.length)
      var i = 0
      while (i < specs.length) {
        val (off, len, fn) = specs(i)
        values(i) = if (line.length >= off + len) fn(line.substring(off, off + len).trim) else null
        i += 1
      }
      new GenericRowWithSchema(values, projSchema).asInstanceOf[Row]
    }
  }

  /** Fair baseline for COUNT(*): just the decompressed lines, no field parsing. */
  def lineCountBaseline(spark: SparkSession, typeDir: File): DataFrame = {
    val path = new File(typeDir, "benchmark_*.gz").getAbsolutePath
    spark.read.text(path)
  }

  /** Per-type substring parse function mirroring the engine's supported types. */
  private def parseFnFor(dt: DataType): String => Any = dt match {
    case StringType     => (s: String) => s
    case IntegerType    => (s: String) => if (s.isEmpty) 0 else s.toInt
    case LongType       => (s: String) => if (s.isEmpty) 0L else s.toLong
    case DoubleType     => (s: String) => if (s.isEmpty) 0.0 else s.toDouble
    case FloatType      => (s: String) => if (s.isEmpty) 0.0f else s.toFloat
    case ShortType      => (s: String) => if (s.isEmpty) 0.toShort else s.toShort
    case ByteType       => (s: String) => if (s.isEmpty) 0.toByte else s.toByte
    case _: DecimalType => (s: String) => if (s.isEmpty) null else BigDecimal(s)
    case BooleanType    => (s: String) => s.equalsIgnoreCase("true")
    case DateType       => (s: String) => if (s.isEmpty) null else java.sql.Date.valueOf(s)
    case TimestampType  => (s: String) => if (s.isEmpty) null else java.sql.Timestamp.valueOf(s)
    case _              => (s: String) => s
  }

  private case class FlatSpec(
      colLen: Int,
      count: Int,
      defaultVal: Any,
      parseFn: String => Any
  )

  private case class ParseState(offset: Int, colIdx: Int)

  /** Constructs the baseline DataFrame by parsing compressed GZIP text lines
   * using substring slicing on the JVM.
   */
  def buildBaseline(
      spark: SparkSession,
      schema: StructType,
      typeDir: File,
      flat: Boolean
  ): DataFrame = {
    val path = new File(typeDir, "benchmark_*.gz").getAbsolutePath
    val fieldCount = schema.fields.length
    implicit val encoder: Encoder[Row] = Encoders.row(schema)

    spark.read.text(path).map { row =>
      val line = row.getString(0)
      val values = new Array[Any](fieldCount)

      val s0 = ParseState(0, 0)
      val s1 = parseFlat(line, values, FlatSpec(10, 10, "", identity), s0)
      val s2 = parseFlat(line, values, FlatSpec(8, 10, 0, s => if (s.isEmpty) 0 else s.toInt), s1)
      val s3 = parseFlat(line, values, FlatSpec(12, 10, 0L, s => if (s.isEmpty) 0L else s.toLong), s2)
      val s4 = parseFlat(line, values, FlatSpec(15, 10, null, s => if (s.isEmpty) null else BigDecimal(s)), s3)
      val s5 = parseFlat(line, values, FlatSpec(5, 10, false, s => s.equalsIgnoreCase("true")), s4)
      val s6 = parseFlat(line, values, FlatSpec(12, 10, null, s => if (s.isEmpty) null else s.toDouble), s5)
      val s7 = parseFlat(line, values, FlatSpec(10, 10, null, s => if (s.isEmpty) null else s.toFloat), s6)
      val s8 = parseFlat(line, values, FlatSpec(6, 10, 0.toShort, s => if (s.isEmpty) 0.toShort else s.toShort), s7)
      val s9 = parseFlat(line, values, FlatSpec(4, 10, 0.toByte, s => if (s.isEmpty) 0.toByte else s.toByte), s8)
      val s10 = parseFlat(line, values, FlatSpec(10, 10, null, s => if (s.isEmpty) null else java.sql.Date.valueOf(s)), s9)
      val s11 = parseFlat(line, values, FlatSpec(23, 10, null, s => if (s.isEmpty) null else java.sql.Timestamp.valueOf(s)), s10)
      if (!flat) {
        val s12 = parseStructs(line, values, s11)
        val s13 = parseArrays(line, values, s12)
        val _ = parseArrayStructs(line, values, s13)
      }

      new GenericRowWithSchema(values, schema).asInstanceOf[Row]
    }
  }

  private def parseFlat(
      line: String,
      values: Array[Any],
      spec: FlatSpec,
      state: ParseState
  ): ParseState = {
    var off = state.offset
    var col = state.colIdx
    // Comment: var used to accumulate loop counters and array indexes.
    for (i <- 1 to spec.count) {
      if (line.length >= off + spec.colLen) {
        val s = line.substring(off, off + spec.colLen).trim
        values(col) = spec.parseFn(s)
      } else {
        values(col) = spec.defaultVal
      }
      off += spec.colLen
      col += 1
    }
    ParseState(off, col)
  }

  private def parseStructs(
      line: String,
      values: Array[Any],
      state: ParseState
  ): ParseState = {
    var off = state.offset
    var col = state.colIdx
    // Comment: var used to track parsing offsets.
    for (i <- 1 to 10) {
      if (line.length >= off + 8) {
        val name = line.substring(off, off + 5).trim
        val ageStr = line.substring(off + 5, off + 8).trim
        val age = if (ageStr.isEmpty) 0 else ageStr.toInt
        values(col) = Row(name, age)
      } else {
        values(col) = Row("", 0)
      }
      off += 8
      col += 1
    }
    ParseState(off, col)
  }

  private def parseArrays(
      line: String,
      values: Array[Any],
      state: ParseState
  ): ParseState = {
    var off = state.offset
    var col = state.colIdx
    // Comment: var used to track array position and indices.
    for (i <- 1 to 10) {
      val arr = new Array[Int](4)
      for (e <- 0 until 4) {
        val childOff = off + e * 2
        arr(e) = if (line.length >= childOff + 2) {
          val s = line.substring(childOff, childOff + 2).trim
          if (s.isEmpty) 0 else s.toInt
        } else {
          0
        }
      }
      values(col) = arr.toSeq
      off += 8
      col += 1
    }
    ParseState(off, col)
  }

  private def parseArrayStructs(
      line: String,
      values: Array[Any],
      state: ParseState
  ): ParseState = {
    var off = state.offset
    var col = state.colIdx
    // Comment: var used to track structural indices and file offsets.
    for (i <- 1 to 10) {
      val arr = new Array[Row](2)
      for (e <- 0 until 2) {
        val childOff = off + e * 4
        if (line.length >= childOff + 4) {
          val valStr = line.substring(childOff, childOff + 2).trim
          val valInt = if (valStr.isEmpty) 0 else valStr.toInt
          val code = line.substring(childOff + 2, childOff + 4).trim
          arr(e) = Row(valInt, code)
        } else {
          arr(e) = Row(0, "")
        }
      }
      values(col) = arr.toSeq
      off += 8
      col += 1
    }
    ParseState(off, col)
  }
}
