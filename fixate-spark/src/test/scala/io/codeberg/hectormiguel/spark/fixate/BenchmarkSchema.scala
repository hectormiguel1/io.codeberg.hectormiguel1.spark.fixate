package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.types._

/**
 * BenchmarkSchema encapsulates the wide performance testing schema and documents
 * the record byte layout used by both the generator and the native parser.
 *
 * === Record Layout Details ===
 * Total Record Length: 1780 bytes of fields + 1 byte newline ('\n') = 1781 bytes.
 *
 * 1. String Columns (90 columns, 10 bytes each):
 *    - Offsets: 0 to 900
 *    - Fields: str_1 to str_90
 *
 * 2. Integer Columns (90 columns, 8 bytes each):
 *    - Offsets: 900 to 1620
 *    - Fields: int_1 to int_90
 *
 * 3. Struct Columns (5 nested Struct columns, 8 bytes each):
 *    - Offsets: 1620 to 1660
 *    - Fields: struct_1 to struct_5
 *    - Child fields:
 *      - name: String (5 bytes, offset 0 within struct)
 *      - age: Integer (3 bytes, offset 5 within struct)
 *
 * 4. Array Columns (5 Array columns, 8 bytes each):
 *    - Offsets: 1660 to 1700
 *    - Fields: array_1 to array_5
 *    - Elements: 4 elements of 2 bytes each (IntegerType)
 *
 * 5. Array-of-Structs Columns (10 Array-of-Structs columns, 8 bytes each):
 *    - Offsets: 1700 to 1780
 *    - Fields: array_struct_1 to array_struct_10
 *    - Elements: 2 elements of Struct (total 8 bytes).
 *      - Struct layout: val (Integer, 2 bytes), code (String, 2 bytes)
 */
object BenchmarkSchema {

  // The 110 scalar columns shared by both layouts (str/int/long/dec/bool/dbl/flt/
  // sht/byt/date/ts, 10 each). Returns the built struct and the byte offset that
  // follows it (where nested columns begin in the wide layout).
  private def buildFlat(): (StructType, Long) = {
    val s0 = new StructType()
    val (s1, o1) = addCols(s0, "str", StringType, 10, 10, 0L)
    val (s2, o2) = addCols(s1, "int", IntegerType, 10, 8, o1)
    val (s3, o3) = addCols(s2, "long", LongType, 10, 12, o2)
    val (s4, o4) = addCols(s3, "dec", DecimalType(15, 4), 10, 15, o3)
    val (s5, o5) = addCols(s4, "bool", BooleanType, 10, 5, o4)
    // Real scalar/temporal types (the generator already writes compatible bytes:
    // %.6f floats, small ints, and date/timestamp strings).
    val (s6, o6) = addCols(s5, "dbl", DoubleType, 10, 12, o5)
    val (s7, o7) = addCols(s6, "flt", FloatType, 10, 10, o6)
    val (s8, o8) = addCols(s7, "sht", ShortType, 10, 6, o7)
    val (s9, o9) = addCols(s8, "byt", ByteType, 10, 4, o8)
    val (s10, o10) = addCols(s9, "date", DateType, 10, 10, o9, "yyyy-MM-dd")
    addCols(s10, "ts", TimestampType, 10, 23, o10, "yyyy-MM-dd HH:mm:ss.SSS")
  }

  /** Flat layout: 110 scalar columns, no nested struct/array fields. */
  val flatSchema: StructType = buildFlat()._1

  /** Wide layout: flat columns plus 30 nested struct/array/array-of-struct columns. */
  val wideSchema: StructType = {
    val (s11, o11) = buildFlat()
    val (s12, o12) = addStructCols(s11, o11)
    val (s13, o13) = addArrayCols(s12, o12)
    val (s14, _) = addArrayStructCols(s13, o13)
    s14
  }

  private def addCols(
      struct: StructType,
      prefix: String,
      dataType: DataType,
      count: Int,
      len: Int,
      offset: Long,
      format: String = null
  ): (StructType, Long) = {
    var s = struct
    var off = offset
    for (i <- 1 to count) {
      val mb = new MetadataBuilder().putLong("offset", off).putLong("length", len)
      if (format != null) mb.putString("format", format)
      s = s.add(s"${prefix}_$i", dataType, false, mb.build())
      off += len
    }
    (s, off)
  }

  private def addStructCols(struct: StructType, offset: Long): (StructType, Long) = {
    val nested = new StructType()
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())
      .add("age", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
    var s = struct
    var off = offset
    for (i <- 1 to 10) {
      s = s.add(
        s"struct_$i",
        nested,
        false,
        new MetadataBuilder().putLong("offset", off).putLong("length", 8).build()
      )
      off += 8
    }
    (s, off)
  }

  private def addArrayCols(struct: StructType, offset: Long): (StructType, Long) = {
    val nestedArraySchema = ArrayType(IntegerType, false)
    var s = struct
    var off = offset
    for (i <- 1 to 10) {
      val meta = new MetadataBuilder()
        .putLong("offset", off)
        .putLong("length", 8)
        .putLong("array_count", 4)
        .putLong("element_length", 2)
        .build()
      s = s.add(s"array_$i", nestedArraySchema, false, meta)
      off += 8
    }
    (s, off)
  }

  private def addArrayStructCols(struct: StructType, offset: Long): (StructType, Long) = {
    val elemStructSchema = new StructType()
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 2).build())
      .add("code", StringType, false, new MetadataBuilder().putLong("length", 2).build())
    val arrayStructSchema = ArrayType(elemStructSchema, false)
    var s = struct
    var off = offset
    for (i <- 1 to 10) {
      val meta = new MetadataBuilder()
        .putLong("offset", off)
        .putLong("length", 8)
        .putLong("array_count", 2)
        .putLong("element_length", 4)
        .build()
      s = s.add(s"array_struct_$i", arrayStructSchema, false, meta)
      off += 8
    }
    (s, off)
  }
}
