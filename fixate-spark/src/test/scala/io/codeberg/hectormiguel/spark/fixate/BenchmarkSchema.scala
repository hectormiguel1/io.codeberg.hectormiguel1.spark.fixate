package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.types._

/**
 * BenchmarkSchema defines the performance-testing schemas and the exact record byte
 * layout shared by the native generator (`fixate-core/src/generator/generator.odin`) and
 * the native parser. The two MUST stay byte-for-byte in sync.
 *
 * === Flat layout — 140 scalar columns, record length 1711 (1710 field bytes + '\n') ===
 * Each group is 10 columns; offsets are cumulative in this order:
 *   str    (StringType,        10 × 10B)   bytes    0– 100
 *   int    (IntegerType,       10 ×  8B)         100– 180
 *   long   (LongType,          10 × 12B)         180– 300
 *   dec    (DecimalType(15,4), 10 × 15B)         300– 450   small decimal → i64 inline
 *   bool   (BooleanType,       10 ×  5B)         450– 500
 *   dbl    (DoubleType,        10 × 12B)         500– 620
 *   flt    (FloatType,         10 × 10B)         620– 720
 *   sht    (ShortType,         10 ×  6B)         720– 780
 *   byt    (ByteType,          10 ×  4B)         780– 820
 *   date   (DateType "yyyy-MM-dd", 10 × 10B)     820– 920
 *   ts     (TimestampType ".SSS", 10 × 23B)      920–1150
 *   decbig (DecimalType(28,6), 10 × 30B)        1150–1450   large decimal → i128 + BigInteger
 *   dateint(DateType, no format,10 ×  8B)       1450–1530   integer epoch-days fallback
 *   tsint  (TimestampType, no format,10 × 18B)  1530–1710   integer epoch-micros fallback
 * This set covers every flat parse path in the native engine.
 *
 * === Wide layout — flat + 30 nested columns, record length 1951 ===
 *   struct_1..10        (StructType{name:String(5), age:Int(3)}, 8B each)   1710–1790
 *   array_1..10         (ArrayType[Int], 4 elems × 2B = 8B each)            1790–1870
 *   array_struct_1..10  (ArrayType[Struct{val:Int(2), code:String(2)}],
 *                        2 elems × 4B = 8B each)                            1870–1950
 */
object BenchmarkSchema {

  // The 140 scalar columns shared by both layouts (str/int/long/dec/bool/dbl/flt/
  // sht/byt/date/ts/decbig/dateint/tsint, 10 each). This set covers EVERY flat parse path
  // in the native engine: the var-len String path, every inline numeric, the small-decimal
  // (i64) AND large-decimal (i128 + BigInteger var-len) paths, the format-driven Date/
  // Timestamp paths, and the integer-epoch fallback Date/Timestamp paths (no format).
  // Returns the built struct and the byte offset that follows it (where nested columns
  // begin in the wide layout).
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
    val (s11, o11) = addCols(s10, "ts", TimestampType, 10, 23, o10, "yyyy-MM-dd HH:mm:ss.SSS")
    // decbig: precision > 18 → native i128 accumulator + BigInteger var-len write path.
    val (s12, o12) = addCols(s11, "decbig", DecimalType(28, 6), 10, 30, o11)
    // dateint / tsint: NO format → integer epoch-days / epoch-micros fallback parse path.
    val (s13, o13) = addCols(s12, "dateint", DateType, 10, 8, o12)
    addCols(s13, "tsint", TimestampType, 10, 18, o13)
  }

  /** Flat layout: 140 scalar columns, no nested struct/array fields. */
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
