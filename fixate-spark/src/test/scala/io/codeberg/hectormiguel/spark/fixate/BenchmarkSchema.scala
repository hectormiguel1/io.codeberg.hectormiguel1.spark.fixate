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

  val wideSchema: StructType = {
    var struct = new StructType()
    var currentOffset = 0L

    // 1. 90 String columns (10 chars each)
    for (i <- 1 to 90) {
      struct = struct.add(
        s"str_$i",
        StringType,
        false,
        new MetadataBuilder()
          .putLong("offset", currentOffset)
          .putLong("length", 10)
          .build()
      )
      currentOffset += 10
    }

    // 2. 90 Integer columns (8 chars each)
    for (i <- 1 to 90) {
      struct = struct.add(
        s"int_$i",
        IntegerType,
        false,
        new MetadataBuilder()
          .putLong("offset", currentOffset)
          .putLong("length", 8)
          .build()
      )
      currentOffset += 8
    }

    // Struct element layout: 5 chars name, 3 chars age (total 8 chars)
    val nestedStructSchema = new StructType()
      .add(
        "name",
        StringType,
        false,
        new MetadataBuilder().putLong("length", 5).build()
      )
      .add(
        "age",
        IntegerType,
        false,
        new MetadataBuilder().putLong("length", 3).build()
      )

    // 3. 5 Struct columns (8 chars each)
    for (i <- 1 to 5) {
      struct = struct.add(
        s"struct_$i",
        nestedStructSchema,
        false,
        new MetadataBuilder()
          .putLong("offset", currentOffset)
          .putLong("length", 8)
          .build()
      )
      currentOffset += 8
    }

    // Array element layout: 4 elements of 2 chars each (total 8 chars)
    val nestedArraySchema = ArrayType(IntegerType, false)

    // 4. 5 Array columns (8 chars each)
    for (i <- 1 to 5) {
      val nestedArrayMetadata = new MetadataBuilder()
        .putLong("offset", currentOffset)
        .putLong("length", 8)
        .putLong("array_count", 4)
        .putLong("element_length", 2)
        .build()
      struct =
        struct.add(s"array_$i", nestedArraySchema, false, nestedArrayMetadata)
      currentOffset += 8
    }

    // Array of Struct element layout: 2 elements of Struct (total 8 chars)
    // Each nested struct element: val (2 chars), code (2 chars)
    val elemStructSchema = new StructType()
      .add(
        "val",
        IntegerType,
        false,
        new MetadataBuilder().putLong("length", 2).build()
      )
      .add(
        "code",
        StringType,
        false,
        new MetadataBuilder().putLong("length", 2).build()
      )
    val arrayStructSchema = ArrayType(elemStructSchema, false)

    // 5. 10 Array-of-Structs columns (8 chars each)
    for (i <- 1 to 10) {
      val arrayStructMetadata = new MetadataBuilder()
        .putLong("offset", currentOffset)
        .putLong("length", 8)
        .putLong("array_count", 2)
        .putLong("element_length", 4)
        .build()
      struct = struct.add(
        s"array_struct_$i",
        arrayStructSchema,
        false,
        arrayStructMetadata
      )
      currentOffset += 8
    }

    struct
  }
}
