package io.codeberg.hectormiguel.spark.fixate

import java.io.{File, FileOutputStream}
import java.nio.file.Files
import java.util.zip.GZIPOutputStream
import org.apache.spark.SparkException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import io.codeberg.hectormiguel.spark.fixate.jni._

/**
 * End-to-end integration and behavioral test suite for the Fixate data source.
 */
class FixateSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private var spark: SparkSession = _
  private var tempDir: File = _

  override def beforeAll(): Unit = {
    // Initialize a local SparkSession with native access enabled for testing
    spark = SparkSession.builder()
      .appName("FixateSpec")
      .master("local[2]")
      .config("spark.sql.catalog.local", "org.apache.spark.sql.connector.catalog.InMemoryCatalog")
      .getOrCreate()
      
    tempDir = Files.createTempDirectory("fixate-test-").toFile
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
    if (tempDir != null) {
      deleteRecursively(tempDir)
    }
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) {
      file.listFiles().foreach(deleteRecursively)
    }
    file.delete()
  }

  /**
   * Helper to write a plain text file.
   */
  private def writeTextFile(filename: String, content: String): String = {
    val file = new File(tempDir, filename)
    val fos = new FileOutputStream(file)
    fos.write(content.getBytes("UTF-8"))
    fos.close()
    file.getAbsolutePath
  }

  /**
   * Helper to write a file from raw bytes (e.g. to forge a compressed-format magic header).
   */
  private def writeRawFile(filename: String, bytes: Array[Byte]): String = {
    val file = new File(tempDir, filename)
    val fos = new FileOutputStream(file)
    fos.write(bytes)
    fos.close()
    file.getAbsolutePath
  }

  /** Concatenates the messages of an exception and all of its causes for assertion. */
  private def messageChain(t: Throwable): String = {
    val sb = new StringBuilder
    var cur: Throwable = t
    while (cur != null) {
      if (cur.getMessage != null) sb.append(cur.getMessage).append(" | ")
      cur = cur.getCause
    }
    sb.toString
  }

  /**
   * Helper to write a gzip compressed file.
   */
  private def writeGzipFile(filename: String, content: String): String = {
    val file = new File(tempDir, filename)
    val gzos = new GZIPOutputStream(new FileOutputStream(file))
    gzos.write(content.getBytes("UTF-8"))
    gzos.close()
    file.getAbsolutePath
  }

  /**
   * Helper to write a gzip compressed file from raw byte array.
   */
  private def writeGzipBytes(filename: String, content: Array[Byte]): String = {
    val file = new File(tempDir, filename)
    val gzos = new GZIPOutputStream(new FileOutputStream(file))
    gzos.write(content)
    gzos.close()
    file.getAbsolutePath
  }

  /**
   * Helper to write a concatenated gzip compressed file (two distinct streams).
   */
  private def writeConcatenatedGzipFile(filename: String, part1: String, part2: String): String = {
    val file = new File(tempDir, filename)
    val fos = new FileOutputStream(file)
    
    // Stream 1
    val gzos1 = new GZIPOutputStream(fos)
    gzos1.write(part1.getBytes("UTF-8"))
    gzos1.finish()
    
    // Stream 2
    val gzos2 = new GZIPOutputStream(fos)
    gzos2.write(part2.getBytes("UTF-8"))
    gzos2.finish()
    
    fos.close()
    file.getAbsolutePath
  }

  test("Zero-Copy Panama Layout Assertions: Struct Sizes") {
    // Off-heap struct layouts must match Odin struct sizes exactly.
    // FieldDefinition grew to 96 bytes with null_value_ptr/len + format_ptr/len
    // (per-column null sentinels + Date/Timestamp format); Odin asserts size_of == 96.
    Layouts.FieldDefinitionLayout.byteSize() shouldBe 96
    Layouts.EngineConfigLayout.byteSize() shouldBe 64
    Layouts.OutputRowSlotLayout.byteSize() shouldBe 16
    Layouts.RingBuffer1HeaderLayout.byteSize() shouldBe 152
    Layouts.RingBuffer2HeaderLayout.byteSize() shouldBe 64
  }

  test("Delimiter-less Parsing with recordLength option") {
    // 3 fields: Name (5 chars), Age (3 chars), ID (2 chars). Total = 10 chars
    val content = "Alice03001Bob  02502Chas 04003"
    val path = writeGzipFile("delimiter_less.gz", content)

    val schema = new StructType()
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())
      .add("age", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("id", LongType, false, new MetadataBuilder().putLong("length", 2).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("recordLength", "10")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3
    
    rows(0).getString(0) shouldBe "Alice"
    rows(0).getInt(1) shouldBe 30
    rows(0).getLong(2) shouldBe 1L

    rows(1).getString(0) shouldBe "Bob"
    rows(1).getInt(1) shouldBe 25
    rows(1).getLong(2) shouldBe 2L

    rows(2).getString(0) shouldBe "Chas"
    rows(2).getInt(1) shouldBe 40
    rows(2).getLong(2) shouldBe 3L
  }

  test("Delimited Parsing with default/custom delimiters") {
    // Fields: ID (3 chars), Score (4 chars). Delimited by newline
    val content = "0019500\n002 985\n0038200\n"
    val path = writeGzipFile("delimited.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("score", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("lineDelimiter", "\n")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3

    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 9500

    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 985

    rows(2).getInt(0) shouldBe 3
    rows(2).getInt(1) shouldBe 8200
  }

  test("Plaintext (uncompressed) input parses by default") {
    // No compression option -> default is plaintext; the file is NOT gzipped.
    val content = "0019500\n002 985\n0038200\n"
    val path = writeTextFile("plaintext_default.txt", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("score", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .schema(schema)
      .option("lineDelimiter", "\n")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3
    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 9500
    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 985
    rows(2).getInt(0) shouldBe 3
    rows(2).getInt(1) shouldBe 8200
  }

  test("Plaintext input parses with explicit compression=none") {
    val content = "100200300\n400500600\n"
    val path = writeTextFile("plaintext_none.txt", content)

    val schema = new StructType()
      .add("f1", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("f2", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("f3", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "none")
      .schema(schema)
      .load(path)

    val rows = df.select("f1", "f3").collect()
    rows.length shouldBe 2
    rows(0).getInt(0) shouldBe 100
    rows(0).getInt(1) shouldBe 300
    rows(1).getInt(0) shouldBe 400
    rows(1).getInt(1) shouldBe 600
  }

  test("Unsupported compression value is rejected") {
    val path = writeTextFile("bad_compression.txt", "0019500\n")
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("score", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val ex = intercept[Exception] {
      spark.read
        .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
        .option("compression", "snappy")
        .schema(schema)
        .load(path)
        .collect()
    }
    // The IllegalArgumentException may be wrapped by Spark; assert the message surfaces.
    ex.getMessage should include("compression")
  }

  test("Compression mismatch: gzip file read as plaintext fails fast") {
    val path = writeGzipFile("mismatch_gzip_as_plain.gz", "0019500\n")
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("score", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val ex = intercept[Exception] {
      spark.read
        .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
        // No compression option -> default 'none', but the file is gzip.
        .schema(schema)
        .load(path)
        .collect()
    }
    messageChain(ex).toLowerCase should include("gzip")
  }

  test("Compression mismatch: plaintext file read as gzip fails fast") {
    val path = writeTextFile("mismatch_plain_as_gzip.txt", "0019500\n")
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("score", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val ex = intercept[Exception] {
      spark.read
        .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
        .option("compression", "gzip")
        .schema(schema)
        .load(path)
        .collect()
    }
    messageChain(ex).toLowerCase should include("does not look compressed")
  }

  test("Compression mismatch: unsupported format (zstd) is reported by name") {
    // Forge a zstd magic header (0x28 0xb5 0x2f 0xfd) followed by arbitrary bytes.
    val zstdBytes = Array(0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x01, 0x02, 0x03).map(_.toByte)
    val path = writeRawFile("fake.zst", zstdBytes)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("score", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val ex = intercept[Exception] {
      spark.read
        .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
        .schema(schema)
        .load(path)
        .collect()
    }
    messageChain(ex).toLowerCase should include("zstd")
  }

  test("Column Pruning: only parse requested fields") {
    val content = "100200300\n400500600\n"
    val path = writeGzipFile("pruning.gz", content)

    val schema = new StructType()
      .add("f1", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("f2", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("f3", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    // Select only f1 and f3
    val prunedDf = df.select("f1", "f3")
    val rows = prunedDf.collect()
    
    rows.length shouldBe 2
    rows(0).getInt(0) shouldBe 100
    rows(0).getInt(1) shouldBe 300
    
    rows(1).getInt(0) shouldBe 400
    rows(1).getInt(1) shouldBe 600
  }

  test("Parse Mode: FAILFAST throws exception on malformed fields") {
    // Second row has "XYZ" instead of integer
    val content = "001  50\n002 XYZ\n"
    val path = writeGzipFile("failfast.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "FAILFAST")
      .load(path)

    assertThrows[SparkException] {
      df.collect()
    }
  }

  test("Parse Mode: DROPMALFORMED skips malformed fields") {
    // Second row is malformed, third is good
    val content = "001  50\n002 XYZ\n003  75\n"
    val path = writeGzipFile("dropmalformed.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "DROPMALFORMED")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2
    
    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 50

    rows(1).getInt(0) shouldBe 3
    rows(1).getInt(1) shouldBe 75
  }

  test("Parse Mode: PERMISSIVE places malformed records into corrupt column") {
    val content = "001  50\n002 XYZ\n003  75\n"
    val path = writeGzipFile("permissive.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, true, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, true, new MetadataBuilder().putLong("length", 4).build())
      .add("_corrupt_record", StringType, true)

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "PERMISSIVE")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3

    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 50
    rows(0).isNullAt(2) shouldBe true

    // Malformed row has null for the bad int column, and raw string in _corrupt_record
    rows(1).isNullAt(0) shouldBe false // ID is still parsed successfully
    rows(1).isNullAt(1) shouldBe true  // val failed parsing
    rows(1).getString(2) shouldBe "002 XYZ"

    rows(2).getInt(0) shouldBe 3
    rows(2).getInt(1) shouldBe 75
    rows(2).isNullAt(2) shouldBe true
  }

  test("Null Guards and Custom Blank Configuration") {
    // Blank as null: true, and nullGuard "NULL"
    val content = "Alice     \nBob  NULL \n"
    val path = writeGzipFile("null_guards.gz", content)

    val schema = new StructType()
      .add("name", StringType, true, new MetadataBuilder().putLong("length", 5).build())
      .add("value", StringType, true, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("blankAsNull", "true")
      .option("nullGuard", "NULL")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2

    rows(0).getString(0) shouldBe "Alice"
    rows(0).isNullAt(1) shouldBe true // space only is parsed as null

    rows(1).getString(0) shouldBe "Bob"
    rows(1).isNullAt(1) shouldBe true // NULL sentinel parsed as null
  }

  test("Concatenated GZIP Streams decompression support") {
    val part1 = "001  50\n"
    val part2 = "002  75\n"
    val path = writeConcatenatedGzipFile("concatenated.gz", part1, part2)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2

    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 50

    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 75
  }

  test("Backpressure and Queue blocking under stress (Small Capacities)") {
    // Use very small ring buffer queues (rb1_size = 512 bytes, rb2_slots = 4)
    // with a large dataset (1000 lines) to force blocking and backpressure.
    val numLines = 1000
    val sb = new StringBuilder()
    for (i <- 1 to numLines) {
      sb.append(f"${i % 1000}%03d  10\n")
    }
    val path = writeGzipFile("stress.gz", sb.toString)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("rb1_size", "512")
      .option("rb2_slots", "4")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe numLines
    rows.last.getInt(0) shouldBe 0
  }

  test("Skip Header and Trailer Lines in Delimited Mode") {
    // Header (1 line), Data (3 lines), Trailer (2 lines). Total = 6 lines.
    val content = "HEADER|INFO\n001  50\n002  75\n003 100\nTRAILER 1\nTRAILER 2\n"
    val path = writeGzipFile("header_trailer_delimited.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("skipHeaderLines", "1")
      .option("skipTrailerLines", "2")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3
    
    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 50

    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 75

    rows(2).getInt(0) shouldBe 3
    rows(2).getInt(1) shouldBe 100
  }

  test("Skip Header and Trailer Lines in Delimiter-less Mode") {
    // Each record is 10 chars.
    // Header (1 record): "HEADERINFO"
    // Data (3 records): "0010000050", "0020000075", "0030000100"
    // Trailer (1 record): "TRAILEREND"
    // Total = 5 records * 10 = 50 chars.
    val content = "HEADERINFO001000005000200000750030000100TRAILEREND"
    val path = writeGzipFile("header_trailer_delimiterless.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 7).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("recordLength", "10")
      .option("skipHeaderLines", "1")
      .option("skipTrailerLines", "1")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3
    
    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 50

    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 75

    rows(2).getInt(0) shouldBe 3
    rows(2).getInt(1) shouldBe 100
  }

  test("Parsing Complex Types: Structs and Arrays") {
    // 001Alice030040050
    // 002Bob  025060070
    val content = "001Alice030040050\n002Bob  025060070\n"
    val path = writeGzipFile("complex_types.gz", content)

    val infoSchema = new StructType()
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())
      .add("age", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val scoresSchema = ArrayType(IntegerType, false)
    val scoresMetadata = new MetadataBuilder()
      .putLong("array_count", 2)
      .putLong("element_length", 3)
      .build()

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("info", infoSchema, false, new MetadataBuilder().putLong("offset", 3).putLong("length", 8).build())
      .add("scores", scoresSchema, false, scoresMetadata)

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2

    // Row 0
    rows(0).getInt(0) shouldBe 1
    val info0 = rows(0).getStruct(1)
    info0.getString(0) shouldBe "Alice"
    info0.getInt(1) shouldBe 30
    val scores0 = rows(0).getSeq[Int](2)
    scores0 shouldBe Seq(40, 50)

    // Row 1
    rows(1).getInt(0) shouldBe 2
    val info1 = rows(1).getStruct(1)
    info1.getString(0) shouldBe "Bob"
    info1.getInt(1) shouldBe 25
    val scores1 = rows(1).getSeq[Int](2)
    scores1 shouldBe Seq(60, 70)
  }

  test("Dynamic Record Type Classification and Struct Redirection") {
    // Record type column is at index 0, length 1.
    // 'H' (Header): version "1.0", date "20260522" -> H1.020260522
    // 'D' (Data): id "001", value " 100" -> D001 100
    // 'D' (Data): id "002", value " 200" -> D002 200
    // 'T' (Trailer): count "00002", checksum "DEADBEEF" -> T00002DEADBEEF
    val content = "H1.020260522\nD001 100\nD002 200\nT00002DEADBEEF\n"
    val path = writeGzipFile("union_schema.gz", content)

    val headerSchema = new StructType()
      .add("version", StringType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("date", StringType, false, new MetadataBuilder().putLong("length", 8).build())

    val dataSchema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("value", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val trailerSchema = new StructType()
      .add("count", IntegerType, false, new MetadataBuilder().putLong("length", 5).build())
      .add("checksum", StringType, false, new MetadataBuilder().putLong("length", 8).build())

    val schema = new StructType()
      .add("record_type", StringType, false, new MetadataBuilder().putLong("length", 1).build())
      .add("header", headerSchema, true, new MetadataBuilder().putLong("offset", 1).putLong("length", 11).build())
      .add("data", dataSchema, true, new MetadataBuilder().putLong("offset", 1).putLong("length", 7).build())
      .add("trailer", trailerSchema, true, new MetadataBuilder().putLong("offset", 1).putLong("length", 13).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("recordTypeColumn", "record_type")
      .option("headerIndicator", "H")
      .option("trailerIndicator", "T")
      .option("dataIndicator", "D")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 4

    // Row 0: Header
    rows(0).getString(0) shouldBe "H"
    val h0 = rows(0).getStruct(1)
    h0.getString(0) shouldBe "1.0"
    h0.getString(1) shouldBe "20260522"
    rows(0).isNullAt(2) shouldBe true
    rows(0).isNullAt(3) shouldBe true

    // Row 1: Data 1
    rows(1).getString(0) shouldBe "D"
    rows(1).isNullAt(1) shouldBe true
    val d1 = rows(1).getStruct(2)
    d1.getInt(0) shouldBe 1
    d1.getInt(1) shouldBe 100
    rows(1).isNullAt(3) shouldBe true

    // Row 2: Data 2
    rows(2).getString(0) shouldBe "D"
    rows(2).isNullAt(1) shouldBe true
    val d2 = rows(2).getStruct(2)
    d2.getInt(0) shouldBe 2
    d2.getInt(1) shouldBe 200
    rows(2).isNullAt(3) shouldBe true

    // Row 3: Trailer
    rows(3).getString(0) shouldBe "T"
    rows(3).isNullAt(1) shouldBe true
    rows(3).isNullAt(2) shouldBe true
    val t3 = rows(3).getStruct(3)
    t3.getInt(0) shouldBe 2
    t3.getString(1) shouldBe "DEADBEEF"
  }

  test("Parsing with ISO-8859-1 (Latin-1) Encoding") {
    // "001" (3 chars) + "René " (5 chars in Latin-1, where 'é' is 0xE9)
    val rawBytes = Array[Byte](
      '0'.toByte, '0'.toByte, '1'.toByte,
      0x52.toByte, 0x65.toByte, 0x6E.toByte, 0xE9.toByte, 0x20.toByte,
      '\n'.toByte
    )
    val path = writeGzipBytes("latin1.gz", rawBytes)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("encoding", "ISO-8859-1")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getInt(0) shouldBe 1
    rows(0).getString(1) shouldBe "René"
  }

  test("Parsing with US-ASCII Encoding") {
    val content = "001Hello \n"
    val path = writeGzipFile("ascii.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("msg", StringType, false, new MetadataBuilder().putLong("length", 6).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("encoding", "US-ASCII")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getInt(0) shouldBe 1
    rows(0).getString(1) shouldBe "Hello"
  }

  test("Filter Pushdown: Int, Long, and String conditions") {
    // Schema: ID (3 chars), Name (5 chars), Score (4 chars). Delimited by newline.
    val content =
      "001Alice2000\n" +
      "002Bob  1500\n" +
      "003Chas 3000\n" +
      "004David1200\n"
    val path = writeGzipFile("pushdown_filters.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())
      .add("score", LongType, false, new MetadataBuilder().putLong("length", 4).build())

    // 1. EqualTo String filter
    val df1 = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter("name = 'Bob'")
    val rows1 = df1.collect()
    rows1.length shouldBe 1
    rows1(0).getInt(0) shouldBe 2
    rows1(0).getString(1) shouldBe "Bob"

    // 2. GreaterThan Int filter
    val df2 = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter("id > 2")
    val rows2 = df2.collect()
    rows2.length shouldBe 2
    rows2.map(_.getInt(0)).toSet shouldBe Set(3, 4)

    // 3. LessThan Long filter
    val df3 = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter("score < 2000")
    val rows3 = df3.collect()
    rows3.length shouldBe 2
    rows3.map(_.getString(1)).toSet shouldBe Set("Bob", "David")
  }

  test("Limit Pushdown: Early termination") {
    // Generate a file with 100 rows
    val sb = new StringBuilder()
    for (i <- 1 to 100) {
      sb.append(f"$i%03dName$i%04d\n")
    }
    val path = writeGzipFile("pushdown_limit.gz", sb.toString())

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("score", LongType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .limit(10)
    
    val rows = df.collect()
    rows.length shouldBe 10
    rows(0).getInt(0) shouldBe 1
    rows(9).getInt(0) shouldBe 10
  }

  test("Combined Filter and Limit Pushdown") {
    val content =
      "001Alice2000\n" +
      "002Bob  1500\n" +
      "003Chas 3000\n" +
      "004David1200\n" +
      "005Eve  2500\n"
    val path = writeGzipFile("pushdown_combined.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())
      .add("score", LongType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter("score >= 2000")
      .limit(2)

    val rows = df.collect()
    // It should match Alice and Chas (first two >= 2000)
    rows.length shouldBe 2
    rows.map(_.getString(1)).toSet shouldBe Set("Alice", "Chas")
  }

  test("Support input_file_name() built-in function") {
    import org.apache.spark.sql.functions.{col, input_file_name}

    val content = "001Alice\n002Bob  \n"
    val path = writeGzipFile("input_file_name_test.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .select(input_file_name(), col("name"))

    val rows = df.collect()
    rows.length shouldBe 2
    rows(0).getString(0) should include("input_file_name_test.gz")
    rows(0).getString(1) shouldBe "Alice"
    rows(1).getString(0) should include("input_file_name_test.gz")
    rows(1).getString(1) shouldBe "Bob"
  }

  test("Support DecimalType parsing (Compact and Large Decimals)") {
    val content =
      "001123.45-12345678901234.5678\n" +
      "002  0.05 12345678901234.5678\n"
    val path = writeGzipFile("decimal_test.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("compact_dec", DecimalType(10, 2), false, new MetadataBuilder().putLong("length", 6).build())
      .add("large_dec", DecimalType(25, 4), false, new MetadataBuilder().putLong("length", 20).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2

    // Check row 0
    rows(0).getInt(0) shouldBe 1
    rows(0).getDecimal(1) shouldBe new java.math.BigDecimal("123.45")
    rows(0).getDecimal(2) shouldBe new java.math.BigDecimal("-12345678901234.5678")

    // Check row 1
    rows(1).getInt(0) shouldBe 2
    rows(1).getDecimal(1) shouldBe new java.math.BigDecimal("0.05")
    rows(1).getDecimal(2) shouldBe new java.math.BigDecimal("12345678901234.5678")
  }

  test("Push down COUNT/SUM/MIN/MAX aggregates to the native engine") {
    import org.apache.spark.sql.functions.{count, sum, min, max, lit, col}
    // id(3) val(4) amt(8); spaces are trimmed by the parser.
    val content =
      "001  10  100.50\n" +
      "002  20  200.25\n" +
      "003  30   50.00\n"
    val path = writeGzipFile("agg_test.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("amt_val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("amt", DecimalType(10, 2), false, new MetadataBuilder().putLong("length", 8).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val r = df.agg(
      count(lit(1)),
      sum(col("amt_val")),
      sum(col("amt")),
      min(col("amt_val")),
      max(col("amt_val")),
      min(col("amt")),
      max(col("amt"))
    ).collect()(0)

    r.getLong(0) shouldBe 3L                                          // count(*)
    r.getLong(1) shouldBe 60L                                         // sum(int) -> long
    r.getDecimal(2) shouldBe new java.math.BigDecimal("350.75")       // sum(decimal)
    r.getInt(3) shouldBe 10                                           // min(int)
    r.getInt(4) shouldBe 30                                           // max(int)
    r.getDecimal(5) shouldBe new java.math.BigDecimal("50.00")        // min(decimal)
    r.getDecimal(6) shouldBe new java.math.BigDecimal("200.25")       // max(decimal)
  }

  test("Aggregate pushdown is reflected in the physical plan") {
    import org.apache.spark.sql.functions.{count, lit}
    val content = "001\n002\n003\n004\n"
    val path = writeGzipFile("agg_plan_test.gz", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val aggDf = df.agg(count(lit(1)))
    val plan = aggDf.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple"))
    // The v2 scan should advertise a pushed aggregation rather than scanning all rows.
    plan should include ("PushedAggregation")
    aggDf.collect()(0).getLong(0) shouldBe 4L
  }

  test("Filter on a column excluded from the projection still filters correctly") {
    import org.apache.spark.sql.functions.col
    // Layout: id(3) cat(4) amt(3). We project id+amt only, but filter on cat.
    val content =
      "001AAA  10\n" +
      "002BBB  20\n" +
      "003AAA  30\n"
    val path = writeGzipFile("filter_pruned.gz", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("cat", StringType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("amt", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .select("id", "amt")        // cat is NOT in the projection
      .filter(col("cat") === "AAA")

    // Show what Spark actually requested from the scan (does it prune `cat`?).
    info(df.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple")))

    val rows = df.collect().sortBy(_.getInt(0))
    rows.map(_.getInt(0)).toSeq shouldBe Seq(1, 3)   // only AAA rows
    rows.map(_.getInt(1)).toSeq shouldBe Seq(10, 30)
  }

  test("Filter and aggregate push down together and compose correctly (native)") {
    import org.apache.spark.sql.functions.{sum, col}
    // id(3) grp(3) v(3). grp=AAA -> rows 1,3 (v=10,30); grp=BBB -> row 2 (v=20).
    val content = "001AAA010\n002BBB020\n003AAA030\n"
    val path = writeGzipFile("filter_agg_pushdown.gz", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("grp", StringType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter(col("grp") === "AAA")
      .agg(sum(col("v")))

    val plan = df.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple"))
    info(plan)
    plan should include ("PushedAggregation")           // aggregate pushed
    plan should include ("EqualTo(grp")                  // filter pushed alongside it
    // Sum of v over only the AAA rows = 10 + 30 = 40 (NOT 60); proves the filter was
    // applied natively before aggregation.
    df.collect()(0).getLong(0) shouldBe 40L
  }

  test("Aggregate pushdown honors per-column null_value sentinel (parity with full parse)") {
    import org.apache.spark.sql.functions.{sum, count, col, lit}
    // id(3) amt(3). Row 2's amt is the sentinel "XX" -> null.
    val content = "001010\n002XX \n003030\n"
    val path = writeGzipFile("agg_null_sentinel.gz", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("amt", IntegerType, true,
        new MetadataBuilder().putLong("length", 3).putString("null_value", "XX").build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    // Full-parse path sees the sentinel row as null.
    val amts = df.select("amt").collect().map(r => if (r.isNullAt(0)) null else Int.box(r.getInt(0)))
    amts.toSeq shouldBe Seq(Int.box(10), null, Int.box(30))

    // Pushed aggregates must ignore exactly that null row, matching Spark over the parsed rows.
    val aggDf = df.agg(sum(col("amt")), count(col("amt")), count(lit(1)))
    val plan = aggDf.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple"))
    plan should include("PushedAggregation")
    val r = aggDf.collect()(0)
    r.getLong(0) shouldBe 40L   // SUM(amt) ignores the null
    r.getLong(1) shouldBe 2L    // COUNT(amt) excludes the null
    r.getLong(2) shouldBe 3L    // COUNT(*) counts every row
  }

  test("Aggregate pushdown honors zero_numerics_as_null (parity with full parse)") {
    import org.apache.spark.sql.functions.{sum, count, col, lit}
    // id(3) amt(3). Row 2's amt is 000 -> null under zero_numerics_as_null.
    val content = "001010\n002000\n003030\n"
    val path = writeGzipFile("agg_zero_null.gz", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("amt", IntegerType, true, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .option("zero_numerics_as_null", "true")
      .schema(schema)
      .load(path)

    val amts = df.select("amt").collect().map(r => if (r.isNullAt(0)) null else Int.box(r.getInt(0)))
    amts.toSeq shouldBe Seq(Int.box(10), null, Int.box(30))

    val aggDf = df.agg(sum(col("amt")), count(col("amt")), count(lit(1)))
    val plan = aggDf.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple"))
    plan should include("PushedAggregation")
    val r = aggDf.collect()(0)
    r.getLong(0) shouldBe 40L   // SUM ignores the zero-as-null row
    r.getLong(1) shouldBe 2L    // COUNT(amt) excludes it
    r.getLong(2) shouldBe 3L    // COUNT(*) counts every row
  }

  test("Filter pushdown: Byte, Short, Boolean (equality), and Date columns") {
    import org.apache.spark.sql.functions.{col, lit}
    // byt(2) sht(4) flag(5) dt(10)  -> 21-byte records
    val content =
      "01  10true 2024-01-01\n" +
      "02  20false2025-06-15\n" +
      "03  30true 2026-12-31\n"
    val path = writeGzipFile("pushdown_newtypes.gz", content)
    val schema = new StructType()
      .add("byt", ByteType, false, new MetadataBuilder().putLong("length", 2).build())
      .add("sht", ShortType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("flag", BooleanType, false, new MetadataBuilder().putLong("length", 5).build())
      .add("dt", DateType, false, new MetadataBuilder().putLong("length", 10).putString("format", "yyyy-MM-dd").build())

    def read() = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    // Byte equality
    val byteDf = read().filter(col("byt") === 2.toByte)
    byteDf.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple")) should include("PushedFilters")
    byteDf.collect().map(_.getByte(0)).toSeq shouldBe Seq(2.toByte)

    // Short ordering
    read().filter(col("sht") > 15.toShort).collect().map(_.getShort(1)).sorted.toSeq shouldBe Seq(20.toShort, 30.toShort)

    // Boolean equality
    read().filter(col("flag") === true).collect().map(_.getByte(0)).sorted.toSeq shouldBe Seq(1.toByte, 3.toByte)

    // Date ordering
    val dateDf = read().filter(col("dt") < lit(java.sql.Date.valueOf("2025-01-01")))
    dateDf.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple")) should include("PushedFilters")
    dateDf.collect().map(_.getByte(0)).toSeq shouldBe Seq(1.toByte)
  }

  test("MIN/MAX pushdown over Boolean, Date, and Timestamp columns") {
    import org.apache.spark.sql.functions.{min, max, col}
    // flag(5) dt(10) ts(23)  -> 38-byte records
    val content =
      "true 2024-01-012024-01-01 00:00:00.000\n" +
      "false2026-12-312026-12-31 23:59:59.999\n"
    val path = writeGzipFile("agg_minmax_newtypes.gz", content)
    val schema = new StructType()
      .add("flag", BooleanType, true, new MetadataBuilder().putLong("length", 5).build())
      .add("dt", DateType, true, new MetadataBuilder().putLong("length", 10).putString("format", "yyyy-MM-dd").build())
      .add("ts", TimestampType, true, new MetadataBuilder().putLong("length", 23).putString("format", "yyyy-MM-dd HH:mm:ss.SSS").build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    // Full-parse values for tz-robust parity assertions on the timestamp.
    val parsed = df.select("ts").collect().map(_.getTimestamp(0))
    val expMinTs = parsed.minBy(_.getTime)
    val expMaxTs = parsed.maxBy(_.getTime)

    val aggDf = df.agg(
      min(col("flag")), max(col("flag")),
      min(col("dt")), max(col("dt")),
      min(col("ts")), max(col("ts"))
    )
    aggDf.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple")) should include("PushedAggregation")
    val r = aggDf.collect()(0)
    r.getBoolean(0) shouldBe false                              // MIN(bool)
    r.getBoolean(1) shouldBe true                               // MAX(bool)
    r.getDate(2) shouldBe java.sql.Date.valueOf("2024-01-01")   // MIN(date)
    r.getDate(3) shouldBe java.sql.Date.valueOf("2026-12-31")   // MAX(date)
    r.getTimestamp(4) shouldBe expMinTs                          // MIN(ts) == full-parse min
    r.getTimestamp(5) shouldBe expMaxTs                          // MAX(ts) == full-parse max
  }

  test("Support FixateMemoryEstimator reporting and recommendations") {
    val schema = new StructType()
      .add("id", IntegerType)
      .add("name", StringType)
      .add("salary", DecimalType(10, 2))

    val rec = FixateMemoryEstimator.estimate(
      schema = schema,
      avgUncompressedRecordLength = 1024,
      avgCompressionRatio = 0.20,
      targetGcPauseMs = 50,
      throughputRowsPerSec = 150000
    )

    rec.rb1Size should be >= 1024 * 1024L
    rec.rb2Slots should be >= 1024
    rec.maxRowSize should be > 0L
    rec.totalOffHeapMemoryBytes should be > 0L

    // Print a report snippet to check formatting
    FixateMemoryEstimator.printReport(
      schema = schema,
      avgUncompressedRecordLength = 1024,
      avgCompressionRatio = 0.20,
      targetGcPauseMs = 50,
      throughputRowsPerSec = 150000
    )
  }

  test("Fail immediately when ring buffer configurations exceed executor memory limits") {
    val content = "001\n"
    val path = writeGzipFile("memory_limit_test.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    // Try to read with a massive rb1_size that exceeds executor memory size
    val dfHugeRb1 = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("rb1_size", "100000000000000") // 100 Terabytes!
      .load(path)

    val ex1 = intercept[SparkException] {
      dfHugeRb1.collect()
    }
    ex1.getCause shouldBe a[IllegalArgumentException]
    ex1.getCause.getMessage should include("exceeds the executor memory size")

    // Try to read with an invalid rb2_slots that overflows Int.MaxValue
    val dfHugeRb2 = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("rb2_slots", "3000000000") // 3 billion (exceeds Int.MaxValue)
      .load(path)

    val ex2 = intercept[SparkException] {
      dfHugeRb2.collect()
    }
    ex2.getCause shouldBe a[IllegalArgumentException]
    ex2.getCause.getMessage should include("Invalid 'rb2_slots' configuration")
  }

  test("Support BooleanType parsing (Default and Custom true_value)") {
    // Row 1: "T" (default true), "Y" (custom true for col2), "1" (custom true for col3)
    // Row 2: "F" (default false), "N" (custom false for col2), "0" (custom false for col3)
    // Row 3: " " (blank -> null), " " (blank -> null), " " (blank -> null)
    val content =
      "TY1\n" +
      "FN0\n" +
      "   \n"
    val path = writeGzipFile("boolean_test.gz", content)

    val schema = new StructType()
      .add("col1", BooleanType, true, new MetadataBuilder().putLong("length", 1).build())
      .add("col2", BooleanType, true, new MetadataBuilder().putLong("length", 1).putString("true_value", "Y").build())
      .add("col3", BooleanType, true, new MetadataBuilder().putLong("length", 1).putString("true_value", "1").build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3

    // Row 1
    rows(0).getBoolean(0) shouldBe true
    rows(0).getBoolean(1) shouldBe true
    rows(0).getBoolean(2) shouldBe true

    // Row 2
    rows(1).getBoolean(0) shouldBe false
    rows(1).getBoolean(1) shouldBe false
    rows(1).getBoolean(2) shouldBe false

    // Row 3
    rows(2).isNullAt(0) shouldBe true
    rows(2).isNullAt(1) shouldBe true
    rows(2).isNullAt(2) shouldBe true
  }

  test("Throw IllegalArgumentException on missing length metadata") {
    val schema = new StructType()
      .add("col1", IntegerType, false) // Missing length metadata

    val path = writeGzipFile("missing_metadata.gz", "123\n")
    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val ex = intercept[SparkException] {
      df.collect()
    }
    ex.getCause shouldBe a[IllegalArgumentException]
    ex.getCause.getMessage should include("missing required 'length' metadata")
  }

  test("Deprecated camelCase options fallback to snake_case option") {
    val content = "123\n456\n"
    val path = writeGzipFile("legacy_option.gz", content)

    val schema = new StructType()
      .add("col1", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      // use blankasnull (legacy) instead of blank_as_null (canonical)
      .option("blankasnull", "false")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2
  }

  // ---------------------------------------------------------------------------
  // Tier 1 — pushdown × schema divergence
  // ---------------------------------------------------------------------------

  test("T1-1: count(*) over a wide schema (30 columns incl. struct and array) returns correct row count") {
    import org.apache.spark.sql.functions.{count, lit}
    // 30 columns * 2 chars each = 60-char record + newline
    val sb = new StringBuilder()
    for (i <- 1 to 5) {
      sb.append(("12" * 30) + "\n")
    }
    val path = writeGzipFile("wide_schema_count.gz", sb.toString())

    val innerSchema = new StructType()
      .add("a", IntegerType, true, new MetadataBuilder().putLong("length", 2).build())
      .add("b", IntegerType, true, new MetadataBuilder().putLong("length", 2).build())
    val arrSchema = ArrayType(IntegerType, true)
    val arrMeta = new MetadataBuilder().putLong("array_count", 2).putLong("element_length", 2).build()

    // Build 28 plain integer columns + 1 struct column + 1 array column = 30 total
    var schema = new StructType()
    for (i <- 1 to 26) {
      schema = schema.add(s"c$i", IntegerType, true, new MetadataBuilder().putLong("length", 2).build())
    }
    schema = schema
      .add("s1", innerSchema, true, new MetadataBuilder().putLong("length", 4).build())
      .add("arr1", arrSchema, true, arrMeta)
      .add("c27", IntegerType, true, new MetadataBuilder().putLong("length", 2).build())
      .add("c28", IntegerType, true, new MetadataBuilder().putLong("length", 2).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val result = df.agg(count(lit(1))).collect()(0)
    result.getLong(0) shouldBe 5L
  }

  test("T1-2: SUM of the only referenced column (single-column effective schema)") {
    import org.apache.spark.sql.functions.{sum, col}
    // id(3) val(5). We only select val for the sum, so the pruned schema is 1 col.
    val content =
      "001  100\n" +
      "002  200\n" +
      "003  300\n"
    val path = writeGzipFile("single_col_sum.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", LongType, false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val result = df.select("val").agg(sum(col("val"))).collect()(0)
    result.getLong(0) shouldBe 600L
  }

  test("T1-3: Aggregate combined with a pushed filter returns the numerically correct result") {
    import org.apache.spark.sql.functions.{sum, col}
    // id(3) val(4). Filter id > 1, then sum val.
    // Because a filter is pushed, the aggregate is NOT pushed to native engine —
    // Spark itself computes the sum over the filtered result.
    val content =
      "001 010\n" +
      "002 020\n" +
      "003 030\n" +
      "004 040\n"
    val path = writeGzipFile("agg_with_filter.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter(col("id") > 1)

    val result = df.agg(sum(col("val"))).collect()(0)
    // Rows with id 2,3,4 => val 20+30+40 = 90
    result.getLong(0) shouldBe 90L
  }

  test("T1-4: Aggregate over struct or array column does not crash and returns correct count") {
    import org.apache.spark.sql.functions.{count, col}
    // Layout: id(3) info struct(5). count(*) is supported; count(struct) should be
    // declined by pushdown (struct not numeric) and computed by Spark instead.
    val content = "001Alice\n002Bob  \n003Chas \n"
    val path = writeGzipFile("agg_struct_col.gz", content)

    val innerSchema = new StructType()
      .add("name", StringType, true, new MetadataBuilder().putLong("length", 5).build())

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("info", innerSchema, true, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    // count(info) — aggregate over struct column; pushdown should be declined, Spark computes.
    val result = df.agg(count(col("info"))).collect()(0)
    result.getLong(0) shouldBe 3L
  }

  test("T1-5: GROUP BY aggregate, COUNT(DISTINCT col), and AVG(col) are computed correctly by Spark") {
    import org.apache.spark.sql.functions.{count, avg, countDistinct, col}
    // id(3) cat(3) val(4). Pushdown declines for GROUP BY / DISTINCT / AVG.
    val content =
      "001AAA 010\n" +
      "002AAA 020\n" +
      "003BBB 030\n" +
      "004BBB 040\n"
    val path = writeGzipFile("groupby_etc.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("cat", StringType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    // GROUP BY
    val grouped = df.groupBy("cat").count().orderBy("cat").collect()
    grouped.length shouldBe 2
    grouped(0).getString(0) shouldBe "AAA"
    grouped(0).getLong(1) shouldBe 2L
    grouped(1).getString(0) shouldBe "BBB"
    grouped(1).getLong(1) shouldBe 2L

    // COUNT(DISTINCT id)
    val distinctCount = df.agg(countDistinct(col("id"))).collect()(0)
    distinctCount.getLong(0) shouldBe 4L

    // AVG(val)
    val avgResult = df.agg(avg(col("val"))).collect()(0)
    avgResult.getDouble(0) shouldBe 25.0 +- 0.001
  }

  test("T1-6: Unsupported filter (StringContains) returns correctly filtered results via Spark") {
    // StringContains is not pushed to native engine; Spark evaluates it post-scan.
    val content =
      "001Alice     \n" +
      "002Bob       \n" +
      "003Alicia    \n" +
      "004Charlie   \n"
    val path = writeGzipFile("unsupported_filter.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 10).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter(org.apache.spark.sql.functions.col("name").contains("lic"))

    val rows = df.collect().sortBy(_.getInt(0))
    rows.length shouldBe 2
    rows(0).getInt(0) shouldBe 1
    rows(1).getInt(0) shouldBe 3
  }

  test("T1-6b: Unsupported filter on a Double column returns correctly filtered results via Spark") {
    import org.apache.spark.sql.functions.col
    // Filter on Double column is not pushed down; Spark evaluates it.
    val content =
      "0011.50\n" +
      "0023.75\n" +
      "0030.50\n"
    val path = writeGzipFile("double_col_filter.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("rate", DoubleType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter(col("rate") > 1.0)

    val rows = df.collect().sortBy(_.getInt(0))
    rows.length shouldBe 2
    rows(0).getInt(0) shouldBe 1
    rows(0).getDouble(1) shouldBe 1.5 +- 0.001
    rows(1).getInt(0) shouldBe 2
    rows(1).getDouble(1) shouldBe 3.75 +- 0.001
  }

  test("T1-7: Two ANDed filters (one on String, one on Int) return correct results") {
    import org.apache.spark.sql.functions.col
    val content =
      "001AAA 050\n" +
      "002AAA 150\n" +
      "003BBB 050\n" +
      "004BBB 150\n"
    val path = writeGzipFile("and_filters.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("cat", StringType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter(col("cat") === "AAA" && col("val") > 100)

    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getInt(0) shouldBe 2
    rows(0).getString(1) shouldBe "AAA"
    rows(0).getInt(2) shouldBe 150
  }

  test("T1-8a: limit + filter combined returns only the filtered rows up to the limit") {
    import org.apache.spark.sql.functions.col
    val sb = new StringBuilder()
    for (i <- 1 to 20) {
      val cat = if (i % 2 == 0) "EVN" else "ODD"
      sb.append(f"$i%03d${cat}%3s${i * 10}%04d\n")
    }
    val path = writeGzipFile("limit_filter.gz", sb.toString())

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("cat", StringType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val rows = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .filter(col("cat") === "EVN")
      .limit(3)
      .collect()

    rows.length shouldBe 3
    rows.foreach(r => r.getString(1) shouldBe "EVN")
  }

  test("T1-8b: limit + projection combined returns only projected columns up to the limit") {
    val sb = new StringBuilder()
    for (i <- 1 to 20) {
      sb.append(f"$i%03dName${i * 10}%04d\n")
    }
    val path = writeGzipFile("limit_proj.gz", sb.toString())

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val rows = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)
      .select("id", "val")
      .limit(5)
      .collect()

    rows.length shouldBe 5
    rows(0).schema.fieldNames shouldBe Array("id", "val")
    rows(0).getInt(0) shouldBe 1
  }

  // ---------------------------------------------------------------------------
  // Tier 2 — cross-partition aggregates (multiple files in a directory)
  // ---------------------------------------------------------------------------

  /**
   * Writes a gzip file into a named subdirectory of tempDir, creating the
   * subdirectory if needed.  Returns the subdirectory path (not the file).
   */
  private def writeGzipIntoDir(subDir: String, filename: String, content: String): String = {
    val dir = new File(tempDir, subDir)
    dir.mkdirs()
    val file = new File(dir, filename)
    val gzos = new GZIPOutputStream(new FileOutputStream(file))
    gzos.write(content.getBytes("UTF-8"))
    gzos.close()
    dir.getAbsolutePath
  }

  test("T2-9: count(*), SUM, MIN, MAX across multiple partitions equal global values") {
    import org.apache.spark.sql.functions.{count, sum, min, max, lit, col}
    // Three files, each with 2 rows.  Global: count=6, sum=210, min=10, max=60.
    writeGzipIntoDir("multi_part", "p1.gz",
      "001  10\n" +
      "002  20\n")
    writeGzipIntoDir("multi_part", "p2.gz",
      "003  30\n" +
      "004  40\n")
    val dirPath = writeGzipIntoDir("multi_part", "p3.gz",
      "005  50\n" +
      "006  60\n")

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(dirPath)

    val r = df.agg(count(lit(1)), sum(col("val")), min(col("val")), max(col("val"))).collect()(0)
    r.getLong(0) shouldBe 6L
    r.getLong(1) shouldBe 210L
    r.getInt(2) shouldBe 10
    r.getInt(3) shouldBe 60
  }

  test("T2-10: Aggregates with one empty file and populated files mixed") {
    import org.apache.spark.sql.functions.{count, sum, min, max, lit, col}
    // dir2: p1 has data, p2 is empty, p3 has data.
    writeGzipIntoDir("mixed_empty", "p1.gz",
      "001  10\n" +
      "002  20\n")
    writeGzipIntoDir("mixed_empty", "p2.gz", "")   // empty
    val dirPath = writeGzipIntoDir("mixed_empty", "p3.gz",
      "003  30\n")

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(dirPath)

    val r = df.agg(count(lit(1)), sum(col("val")), min(col("val")), max(col("val"))).collect()(0)
    r.getLong(0) shouldBe 3L
    r.getLong(1) shouldBe 60L
    r.getInt(2) shouldBe 10
    r.getInt(3) shouldBe 30
  }

  test("T2-11: Empty input file yields count(*)=0 and SUM/MIN/MAX are null") {
    import org.apache.spark.sql.functions.{count, sum, min, max, lit, col}
    val path = writeGzipFile("empty_file.gz", "")

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val r = df.agg(count(lit(1)), sum(col("val")), min(col("val")), max(col("val"))).collect()(0)
    r.getLong(0) shouldBe 0L
    r.isNullAt(1) shouldBe true   // SUM over empty set is null
    r.isNullAt(2) shouldBe true   // MIN over empty set is null
    r.isNullAt(3) shouldBe true   // MAX over empty set is null
  }

  // ---------------------------------------------------------------------------
  // Tier 3 — type & null boundaries
  // ---------------------------------------------------------------------------

  test("T3-12: Decimal precision 18 vs 19 parse correctly, including a negative large decimal") {
    // compact (precision=18): "123456789012345.67" (18 chars incl dot)
    // large  (precision=19): "-1234567890123456.78" (20 chars incl sign+dot)
    val content = "123456789012345.67-1234567890123456.78\n"
    val path = writeGzipFile("decimal_prec18_19.gz", content)

    val schema = new StructType()
      .add("compact", DecimalType(18, 2), false, new MetadataBuilder().putLong("length", 18).build())
      .add("large",   DecimalType(19, 2), false, new MetadataBuilder().putLong("length", 20).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getDecimal(0) shouldBe new java.math.BigDecimal("123456789012345.67")
    rows(0).getDecimal(1) shouldBe new java.math.BigDecimal("-1234567890123456.78")
  }

  test("T3-13a: Decimal rounding HALF_UP at .5 tie rounds up") {
    // Value "1.235" rounded to scale 2 under HALF_UP -> 1.24
    val content = "1.235\n"
    val path = writeGzipFile("round_halfup.gz", content)

    val schema = new StructType()
      .add("val", DecimalType(10, 2), false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("decimal_rounding_mode", "HALF_UP")
      .load(path)

    val rows = df.collect()
    rows(0).getDecimal(0) shouldBe new java.math.BigDecimal("1.24")
  }

  test("T3-13b: Decimal rounding HALF_EVEN at .5 tie rounds to even") {
    // "1.235" rounded to scale 2 under HALF_EVEN: last kept digit is 3 (odd) -> round up to 1.24
    // "1.225" rounded to scale 2 under HALF_EVEN: last kept digit is 2 (even) -> keep 1.22
    val content1 = "1.235\n"
    val path1 = writeGzipFile("round_halfeven_a.gz", content1)
    val content2 = "1.225\n"
    val path2 = writeGzipFile("round_halfeven_b.gz", content2)

    val schema = new StructType()
      .add("val", DecimalType(10, 2), false, new MetadataBuilder().putLong("length", 5).build())

    def readVal(p: String): java.math.BigDecimal = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("decimal_rounding_mode", "HALF_EVEN")
      .load(p)
      .collect()(0)
      .getDecimal(0)

    readVal(path1) shouldBe new java.math.BigDecimal("1.24")  // 3 is odd, round up
    readVal(path2) shouldBe new java.math.BigDecimal("1.22")  // 2 is even, keep
  }

  test("T3-13c: Decimal rounding DOWN (TRUNCATE) at .5 tie truncates") {
    // "1.235" truncated to scale 2 under DOWN -> 1.23
    val content = "1.235\n"
    val path = writeGzipFile("round_down.gz", content)

    val schema = new StructType()
      .add("val", DecimalType(10, 2), false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("decimal_rounding_mode", "DOWN")
      .load(path)

    val rows = df.collect()
    rows(0).getDecimal(0) shouldBe new java.math.BigDecimal("1.23")
  }

  test("T3-14a: Integer value exceeding Int32 range fails under FAILFAST") {
    // 2^31 = 2147483648 — one more than Int.MaxValue
    val content = "2147483648\n"
    val path = writeGzipFile("int_overflow.gz", content)

    val schema = new StructType()
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 10).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "FAILFAST")
      .load(path)

    assertThrows[SparkException] {
      df.collect()
    }
  }

  test("T3-14b: ShortType and ByteType in-range values parse correctly") {
    // short(6): values in -32768..32767. byte(4): values in -128..127.
    val content = "32767  127\n"
    val path = writeGzipFile("short_byte.gz", content)

    val schema = new StructType()
      .add("s", ShortType, false, new MetadataBuilder().putLong("length", 6).build())
      .add("b", ByteType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getShort(0) shouldBe 32767.toShort
    rows(0).getByte(1) shouldBe 127.toByte
  }

  test("T3-14c: ShortType out-of-range value fails under FAILFAST") {
    // 32768 is one more than Short.MaxValue
    val content = "032768\n"
    val path = writeGzipFile("short_overflow.gz", content)

    val schema = new StructType()
      .add("s", ShortType, false, new MetadataBuilder().putLong("length", 6).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "FAILFAST")
      .load(path)

    assertThrows[SparkException] {
      df.collect()
    }
  }

  test("T3-15: Double/Float parse correctly including scientific notation") {
    // double(12): "1.23456789e2" = 123.456789, float(8): "3.14e0" = 3.14
    val content = "1.23456789e23.14e0 \n"
    val path = writeGzipFile("float_sci.gz", content)

    val schema = new StructType()
      .add("dbl", DoubleType, false, new MetadataBuilder().putLong("length", 12).build())
      .add("flt", FloatType, false, new MetadataBuilder().putLong("length", 7).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getDouble(0) shouldBe 1.23456789e2 +- 0.0001
    rows(0).getFloat(1).toDouble shouldBe 3.14 +- 0.001
  }

  test("T3-16: null_guard global sentinel yields null for matching fields") {
    // null_guard = "NULLA". Fields that trim to "NULLA" should become null.
    val content = "001NULLA\n002 9999\n"
    val path = writeGzipFile("null_guard_sentinel.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, true, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("null_guard", "NULLA")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2
    rows(0).getInt(0) shouldBe 1
    rows(0).isNullAt(1) shouldBe true   // "NULLA" => null
    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 9999
  }

  test("T3-17a: blank_as_null=true converts an all-space field to null") {
    val content = "001     \n002  100\n"
    val path = writeGzipFile("blank_as_null_true.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, true, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("blank_as_null", "true")
      .load(path)

    val rows = df.collect()
    rows(0).isNullAt(1) shouldBe true
    rows(1).getInt(1) shouldBe 100
  }

  test("T3-17b: blank_as_null=false treats an all-space string field as empty string (not null)") {
    val content = "001     \n"
    val path = writeGzipFile("blank_as_null_false.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, true, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("blank_as_null", "false")
      .load(path)

    val rows = df.collect()
    // With blank_as_null=false the trimmed empty string is still written (not null).
    rows(0).isNullAt(1) shouldBe false
    rows(0).getString(1) shouldBe ""
  }

  test("T3-18: zero_numerics_as_null converts literal 0 and 0.00 to null") {
    // id(3) int_val(5) dec_val(6). Rows: 0 / 0.00 should be null.
    val content =
      "001    0  0.00\n" +
      "002   42  1.50\n"
    val path = writeGzipFile("zero_as_null.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("int_val", IntegerType, true, new MetadataBuilder().putLong("length", 5).build())
      .add("dec_val", DecimalType(6, 2), true, new MetadataBuilder().putLong("length", 6).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("zero_numerics_as_null", "true")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2

    rows(0).getInt(0) shouldBe 1
    rows(0).isNullAt(1) shouldBe true   // 0 => null
    rows(0).isNullAt(2) shouldBe true   // 0.00 => null

    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 42
    rows(1).getDecimal(2) shouldBe new java.math.BigDecimal("1.50")
  }

  test("T3-19: Null (blank_as_null) in a filter column is not matched; null in agg column skipped by SUM/MIN/MAX but counted by count(*)") {
    import org.apache.spark.sql.functions.{count, sum, min, max, lit, col}
    // id(3) cat(5) val(5).
    // Row 1: cat="AAA  " => trimmed "AAA", val=10
    // Row 2: cat="     " => null (blank_as_null), val=20 => val=20
    // Row 3: cat="BBB  " => trimmed "BBB", val="     " => null
    // Each record is exactly 13 bytes: id(3) cat(8) val(2).
    val content =
      "001AAA     10\n" +   // cat="AAA", val=10
      "002        20\n" +   // cat=blank -> null, val=20
      "003BBB       \n"     // cat="BBB", val=blank -> null
    val path = writeGzipFile("null_in_filter_and_agg.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("cat", StringType, true, new MetadataBuilder().putLong("length", 8).build())
      .add("val", IntegerType, true, new MetadataBuilder().putLong("length", 2).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("blank_as_null", "true")
      .load(path)

    // Null in filter column: cat = "AAA" should return only row 1 (row 2 is null, not matched)
    val filtered = df.filter(col("cat") === "AAA").collect()
    filtered.length shouldBe 1
    filtered(0).getInt(0) shouldBe 1

    // count(*) counts all 3 rows regardless of nulls in val
    val cntResult = df.agg(count(lit(1))).collect()(0)
    cntResult.getLong(0) shouldBe 3L

    // SUM/MIN/MAX over val: row 3 val is null, so it is skipped — sum = 10+20 = 30
    val aggResult = df.agg(sum(col("val")), min(col("val")), max(col("val"))).collect()(0)
    aggResult.getLong(0) shouldBe 30L
    aggResult.getInt(1) shouldBe 10
    aggResult.getInt(2) shouldBe 20
  }

  // ---------------------------------------------------------------------------
  // Tier 4 — record structure & modes
  // ---------------------------------------------------------------------------

  test("T4-20: Fixed-length mode (record_length option) parses correctly with no newline delimiter") {
    // 5 records * 8 chars each, no newlines.
    val content = "00100010" + "00200020" + "00300030" + "00400040" + "00500050"
    val path = writeGzipFile("fixed_len_mode.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("record_length", "8")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 5
    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 10
    rows(4).getInt(0) shouldBe 5
    rows(4).getInt(1) shouldBe 50
  }

  test("T4-21: CRLF (\\r\\n) line endings parse correctly with trailing \\r trimmed") {
    val content = "001  50\r\n002  75\r\n003 100\r\n"
    val path = writeGzipFile("crlf.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("line_delimiter", "\n")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3
    rows(0).getInt(0) shouldBe 1
    rows(0).getInt(1) shouldBe 50
    rows(1).getInt(0) shouldBe 2
    rows(1).getInt(1) shouldBe 75
    rows(2).getInt(0) shouldBe 3
    rows(2).getInt(1) shouldBe 100
  }

  test("T4-22: Last record with NO trailing newline is still parsed") {
    // No trailing newline after the third record.
    val content = "001  50\n002  75\n003 100"
    val path = writeGzipFile("no_trailing_nl.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3
    rows(2).getInt(0) shouldBe 3
    rows(2).getInt(1) shouldBe 100
  }

  test("T4-23a: Short/malformed record under FAILFAST throws SparkException") {
    // Record "001" is only 3 chars; schema expects 3+4=7 chars => bounds fail.
    val content = "001  50\n002\n003 100\n"
    val path = writeGzipFile("malformed_failfast2.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "FAILFAST")
      .load(path)

    assertThrows[SparkException] {
      df.collect()
    }
  }

  test("T4-23b: Short/malformed record under PERMISSIVE places raw record into _corrupt_record column") {
    val content = "001  50\n002\n003 100\n"
    val path = writeGzipFile("malformed_permissive2.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, true, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, true, new MetadataBuilder().putLong("length", 4).build())
      .add("_corrupt_record", StringType, true)

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "PERMISSIVE")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 3

    rows(0).getInt(0) shouldBe 1
    rows(0).isNullAt(2) shouldBe true

    // Short record "002" should be in _corrupt_record
    rows(1).isNullAt(0) shouldBe true
    rows(1).isNullAt(1) shouldBe true
    rows(1).isNullAt(2) shouldBe false
    rows(1).getString(2) shouldBe "002"

    rows(2).getInt(0) shouldBe 3
    rows(2).isNullAt(2) shouldBe true
  }

  test("T4-23c: Short/malformed record under DROPMALFORMED drops the row") {
    val content = "001  50\n002\n003 100\n"
    val path = writeGzipFile("malformed_drop2.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("val", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("mode", "DROPMALFORMED")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2
    rows(0).getInt(0) shouldBe 1
    rows(1).getInt(0) shouldBe 3
  }

  test("T4-24: Latin-1 encoding: a high-byte value transcodes to correct UTF-8 string") {
    // Field layout: id(3) + name(6 Latin-1 bytes).
    // "caf\xE9  " in Latin-1 is "café" with trailing spaces -> trimmed "café"
    val rawBytes: Array[Byte] = Array(
      '0'.toByte, '0'.toByte, '1'.toByte,
      'c'.toByte, 'a'.toByte, 'f'.toByte, 0xE9.toByte, ' '.toByte, ' '.toByte,
      '\n'.toByte
    )
    val path = writeGzipBytes("latin1_cafe.gz", rawBytes)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 6).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("encoding", "ISO-8859-1")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 1
    rows(0).getInt(0) shouldBe 1
    rows(0).getString(1) shouldBe "café"
  }
}

