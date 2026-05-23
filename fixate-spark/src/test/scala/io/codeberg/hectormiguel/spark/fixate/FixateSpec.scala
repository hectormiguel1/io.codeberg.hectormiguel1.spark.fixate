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
    // Off-heap struct layouts must match Odin struct sizes exactly
    Layouts.FieldDefinitionLayout.byteSize() shouldBe 64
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

  test("Column Pruning: only parse requested fields") {
    val content = "100200300\n400500600\n"
    val path = writeGzipFile("pruning.gz", content)

    val schema = new StructType()
      .add("f1", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("f2", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("f3", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

    val df = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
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
      .schema(schema)
      .load(path)
      .filter("id > 2")
    val rows2 = df2.collect()
    rows2.length shouldBe 2
    rows2.map(_.getInt(0)).toSet shouldBe Set(3, 4)

    // 3. LessThan Long filter
    val df3 = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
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
      .schema(schema)
      .load(path)

    val aggDf = df.agg(count(lit(1)))
    val plan = aggDf.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple"))
    // The v2 scan should advertise a pushed aggregation rather than scanning all rows.
    plan should include ("PushedAggregation")
    aggDf.collect()(0).getLong(0) shouldBe 4L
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
      .schema(schema)
      // use blankasnull (legacy) instead of blank_as_null (canonical)
      .option("blankasnull", "false")
      .load(path)

    val rows = df.collect()
    rows.length shouldBe 2
  }
}

