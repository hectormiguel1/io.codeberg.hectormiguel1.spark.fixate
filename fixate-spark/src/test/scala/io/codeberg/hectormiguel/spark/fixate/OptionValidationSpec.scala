package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.types._
import io.codeberg.hectormiguel.spark.fixate.config.FixateReaderConfig

/**
 * FIX-008: numeric option validation. Bad numeric option values must produce a clear
 * IllegalArgumentException (not an opaque NumberFormatException), and non-positive buffer
 * sizes (e.g. io_buffer_size=0) must be rejected outright.
 *
 * These exercise FixateReaderConfig.parse directly so they do not depend on the native
 * engine; the parse step runs before any native call in the partition reader.
 */
class OptionValidationSpec extends FixateTestBase {

  private val schema = new StructType()
    .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())

  private def opts(pairs: (String, String)*): java.util.Map[String, String] = {
    val m = new java.util.HashMap[String, String]()
    pairs.foreach { case (k, v) => m.put(k, v) }
    m
  }

  test("FIX-008: io_buffer_size=0 is rejected with a clear positivity error") {
    val ex = intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("io_buffer_size" -> "0"), schema)
    }
    ex.getMessage should include("io_buffer_size")
    ex.getMessage.toLowerCase should include("positive")
  }

  test("FIX-008: io_buffer_size with a typo gives a clear error, not NumberFormatException") {
    val ex = intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("io_buffer_size" -> "4MB"), schema)
    }
    ex.getMessage should include("io_buffer_size")
    ex.getMessage should include("4MB")
  }

  test("FIX-008: negative io_buffer_size is rejected") {
    val ex = intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("io_buffer_size" -> "-1"), schema)
    }
    ex.getMessage should include("io_buffer_size")
  }

  test("FIX-008: rb1_size=0 is rejected as non-positive") {
    val ex = intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("rb1_size" -> "0"), schema)
    }
    ex.getMessage should include("rb1_size")
    ex.getMessage.toLowerCase should include("positive")
  }

  test("FIX-008: rb1_size typo gives a clear error") {
    val ex = intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("rb1_size" -> "big"), schema)
    }
    ex.getMessage should include("rb1_size")
  }

  test("FIX-008: record_length with a typo gives a clear error (0 is allowed)") {
    // 0 is the default and means "use delimiters" -> must be accepted.
    noException should be thrownBy FixateReaderConfig.parse(opts("record_length" -> "0"), schema)
    val ex = intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("record_length" -> "ten"), schema)
    }
    ex.getMessage should include("record_length")
  }

  test("FIX-008: negative record_length is rejected") {
    val ex = intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("record_length" -> "-5"), schema)
    }
    ex.getMessage should include("record_length")
  }

  test("FIX-008: skip_header_lines / skip_trailer_lines reject negatives and typos but accept 0") {
    noException should be thrownBy FixateReaderConfig.parse(opts("skip_header_lines" -> "0"), schema)
    noException should be thrownBy FixateReaderConfig.parse(opts("skip_trailer_lines" -> "0"), schema)

    intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("skip_header_lines" -> "-1"), schema)
    }.getMessage should include("skip_header_lines")

    intercept[IllegalArgumentException] {
      FixateReaderConfig.parse(opts("skip_trailer_lines" -> "x"), schema)
    }.getMessage should include("skip_trailer_lines")
  }

  test("FIX-008: a valid set of numeric options parses successfully") {
    val cfg = FixateReaderConfig.parse(
      opts("io_buffer_size" -> "8192", "rb1_size" -> "65536",
        "record_length" -> "10", "skip_header_lines" -> "1", "skip_trailer_lines" -> "2"),
      schema)
    cfg.ioBufferSize shouldBe 8192
    cfg.rb1Size shouldBe 65536L
    cfg.recordLength shouldBe 10L
    cfg.skipHeaderLines shouldBe 1
    cfg.skipTrailerLines shouldBe 2
  }

  test("FIX-008: a bad col.<name>.length surfaces a clear schema-compile error") {
    // Exercised end-to-end via the schema compiler (col length parsed during read planning).
    val path = writeGzipFile("badcollen.gz", "001\n")
    val s = new StructType().add("id", IntegerType, false) // no length metadata -> use option
    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("col.id.length", "three")
      .schema(s).load(path)
    val ex = intercept[Exception] {
      df.collect()
    }
    messageChain(ex) should include("col.id.length")
  }
}
