package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.types._

/**
 * TEST-011: UTF-8 multi-byte string round-trip with the default encoding.
 *
 * Fixed-width field lengths are measured in BYTES, so a multi-byte UTF-8 character occupies
 * more than one column position; the field lengths below are chosen to cover whole encoded
 * characters so the decoded string matches the Spark literal exactly.
 */
class EncodingSpec extends FixateTestBase {

  test("TEST-011: UTF-8 multi-byte strings round-trip under the default encoding") {
    // Byte widths the fixed-width layout relies on (length metadata is in BYTES):
    //   "café"     -> c,a,f (1 each) + é (2)               = 5 bytes
    //   "naïve"    -> n,a + ï (2) + v,e                    = 6 bytes
    //   "日本語"    -> 3 chars x 3 bytes                     = 9 bytes
    //   "français" -> f,r,a,n + ç (2) + a,i,s              = 9 bytes
    "café".getBytes("UTF-8").length shouldBe 5
    "naïve".getBytes("UTF-8").length shouldBe 6
    "日本語".getBytes("UTF-8").length shouldBe 9
    "français".getBytes("UTF-8").length shouldBe 9

    // name is a fixed 6-byte field, so "café" is right-padded with one space to 6 bytes;
    // "naïve" is already 6 bytes. label is a fixed 9-byte field.
    val content =
      "café" + " " + "日本語" + "\n" +   // 6 + 9 bytes
      "naïve" + "français" + "\n"        // 6 + 9 bytes
    val path = writeGzipFile("utf8_roundtrip.gz", content)

    val schema = new StructType()
      .add("name", StringType, false, new MetadataBuilder().putLong("length", 6).build())   // 6 bytes
      .add("label", StringType, false, new MetadataBuilder().putLong("length", 9).build())   // 9 bytes

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    val out = df.collect()
    out.length shouldBe 2

    // Default blankAsNull trims trailing spaces; the padded "café " decodes back to "café".
    out(0).getString(0).trim shouldBe "café"
    out(0).getString(1) shouldBe "日本語"
    out(1).getString(0) shouldBe "naïve"
    out(1).getString(1) shouldBe "français"
  }
}
