package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.types._

/**
 * TEST-005: ring-buffer (RB1) wrap-around. With a tiny rb1_size and a small io_buffer_size,
 * the producer's write pointer wraps the capacity boundary mid-record, so a record straddles
 * the end/start of the buffer. All rows must still parse correctly.
 */
class RingBufferWrapSpec extends FixateTestBase {

  test("TEST-005: records straddling the RB1 capacity boundary all parse correctly") {
    // 10-byte records: id(3) name(5) nl is implicit via lineDelimiter? Use recordLength to
    // make every record exactly 10 bytes with no delimiter, so record boundaries are
    // independent of where the ring buffer wraps.
    // id(3) + val(7) = 10 bytes per record.
    val n = 50
    val sb = new StringBuilder
    for (i <- 1 to n) {
      sb.append(f"$i%03d").append(f"${i * 2}%07d")
    }
    val content = sb.toString
    val path = writeGzipFile("rb_wrap.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 7).build())

    val df = spark.read
      .format(FORMAT)
      .option("compression", "gzip")
      .schema(schema)
      .option("recordLength", "10")
      // Tiny ring buffer + tiny IO buffer force many wrap-arounds across the capacity boundary.
      .option("rb1_size", "64")
      .option("io_buffer_size", "7")
      .load(path)

    val rows = df.collect().sortBy(_.getInt(0))
    rows.length shouldBe n
    rows.zipWithIndex.foreach { case (row, idx) =>
      val i = idx + 1
      row.getInt(0) shouldBe i
      row.getInt(1) shouldBe i * 2
    }
  }

  test("TEST-005: delimited records also survive RB1 wrap with a tiny buffer") {
    val n = 40
    val sb = new StringBuilder
    for (i <- 1 to n) sb.append(f"$i%03d").append(f"${i + 1000}%05d").append("\n")
    val path = writeGzipFile("rb_wrap_delim.gz", sb.toString)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read
      .format(FORMAT)
      .option("compression", "gzip")
      .schema(schema)
      .option("rb1_size", "48")
      .option("io_buffer_size", "5")
      .load(path)

    val rows = df.collect().sortBy(_.getInt(0))
    rows.length shouldBe n
    rows.foreach(r => r.getInt(1) shouldBe (r.getInt(0) + 1000))
  }
}
