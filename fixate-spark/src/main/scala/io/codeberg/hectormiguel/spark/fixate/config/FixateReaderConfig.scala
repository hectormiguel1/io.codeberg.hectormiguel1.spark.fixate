package io.codeberg.hectormiguel.spark.fixate.config

import java.util.Map
import org.apache.spark.sql.types.StructType

/**
 * Parsed configuration settings for the FixatePartitionReader.
 *
 * @param mode Target parse mode (FailFast, Permissive, DropMalformed).
 * @param blankAsNull If true, treats blank spaces as null values.
 * @param zeroNumericsAsNull If true, treats numeric values of 0 as null.
 * @param encoding The character encoding code.
 * @param decimalRoundingMode Banker's rounding or HalfUp rounding mode.
 * @param preTouchArena If true, touch the memory arena on startup.
 * @param nullGuardStr The string representing null sentinel values.
 * @param corruptFieldIdx Index of the corrupt record field if configured.
 * @param recordLength Record length for fixed-width records.
 * @param skipHeaderLines Number of header lines to skip.
 * @param skipTrailerLines Number of trailer lines to skip.
 * @param headerFieldIdx Struct field index for header records.
 * @param trailerFieldIdx Struct field index for trailer records.
 * @param recordTypeColIdx Column index for record type indicators.
 * @param headerIndicator Character indicator for header records.
 * @param trailerIndicator Character indicator for trailer records.
 * @param dataIndicator Character indicator for data records.
 * @param ioBufferSize Buffered I/O stream reader size.
 * @param rb1Size Decompression ring buffer size.
 * @param lineDelimiter Byte representation of the line delimiter.
 * @param compressed If true the input is gzip and is inflated natively; if false (default) it is read as plaintext.
 */
case class FixateReaderConfig(
    mode: Byte,
    blankAsNull: Boolean,
    zeroNumericsAsNull: Boolean,
    encoding: Byte,
    decimalRoundingMode: Byte,
    preTouchArena: Boolean,
    nullGuardStr: String,
    corruptFieldIdx: Int,
    recordLength: Long,
    skipHeaderLines: Int,
    skipTrailerLines: Int,
    headerFieldIdx: Int,
    trailerFieldIdx: Int,
    recordTypeColIdx: Int,
    headerIndicator: Byte,
    trailerIndicator: Byte,
    dataIndicator: Byte,
    ioBufferSize: Int,
    rb1Size: Long,
    lineDelimiter: Byte,
    compressed: Boolean
)

/**
 * Parser for the FixateReaderConfig.
 */
object FixateReaderConfig {

  /**
   * FIX-008: Parses a numeric option to Long, rethrowing a clear IllegalArgumentException
   * (instead of an opaque NumberFormatException) for typos, and enforcing a bound so that
   * `0`/negative values are rejected rather than silently accepted (e.g. io_buffer_size=0
   * would otherwise spin forever on a zero-length read buffer).
   *
   * @param name The option key (for the error message).
   * @param raw The raw string value to parse.
   * @param minInclusive Smallest accepted value (use 1 for "must be positive", 0 for "non-negative").
   * @return The parsed, validated Long value.
   */
  private def parseLongOption(name: String, raw: String, minInclusive: Long): Long = {
    val v = try {
      raw.trim.toLong
    } catch {
      case e: NumberFormatException =>
        throw new IllegalArgumentException(
          s"Invalid '$name' configuration: '$raw' is not a valid integer", e)
    }
    if (v < minInclusive) {
      val req = if (minInclusive >= 1) "must be positive" else s"must be >= $minInclusive"
      throw new IllegalArgumentException(s"Invalid '$name' configuration: $v $req")
    }
    v
  }

  /** FIX-008: Int-typed variant of [[parseLongOption]] with the same friendly error and
   * positivity/non-negativity checks; also guards against overflow of the Int range. */
  private def parseIntOption(name: String, raw: String, minInclusive: Int): Int = {
    val v = parseLongOption(name, raw, minInclusive.toLong)
    if (v > Int.MaxValue) {
      throw new IllegalArgumentException(
        s"Invalid '$name' configuration: $v exceeds the maximum supported value (${Int.MaxValue})")
    }
    v.toInt
  }

  /**
   * Parses configuration options for the reader.
   *
   * @param options The map of options.
   * @param schema The pruned schema.
   * @return A parsed FixateReaderConfig instance.
   */
  def parse(options: Map[String, String], schema: StructType): FixateReaderConfig = {
    val basic = parseBasicConfigs(options)
    val indicator = parseIndicatorConfigs(options)
    val layout = parseLayoutConfigs(options, schema)
    
    // FIX-008: routed through the shared validate-and-friendly-rethrow helper (positive).
    val rb1Size = parseLongOption("rb1_size", options.getOrDefault("rb1_size", "1048576"), 1L)

    val delimStr = FixateOptionHelper.getOption(options, "line_delimiter", "linedelimiter", "\n")
    val lineDelimiter = delimStr.getBytes("UTF-8").headOption.getOrElse('\n'.toByte)

    // Compression defaults to "none": the input is read as plaintext unless the caller
    // opts into gzip via .option("compression", "gzip").
    val compressed = FixateOptionHelper.getOption(options, "compression", "compression", "none").toLowerCase match {
      case "gzip" | "gz"                                          => true
      case "none" | "uncompressed" | "plain" | "plaintext" | "" => false
      case other =>
        throw new IllegalArgumentException(
          s"Unsupported 'compression' value: '$other' (supported: 'gzip', 'none')"
        )
    }

    FixateReaderConfig(
      mode = basic._1,
      blankAsNull = basic._2,
      zeroNumericsAsNull = basic._3,
      encoding = basic._4,
      decimalRoundingMode = basic._5,
      preTouchArena = basic._6,
      nullGuardStr = basic._7,
      corruptFieldIdx = layout._1,
      recordLength = layout._2,
      skipHeaderLines = layout._3,
      skipTrailerLines = layout._4,
      headerFieldIdx = layout._5,
      trailerFieldIdx = layout._6,
      recordTypeColIdx = layout._7,
      headerIndicator = indicator._1,
      trailerIndicator = indicator._2,
      dataIndicator = indicator._3,
      ioBufferSize = basic._8,
      rb1Size = rb1Size,
      lineDelimiter = lineDelimiter,
      compressed = compressed
    )
  }

  private def parseBasicConfigs(options: Map[String, String]): (Byte, Boolean, Boolean, Byte, Byte, Boolean, String, Int) = {
    val mode = FixateOptionHelper.getOption(options, "mode", "mode", "FAILFAST").toUpperCase match {
      case "FAILFAST"      => 0.toByte
      case "PERMISSIVE"    => 1.toByte
      case "DROPMALFORMED" => 2.toByte
      case _               => 0.toByte
    }
    val blankAsNull = FixateOptionHelper.getOption(options, "blank_as_null", "blankasnull", "true").toBoolean
    val zeroNumericsAsNull = FixateOptionHelper.getOption(options, "zero_numerics_as_null", "zeronumericsasnull", "false").toBoolean
    val encoding = FixateOptionHelper.getOption(options, "encoding", "encoding", "UTF-8").toUpperCase match {
      case "UTF-8" | "UTF8" => 0.toByte
      case "US-ASCII" | "ASCII" => 1.toByte
      case "ISO-8859-1" | "ISO-8859-15" | "ISO88591" | "LATIN1" => 2.toByte
      case _ => 0.toByte
    }
    val decimalRoundingMode = FixateOptionHelper.getOption(options, "decimal_rounding_mode", "decimalRoundingMode", "HALF_UP").toUpperCase match {
      case "HALF_UP"               => 0.toByte
      case "HALF_EVEN" | "BANKERS" => 1.toByte
      case "DOWN" | "TRUNCATE"     => 2.toByte
      case _                       => 0.toByte
    }
    val preTouchArena = FixateOptionHelper.getOption(options, "pre_touch_arena", "preTouchArena", "true").toBoolean
    val nullGuardStr = FixateOptionHelper.getOption(options, "null_guard", "nullguard", "")
    // FIX-008: buffer size must be > 0; a 0/negative value would make the reader spin
    // forever on a zero-length read. A typo now yields a clear error, not NumberFormatException.
    val ioBufferSize = parseIntOption(
      "io_buffer_size", FixateOptionHelper.getOption(options, "io_buffer_size", "ioBufferSize", "4194304"), 1)
    (mode, blankAsNull, zeroNumericsAsNull, encoding, decimalRoundingMode, preTouchArena, nullGuardStr, ioBufferSize)
  }

  private def parseIndicatorConfigs(options: Map[String, String]): (Byte, Byte, Byte) = {
    val headerIndicator = FixateOptionHelper.getOption(options, "header_indicator", "headerindicator", "H").getBytes("UTF-8").headOption.getOrElse('H'.toByte)
    val trailerIndicator = FixateOptionHelper.getOption(options, "trailer_indicator", "trailerindicator", "T").getBytes("UTF-8").headOption.getOrElse('T'.toByte)
    val dataIndicator = FixateOptionHelper.getOption(options, "data_indicator", "dataindicator", "D").getBytes("UTF-8").headOption.getOrElse('D'.toByte)
    (headerIndicator, trailerIndicator, dataIndicator)
  }

  private def parseLayoutConfigs(options: Map[String, String], schema: StructType): (Int, Long, Int, Int, Int, Int, Int) = {
    val corruptColName = FixateOptionHelper.getOption(options, "column_name_of_corrupt_record", "columnnameofcorruptrecord", "_corrupt_record")
    val corruptFieldIdx = schema.fieldNames.indexOf(corruptColName)
    // FIX-008: record_length >= 0 (0 means "use delimiters"); counts >= 0. All routed
    // through the friendly parse helper so typos report clearly instead of as raw NFE.
    val recordLength = parseLongOption(
      "record_length", FixateOptionHelper.getOption(options, "record_length", "recordlength", "0"), 0L)
    val skipHeaderLines = parseIntOption(
      "skip_header_lines", FixateOptionHelper.getOption(options, "skip_header_lines", "skipheaderlines", "0"), 0)
    val skipTrailerLines = parseIntOption(
      "skip_trailer_lines", FixateOptionHelper.getOption(options, "skip_trailer_lines", "skiptrailerlines", "0"), 0)
    val headerFieldIdx = schema.fieldNames.indexOf("header")
    val trailerFieldIdx = schema.fieldNames.indexOf("trailer")
    val recordTypeColName = FixateOptionHelper.getOption(options, "record_type_column", "recordtypecolumn", "record_type")
    val recordTypeColIdx = schema.fieldNames.indexOf(recordTypeColName)
    (corruptFieldIdx, recordLength, skipHeaderLines, skipTrailerLines, headerFieldIdx, trailerFieldIdx, recordTypeColIdx)
  }
}
