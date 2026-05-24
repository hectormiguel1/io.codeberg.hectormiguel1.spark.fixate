package io.codeberg.hectormiguel.spark.fixate.compiler

import java.lang.foreign.{Arena, MemorySegment, ValueLayout}
import java.util.HashMap
import org.apache.spark.sql.types._
import io.codeberg.hectormiguel.spark.fixate.config.FixateOptionHelper
import io.codeberg.hectormiguel.spark.fixate.jni.{FixateFieldType, Layouts}

/**
 * Compiler to build off-heap Native Blueprint FieldDefinition trees from Spark schemas.
 */
object FixateSchemaCompiler {

  /**
   * Computes the "effective" timestamp format bytes handed to the native parser, applying
   * the per-column timezone resolution order:
   *
   *   1. If `format` contains an in-pattern OFFSET TOKEN (an `X`/`x` run, or a bare `Z`
   *      used as an offset literal, detected outside quoted `'...'` sections), the raw
   *      value carries the offset per row → return `format` UNCHANGED.
   *   2. Else if `timezone` metadata is present → resolve via `java.time.ZoneId.of`. A
   *      FIXED-offset zone yields a constant offset appended as a `" TZ<seconds>"` suffix
   *      (the native side splits on the leading NUL we prepend below). A zone WITH DST
   *      transitions is rejected with a clear `IllegalArgumentException`.
   *   3. Else → return `format` unchanged (the native parser defaults to UTC).
   *
   * When `format` is empty/absent the integer-epoch fallback applies and tz is N/A, so the
   * format is returned as-is.
   *
   * The constant-offset suffix uses the contract `format + "\u0000TZ" + offsetSeconds`,
   * matching the native `split_tz_suffix` marker (`\x00TZ<signed-decimal-seconds>`).
   */
  def effectiveTimestampFormat(format: String, timezone: Option[String]): String = {
    if (format == null || format.isEmpty) return format
    if (hasOffsetToken(format)) return format
    timezone.filter(_.nonEmpty) match {
      case None => format
      case Some(tz) =>
        val zoneId =
          try java.time.ZoneId.of(tz)
          catch {
            case e: Exception =>
              throw new IllegalArgumentException(
                s"Invalid 'timezone' metadata '$tz': not a recognized zone or fixed offset. " +
                s"Use a fixed offset like '+05:30', '-06:00', 'UTC', or an offset token in 'format' (e.g. 'XXX').", e)
          }
        val rules = zoneId.getRules
        if (!rules.isFixedOffset) {
          throw new IllegalArgumentException(
            s"The column's timezone '$tz' has daylight-saving transitions, which are not supported " +
            s"for a fixed column offset. Use an offset token in the 'format' (e.g. 'XXX') so the per-row " +
            s"offset comes from the data, or specify a fixed offset like '+05:30' or 'UTC'.")
        }
        val offsetSeconds = rules.getOffset(java.time.Instant.EPOCH).getTotalSeconds
        format + "\u0000TZ" + offsetSeconds
    }
  }

  /**
   * Detects an in-pattern zone-offset token in a Java-style datetime pattern: an `X`/`x`
   * run, or a bare `Z` used as an offset literal. Bytes inside single-quoted `'...'`
   * sections (e.g. the `'T'` separator, or a literal `'Z'`) are skipped.
   */
  private def hasOffsetToken(format: String): Boolean = {
    var i = 0
    val n = format.length
    while (i < n) {
      val c = format.charAt(i)
      if (c == '\'') {
        // Skip a quoted section (or an escaped '' apostrophe).
        i += 1
        if (i < n && format.charAt(i) == '\'') {
          i += 1 // escaped apostrophe
        } else {
          while (i < n && format.charAt(i) != '\'') i += 1
          if (i < n) i += 1 // closing quote
        }
      } else if (c == 'X' || c == 'x' || c == 'Z') {
        return true
      } else {
        i += 1
      }
    }
    false
  }

  /**
   * Compiles the main, header, and trailer schemas.
   *
   * @param schema The pruned schema.
   * @param originalSchema The original table schema.
   * @param options Configuration options.
   * @param arena The Panama Arena.
   * @return A tuple of blueprint, header, and trailer MemorySegments.
   */
  def compileSchema(
      schema: StructType,
      originalSchema: StructType,
      options: java.util.Map[String, String],
      arena: Arena
  ): (MemorySegment, MemorySegment, MemorySegment) = {
    val blueprintSegment = compileDataType(schema, 0, 0, Some(originalSchema), Metadata.empty, options, arena)

    val headerFieldIdx = schema.fieldNames.indexOf("header")
    val headerBlueprintSegment = if (headerFieldIdx >= 0 && schema.fields(headerFieldIdx).dataType.isInstanceOf[StructType]) {
      val headerField = schema.fields(headerFieldIdx)
      val headerSchema = headerField.dataType.asInstanceOf[StructType]
      val offset = if (headerField.metadata.contains("offset")) headerField.metadata.getLong("offset").toInt else 0
      val length = if (headerField.metadata.contains("length")) headerField.metadata.getLong("length").toInt else 0
      compileDataType(headerSchema, offset, length, None, Metadata.empty, options, arena)
    } else {
      MemorySegment.NULL
    }

    val trailerFieldIdx = schema.fieldNames.indexOf("trailer")
    val trailerBlueprintSegment = if (trailerFieldIdx >= 0 && schema.fields(trailerFieldIdx).dataType.isInstanceOf[StructType]) {
      val trailerField = schema.fields(trailerFieldIdx)
      val trailerSchema = trailerField.dataType.asInstanceOf[StructType]
      val offset = if (trailerField.metadata.contains("offset")) trailerField.metadata.getLong("offset").toInt else 0
      val length = if (trailerField.metadata.contains("length")) trailerField.metadata.getLong("length").toInt else 0
      compileDataType(trailerSchema, offset, length, None, Metadata.empty, options, arena)
    } else {
      MemorySegment.NULL
    }

    (blueprintSegment, headerBlueprintSegment, trailerBlueprintSegment)
  }

  /**
   * Recursively compiles a Spark DataType into an off-heap FieldDefinition tree structure.
   */
  def compileDataType(
      dataType: DataType,
      offset: Int,
      length: Int,
      parentSchema: Option[StructType],
      metadata: Metadata,
      options: java.util.Map[String, String],
      arena: Arena
  ): MemorySegment = {
    val fieldSeg = arena.allocate(Layouts.FieldDefinitionLayout)
    dataType match {
      case BooleanType     => compileBoolean(fieldSeg, offset, length, metadata, arena)
      case StringType      => compileString(fieldSeg, offset, length, metadata, arena)
      case IntegerType     => compileInt(fieldSeg, offset, length, metadata, arena)
      case LongType        => compileLong(fieldSeg, offset, length, metadata, arena)
      case DateType        => compileDate(fieldSeg, offset, length, metadata, arena)
      case TimestampType   => compileTimestamp(fieldSeg, offset, length, metadata, arena)
      case ShortType       => compileScalar(fieldSeg, offset, length, metadata, arena, FixateFieldType.Short)
      case ByteType        => compileScalar(fieldSeg, offset, length, metadata, arena, FixateFieldType.ByteType)
      case DoubleType      => compileScalar(fieldSeg, offset, length, metadata, arena, FixateFieldType.Double)
      case FloatType       => compileScalar(fieldSeg, offset, length, metadata, arena, FixateFieldType.Float)
      case dt: DecimalType => compileDecimal(fieldSeg, offset, length, dt, metadata, arena)
      case st: StructType  => compileStruct(fieldSeg, offset, length, st, parentSchema, options, arena)
      case at: ArrayType   => compileArray(fieldSeg, offset, length, at, metadata, options, arena)
      case other => throw new UnsupportedOperationException(s"Unsupported type $other for fixed-width parsing")
    }
    fieldSeg
  }

  /**
   * Writes an optional off-heap string pointer+length pair into a FieldDefinition segment.
   * If str is non-empty, allocates bytes in the arena and writes the address+length.
   * If str is empty, writes NULL + 0.
   *
   * @param fieldSeg     The FieldDefinition memory segment.
   * @param ptrOffset    Byte offset of the ADDRESS field within the segment.
   * @param lenOffset    Byte offset of the INT length field within the segment.
   * @param str          The string to encode (empty = absent).
   * @param arena        Panama Arena for off-heap allocation.
   */
  private def writeOptionalString(
      fieldSeg: MemorySegment,
      ptrOffset: Long,
      lenOffset: Long,
      str: String,
      arena: Arena
  ): Unit = {
    if (str.nonEmpty) {
      val bytes = str.getBytes("UTF-8")
      val strSeg = arena.allocate(ValueLayout.JAVA_BYTE.byteSize() * bytes.length, 1)
      MemorySegment.copy(MemorySegment.ofArray(bytes), 0L, strSeg, 0L, bytes.length)
      fieldSeg.set(ValueLayout.ADDRESS, ptrOffset, strSeg)
      fieldSeg.set(ValueLayout.JAVA_INT, lenOffset, bytes.length)
    } else {
      fieldSeg.set(ValueLayout.ADDRESS, ptrOffset, MemorySegment.NULL)
      fieldSeg.set(ValueLayout.JAVA_INT, lenOffset, 0)
    }
  }

  /**
   * Writes the common null_value (offset 64/72) and format (offset 80/88) fields
   * from metadata keys "null_value" and "format".  Called by every scalar compiler.
   */
  private def writeNullValueAndFormat(fieldSeg: MemorySegment, metadata: Metadata, arena: Arena): Unit = {
    val nullValueStr = if (metadata != null && metadata.contains("null_value")) {
      metadata.getString("null_value")
    } else ""
    writeOptionalString(fieldSeg, 64L, 72L, nullValueStr, arena)

    val formatStr = if (metadata != null && metadata.contains("format")) {
      metadata.getString("format")
    } else ""
    writeOptionalString(fieldSeg, 80L, 88L, formatStr, arena)
  }

  private def compileBoolean(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Boolean)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)

    val trueValueStr = if (metadata != null && metadata.contains("true_value")) {
      metadata.getString("true_value")
    } else ""
    writeOptionalString(fieldSeg, 48L, 56L, trueValueStr, arena)
    writeNullValueAndFormat(fieldSeg, metadata, arena)
  }

  private def compileString(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.String)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    // true_value_ptr/len not applicable for String; zero them.
    fieldSeg.set(ValueLayout.ADDRESS, 48L, MemorySegment.NULL)
    fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
    writeNullValueAndFormat(fieldSeg, metadata, arena)
  }

  private def compileInt(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Int)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    fieldSeg.set(ValueLayout.ADDRESS, 48L, MemorySegment.NULL)
    fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
    writeNullValueAndFormat(fieldSeg, metadata, arena)
  }

  private def compileLong(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Long)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    fieldSeg.set(ValueLayout.ADDRESS, 48L, MemorySegment.NULL)
    fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
    writeNullValueAndFormat(fieldSeg, metadata, arena)
  }

  private def compileDate(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Date)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    fieldSeg.set(ValueLayout.ADDRESS, 48L, MemorySegment.NULL)
    fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
    writeNullValueAndFormat(fieldSeg, metadata, arena)
  }

  private def compileTimestamp(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Timestamp)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    fieldSeg.set(ValueLayout.ADDRESS, 48L, MemorySegment.NULL)
    fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)

    // null_value as usual.
    val nullValueStr = if (metadata != null && metadata.contains("null_value")) {
      metadata.getString("null_value")
    } else ""
    writeOptionalString(fieldSeg, 64L, 72L, nullValueStr, arena)

    // Apply the per-column timezone resolution to the timestamp format bytes.
    val rawFormat = if (metadata != null && metadata.contains("format")) metadata.getString("format") else ""
    val timezone =
      if (metadata != null && metadata.contains("timezone")) Some(metadata.getString("timezone")) else None
    val effFormat = effectiveTimestampFormat(rawFormat, timezone)
    writeOptionalString(fieldSeg, 80L, 88L, effFormat, arena)
  }

  /**
   * Compiles a fixed-type scalar column (Short/Byte/Double/Float) — same off-heap
   * layout as Int/Long (type code + offset + length, no boolean true_value), plus the
   * per-column null_value/format metadata. The native engine already parses these types.
   */
  private def compileScalar(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena, typeCode: Byte): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, typeCode)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    fieldSeg.set(ValueLayout.ADDRESS, 48L, MemorySegment.NULL)
    fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
    writeNullValueAndFormat(fieldSeg, metadata, arena)
  }

  private def compileDecimal(fieldSeg: MemorySegment, offset: Int, length: Int, dt: DecimalType, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Decimal)
    fieldSeg.set(ValueLayout.JAVA_BYTE, 1, dt.precision.toByte)
    fieldSeg.set(ValueLayout.JAVA_BYTE, 2, dt.scale.toByte)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    fieldSeg.set(ValueLayout.ADDRESS, 48L, MemorySegment.NULL)
    fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
    writeNullValueAndFormat(fieldSeg, metadata, arena)
  }

  private def buildOriginalFieldsMap(
      st: StructType,
      parentSchema: Option[StructType],
      options: java.util.Map[String, String]
  ): HashMap[String, (Int, Int)] = {
    val map = new HashMap[String, (Int, Int)]()
    val refSchema = parentSchema.getOrElse(st)
    var currentOffset = 0
    for (i <- 0 until refSchema.fields.length) {
      val field = refSchema.fields(i)
      val metadata = field.metadata
      val len = if (metadata.contains("length")) {
        metadata.getLong("length").toInt
      } else {
        // FIX-008: a typo'd col.<name>.length must surface a clear error, not an opaque
        // NumberFormatException. (Non-positive lengths are then rejected by validateChildField
        // with an actionable message.)
        val key = s"col.${field.name}.length"
        val raw = options.getOrDefault(key, "0")
        try raw.trim.toInt catch {
          case e: NumberFormatException =>
            throw new IllegalArgumentException(
              s"Invalid '$key' configuration: '$raw' is not a valid integer", e)
        }
      }
      val off = if (metadata.contains("offset")) {
        metadata.getLong("offset").toInt
      } else {
        currentOffset
      }
      map.put(field.name, (off, len))
      currentOffset = off + len
    }
    map
  }

  private def validateChildField(child: StructField, childLength: Int, options: java.util.Map[String, String]): Unit = {
    val corruptColName = FixateOptionHelper.getOption(options, "column_name_of_corrupt_record", "columnnameofcorruptrecord", "_corrupt_record")
    if (child.name != corruptColName &&
        !child.dataType.isInstanceOf[StructType] &&
        !child.dataType.isInstanceOf[ArrayType] &&
        childLength <= 0) {
      throw new IllegalArgumentException(
        s"Field '${child.name}' of type ${child.dataType.catalogString} is missing required 'length' metadata " +
        s"or configuration option 'col.${child.name}.length'."
      )
    }
  }

  private def compileStruct(
      fieldSeg: MemorySegment,
      offset: Int,
      length: Int,
      st: StructType,
      parentSchema: Option[StructType],
      options: java.util.Map[String, String],
      arena: Arena
  ): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Struct)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    
    val nestedFieldsSeg = arena.allocate(Layouts.FieldDefinitionLayout.byteSize() * st.fields.length, 8)
    val originalFieldsMap = buildOriginalFieldsMap(st, parentSchema, options)
    
    for (i <- 0 until st.fields.length) {
      val child = st.fields(i)
      val (childOffset, childLength) = {
        val pair = originalFieldsMap.get(child.name)
        if (pair != null) pair else (0, 0)
      }
      validateChildField(child, childLength, options)
      
      val childParentSchema = child.dataType match {
        case childStruct: StructType if parentSchema.isDefined =>
          parentSchema.get.fields.find(_.name == child.name).map(_.dataType.asInstanceOf[StructType])
        case _ => None
      }
      
      val childSeg = compileDataType(child.dataType, childOffset, childLength, childParentSchema, child.metadata, options, arena)
      MemorySegment.copy(childSeg, 0L, nestedFieldsSeg, i * Layouts.FieldDefinitionLayout.byteSize(), Layouts.FieldDefinitionLayout.byteSize())
    }
    
    fieldSeg.set(ValueLayout.ADDRESS, 16, nestedFieldsSeg)
    fieldSeg.set(ValueLayout.JAVA_INT, 24, st.fields.length)
  }

  private def compileArray(
      fieldSeg: MemorySegment,
      offset: Int,
      length: Int,
      at: ArrayType,
      metadata: Metadata,
      options: java.util.Map[String, String],
      arena: Arena
  ): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Array)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    
    val elementCount = if (metadata.contains("array_count")) {
      metadata.getLong("array_count").toInt
    } else {
      options.getOrDefault("array_count", "0").toInt
    }
    val elementLength = if (metadata.contains("element_length")) {
      metadata.getLong("element_length").toInt
    } else {
      options.getOrDefault("element_length", "0").toInt
    }
    
    val elementSeg = compileDataType(at.elementType, 0, elementLength, None, Metadata.empty, options, arena)
    
    fieldSeg.set(ValueLayout.ADDRESS, 32, elementSeg)
    fieldSeg.set(ValueLayout.JAVA_INT, 40, elementCount)
  }
}
