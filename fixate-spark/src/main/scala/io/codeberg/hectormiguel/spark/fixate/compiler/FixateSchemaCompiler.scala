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
      case BooleanType => compileBoolean(fieldSeg, offset, length, metadata, arena)
      case StringType  => compileString(fieldSeg, offset, length)
      case IntegerType => compileInt(fieldSeg, offset, length)
      case LongType    => compileLong(fieldSeg, offset, length)
      case dt: DecimalType => compileDecimal(fieldSeg, offset, length, dt)
      case st: StructType  => compileStruct(fieldSeg, offset, length, st, parentSchema, options, arena)
      case at: ArrayType   => compileArray(fieldSeg, offset, length, at, metadata, options, arena)
      case other => throw new UnsupportedOperationException(s"Unsupported type $other for fixed-width parsing")
    }
    fieldSeg
  }

  private def compileBoolean(fieldSeg: MemorySegment, offset: Int, length: Int, metadata: Metadata, arena: Arena): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Boolean)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
    
    val trueValueStr = if (metadata != null && metadata.contains("true_value")) {
      metadata.getString("true_value")
    } else {
      ""
    }
    
    if (trueValueStr.nonEmpty) {
      val bytes = trueValueStr.getBytes("UTF-8")
      val strSeg = arena.allocate(ValueLayout.JAVA_BYTE.byteSize() * bytes.length, 1)
      MemorySegment.copy(MemorySegment.ofArray(bytes), 0L, strSeg, 0L, bytes.length)
      fieldSeg.set(ValueLayout.ADDRESS, 48, strSeg)
      fieldSeg.set(ValueLayout.JAVA_INT, 56, bytes.length)
    } else {
      fieldSeg.set(ValueLayout.ADDRESS, 48, MemorySegment.NULL)
      fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
    }
  }

  private def compileString(fieldSeg: MemorySegment, offset: Int, length: Int): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.String)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
  }

  private def compileInt(fieldSeg: MemorySegment, offset: Int, length: Int): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Int)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
  }

  private def compileLong(fieldSeg: MemorySegment, offset: Int, length: Int): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Long)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
  }

  private def compileDecimal(fieldSeg: MemorySegment, offset: Int, length: Int, dt: DecimalType): Unit = {
    fieldSeg.set(ValueLayout.JAVA_BYTE, 0, FixateFieldType.Decimal)
    fieldSeg.set(ValueLayout.JAVA_BYTE, 1, dt.precision.toByte)
    fieldSeg.set(ValueLayout.JAVA_BYTE, 2, dt.scale.toByte)
    fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
    fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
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
        options.getOrDefault(s"col.${field.name}.length", "0").toInt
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
