package io.codeberg.hectormiguel.spark.fixate.jni

/**
 * Enumeration values matching Odin's FieldType mapping.
 */
object FixateFieldType {
  /** String field type. */
  val String: Byte = 0
  /** 32-bit integer field type. */
  val Int: Byte = 1
  /** 64-bit integer field type. */
  val Long: Byte = 2
  /** Nested structure field type. */
  val Struct: Byte = 3
  /** Nested array field type. */
  val Array: Byte = 4
  /** Decimal field type. */
  val Decimal: Byte = 5
  /** Boolean field type. */
  val Boolean: Byte = 6
  /** 64-bit floating point field type. */
  val Double: Byte = 7
  /** 32-bit floating point field type. */
  val Float: Byte = 8
  /** 16-bit integer field type. */
  val Short: Byte = 9
  /** 8-bit integer field type (named ByteType to avoid conflict with Scala's Byte keyword). */
  val ByteType: Byte = 10
  /** Date field type. */
  val Date: Byte = 11
  /** Timestamp field type. */
  val Timestamp: Byte = 12
}
