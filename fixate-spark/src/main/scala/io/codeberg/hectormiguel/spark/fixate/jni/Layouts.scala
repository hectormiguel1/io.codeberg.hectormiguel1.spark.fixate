package io.codeberg.hectormiguel.spark.fixate.jni

import java.lang.foreign.{MemoryLayout, StructLayout, ValueLayout}

/**
 * Panama memory layouts matching Odin native structures.
 */
object Layouts {
  /** FieldDefinition struct layout matching Odin (96 bytes).
   *
   * Byte map (offsets are from struct base):
   *   0   type_code (u8)
   *   1   precision (u8)
   *   2   scale (u8)
   *   3   _padding (u8)
   *   4   offset (u32)
   *   8   length (u32)
   *  12   [4-byte compiler padding]
   *  16   nested_fields (pointer/8)
   *  24   field_count (u32)
   *  28   [4-byte compiler padding]
   *  32   array_element (pointer/8)
   *  40   array_count (u32)
   *  44   [4-byte compiler padding]
   *  48   true_value_ptr (pointer/8)
   *  56   true_value_len (u32)
   *  60   [4-byte compiler padding]
   *  64   null_value_ptr (pointer/8)
   *  72   null_value_len (u32)
   *  76   [4-byte compiler padding]
   *  80   format_ptr (pointer/8)
   *  88   format_len (u32)
   *  92   [4-byte trailing padding]
   */
  val FieldDefinitionLayout: StructLayout = MemoryLayout.structLayout(
    ValueLayout.JAVA_BYTE.withName("type_code"),
    ValueLayout.JAVA_BYTE.withName("precision"),
    ValueLayout.JAVA_BYTE.withName("scale"),
    MemoryLayout.paddingLayout(1),
    ValueLayout.JAVA_INT.withName("offset"),
    ValueLayout.JAVA_INT.withName("length"),
    MemoryLayout.paddingLayout(4),
    ValueLayout.ADDRESS.withName("nested_fields"),
    ValueLayout.JAVA_INT.withName("field_count"),
    MemoryLayout.paddingLayout(4),
    ValueLayout.ADDRESS.withName("array_element"),
    ValueLayout.JAVA_INT.withName("array_count"),
    MemoryLayout.paddingLayout(4),
    ValueLayout.ADDRESS.withName("true_value_ptr"),
    ValueLayout.JAVA_INT.withName("true_value_len"),
    MemoryLayout.paddingLayout(4),
    ValueLayout.ADDRESS.withName("null_value_ptr"),
    ValueLayout.JAVA_INT.withName("null_value_len"),
    MemoryLayout.paddingLayout(4),
    ValueLayout.ADDRESS.withName("format_ptr"),
    ValueLayout.JAVA_INT.withName("format_len"),
    MemoryLayout.paddingLayout(4)
  )

  /** EngineConfig struct layout matching Odin (64 bytes). */
  val EngineConfigLayout: StructLayout = MemoryLayout.structLayout(
    ValueLayout.JAVA_BYTE.withName("mode"),
    ValueLayout.JAVA_BOOLEAN.withName("blank_as_null"),
    ValueLayout.JAVA_BOOLEAN.withName("zero_numerics_as_null"),
    ValueLayout.JAVA_BYTE.withName("encoding"),
    ValueLayout.JAVA_BYTE.withName("decimal_rounding_mode"),
    ValueLayout.JAVA_BOOLEAN.withName("pre_touch_arena"),
    ValueLayout.JAVA_BOOLEAN.withName("compressed"), // offset 6: false = plaintext (default), true = gzip
    MemoryLayout.paddingLayout(1), // Alignment padding for address (8-byte)
    ValueLayout.ADDRESS.withName("null_guard"),
    ValueLayout.JAVA_LONG.withName("null_guard_len"),
    ValueLayout.JAVA_INT.withName("corrupt_field_idx"),
    MemoryLayout.paddingLayout(4), // Alignment padding for record_length (8-byte)
    ValueLayout.JAVA_LONG.withName("record_length"),
    ValueLayout.JAVA_INT.withName("skip_header_lines"),
    ValueLayout.JAVA_INT.withName("skip_trailer_lines"),
    ValueLayout.JAVA_INT.withName("header_field_idx"),
    ValueLayout.JAVA_INT.withName("trailer_field_idx"),
    ValueLayout.JAVA_INT.withName("record_type_col_idx"),
    ValueLayout.JAVA_BYTE.withName("header_indicator"),
    ValueLayout.JAVA_BYTE.withName("trailer_indicator"),
    ValueLayout.JAVA_BYTE.withName("data_indicator"),
    MemoryLayout.paddingLayout(1)  // 8-byte structure alignment padding
  )

  /** OutputRowSlot layout (16 bytes). */
  val OutputRowSlotLayout: StructLayout = MemoryLayout.structLayout(
    ValueLayout.JAVA_LONG.withName("address"),
    ValueLayout.JAVA_INT.withName("size"),
    MemoryLayout.paddingLayout(4) // 8-byte alignment padding
  )

  /** RingBuffer1Header layout (152 bytes). FIX-007: mirrors the Odin RingBuffer1Header
   * struct in fixate-core/src/ring_buffer/ring_buffer.odin exactly. Field offsets:
   *   0   capacity (i64)
   *   8   write_ptr (i64)        — producer cursor, advanced atomically by the Scala reader
   *  16   _pad1 (48 bytes)       — cache-line isolation between write_ptr and read_ptr
   *  64   read_ptr (i64)         — consumer cursor, advanced atomically by the native parser
   *  72   _pad2 (56 bytes)       — cache-line isolation
   * 128   eof (i32)
   * 132   _padding (i32)
   * 136   full_stalls_count (i64)   — producer buffer-full stall count (RB1 full waits)
   * 144   full_stalls_time_ns (i64) — accumulated producer stall time in ns
   * Total size = 152 bytes (the doc previously said "48 bytes", which was wrong).
   *
   * Only write_ptr/read_ptr are read by name (via VarHandle) in the hot path; the stall
   * counters are written by raw offset in FixateBackgroundReader.handleRb1Full and read
   * by the native fixate_get_metrics from full_stalls_count/full_stalls_time_ns, so the
   * raw offsets there MUST be 136/144 to match this layout and the Odin struct. */
  val RingBuffer1HeaderLayout: StructLayout = MemoryLayout.structLayout(
    ValueLayout.JAVA_LONG.withName("capacity"),
    ValueLayout.JAVA_LONG.withName("write_ptr"),
    MemoryLayout.paddingLayout(48), // _pad1
    ValueLayout.JAVA_LONG.withName("read_ptr"),
    MemoryLayout.paddingLayout(56), // _pad2
    ValueLayout.JAVA_INT.withName("eof"),
    MemoryLayout.paddingLayout(4), // _padding
    ValueLayout.JAVA_LONG.withName("full_stalls_count"),    // offset 136
    ValueLayout.JAVA_LONG.withName("full_stalls_time_ns")   // offset 144
  )

  /** FilterDefinition struct layout matching Odin (48 bytes). */
  val FilterDefinitionLayout: StructLayout = MemoryLayout.structLayout(
    ValueLayout.JAVA_INT.withName("field_idx"),
    ValueLayout.JAVA_BYTE.withName("type_code"),
    ValueLayout.JAVA_BYTE.withName("op"),
    ValueLayout.JAVA_BYTE.withName("precision"), // Decimal filters only
    ValueLayout.JAVA_BYTE.withName("scale"),     // Decimal filters only
    ValueLayout.JAVA_INT.withName("val_int"),
    MemoryLayout.paddingLayout(4),
    ValueLayout.JAVA_LONG.withName("val_long"),
    ValueLayout.ADDRESS.withName("val_str_ptr"),
    ValueLayout.JAVA_INT.withName("val_str_len"),
    ValueLayout.JAVA_INT.withName("src_offset"),
    ValueLayout.JAVA_INT.withName("src_length"),
    MemoryLayout.paddingLayout(4)
  )

  /** FilterNode struct layout matching Odin (12 bytes): one node of the V2 predicate tree.
   *  kind: 0=Leaf,1=And,2=Or,3=Not. For Leaf, child_a indexes the FilterDefinition[] array;
   *  for And/Or, child_a/child_b index the node array; for Not, child_a is the only child.
   *  Root = the last node. */
  val FilterNodeLayout: StructLayout = MemoryLayout.structLayout(
    ValueLayout.JAVA_BYTE.withName("kind"),
    MemoryLayout.paddingLayout(3),
    ValueLayout.JAVA_INT.withName("child_a"),
    ValueLayout.JAVA_INT.withName("child_b")
  )

  /** EngineCapabilities struct layout matching Odin (48 bytes). Populated at engine start and
   *  read once via fixate_get_capabilities to log the runtime optimization tier. */
  val EngineCapabilitiesLayout: StructLayout = MemoryLayout.structLayout(
    ValueLayout.JAVA_INT.withName("abi_version"),     // 0
    ValueLayout.JAVA_BYTE.withName("arch"),           // 4  (0 amd64, 1 arm64, 2 other)
    ValueLayout.JAVA_BYTE.withName("simd_tier"),      // 5  (0 scalar,1 simd128,2 avx2,3 avx512)
    ValueLayout.JAVA_BYTE.withName("compressed"),     // 6
    ValueLayout.JAVA_BYTE.withName("optimized_build"),// 7
    ValueLayout.JAVA_LONG.withName("cpu_features"),   // 8
    MemoryLayout.sequenceLayout(16, ValueLayout.JAVA_BYTE).withName("simd_name"),  // 16
    MemoryLayout.sequenceLayout(16, ValueLayout.JAVA_BYTE).withName("arch_name")   // 32
  )
}
