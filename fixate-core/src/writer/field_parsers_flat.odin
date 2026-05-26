package writer

import "core:mem"
import bp "../blueprint"
import "../engine"
import dt "../datetime"
import "../decimal"

// Shared child-parse loop for the nested writers. Both write_nested_struct_flat and
// write_array_struct_element_flat ran a byte-identical loop here, and because both writers were
// fully inlined into their callers the ~5.8KB scalar parse_field_flat switch was duplicated 3+
// times — a direct frontend-stall / I-cache driver. Out-of-lining the shared loop ONCE shrinks
// total .text (the opposite of cold-arm outlining, which moved HOT code out and regressed): the
// single remaining parse_field_flat inline now lives in exactly one place. Marked
// #force_no_inline so LLVM keeps it a real call rather than re-duplicating it back into both
// callers. Reads instructions via eng (no slice respill), matching the writers it replaced.
@(private)
parse_nested_fields_flat :: #force_no_inline proc(
    eng: ^engine.EngineInstance,
    inst: ^bp.ParseInstruction,
    nested_writer: ^UnsafeRowWriter,
) -> bool {
    instructions := eng.schedule.instructions
    for i in 0..<inst.nested_count {
        child_inst := &instructions[inst.nested_start + i]
        if !parse_field_flat(eng, child_inst, nested_writer) {
            return false
        }
    }
    return true
}

// Helper to write all nested fields within a structure using flat schedule.
write_nested_struct_flat :: proc(
    eng: ^engine.EngineInstance,
    inst: ^bp.ParseInstruction,
    parent_writer: ^UnsafeRowWriter,
) -> bool {
    // record / instructions are read via eng (eng.cur_record, set once per record in
    // parse_normal_fields, and eng.schedule.instructions) instead of being passed by value,
    // mirroring the scalar parse_field_flat path. This removes the per-call 16-byte slice
    // spill the nested profile charged ~75% of parse_normal_record's self-time to.
    offset := parent_writer.current_var_offset
    nested_buf := parent_writer.buffer[offset:]
    nested_writer: UnsafeRowWriter
    row_writer_init_precomputed(&nested_writer, nested_buf, inst.nested_count, int(inst.nested_null_bitset), int(inst.nested_var_offset), eng)

    if !parse_nested_fields_flat(eng, inst, &nested_writer) {
        return false
    }

    nested_size := row_writer_get_size(&nested_writer)
    slot_offset := parent_writer.null_bitset_size + int(inst.dst_field) * 8
    (transmute(^u64)&parent_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(nested_size))

    parent_writer.current_var_offset += (nested_size + 7) & ~int(7)
    return true
}

// Parses an array element slot from raw record bytes using flat schedule.
//
// #force_inline so the per-element switch arms (and the SWAR parse_long_fast core they reach
// through parse_long_inline) fold directly into write_nested_array_flat's element loop. The
// integer-family arms write the typed store inline per concrete type — collapsing the redundant
// second type_code switch that write_array_numeric_value performed — exactly mirroring the flat
// scalar collapse in parse_field_flat. The bounds the typed stores need are the same the old
// check_numeric_bounds enforced (Byte: -128..127, Short: -32768..32767, Int: i32 range; Long /
// Date / Timestamp are unbounded), inlined per case so output is byte-identical.
parse_array_element_flat :: #force_inline proc(
    eng: ^engine.EngineInstance,
    inst: ^bp.ParseInstruction,
    array_writer: ^UnsafeArrayWriter,
) -> bool {
    // record / instructions read via eng (same values as the by-value args they replace),
    // eliminating the per-element 16-byte slice respill (vmovups %xmm0,(%rsp)) the profile
    // charged >50% of write_nested_array_flat's self-time to. instructions is only needed on
    // the cold arms, where parse_array_element_flat_cold reads it from eng itself.
    record := eng.cur_record
    start := int(inst.src_offset)
    length := int(inst.src_length)
    if start + length > len(record) {
        array_writer_write_null(array_writer, inst.dst_field)
        return true
    }
    trimmed, is_null := trim_and_check_null(eng, record[start : start + length], inst)
    if is_null {
        array_writer_write_null(array_writer, inst.dst_field)
        return true
    }

    // Hot element arms (String/Boolean/integer-family + format-less Date/Timestamp, the
    // overwhelmingly common nested-array element types) are inlined into the per-element
    // loop of write_nested_array_flat. The cold arms — Date/Timestamp WITH a format program
    // (two copies of the Date/Timestamp civil-from-days math), Double/Float, Decimal (i128),
    // and nested Struct recursion — are out-of-line in parse_array_element_flat_cold so the
    // hot loop body stays small (the 8 KB / 58-spill body that drove the 11% frontend stall
    // came from inlining all those arms). Behavior is identical; only inlining attributes move.
    #partial switch inst.type_code {
    case .String:
        array_writer_write_string(array_writer, inst.dst_field, trimmed, u8(eng.config.encoding))
    case .Boolean:
        is_true := evaluate_boolean_flat(trimmed, inst)
        array_writer_write_boolean(array_writer, inst.dst_field, is_true)
    case .Byte:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok || val < -128 || val > 127 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_byte(array_writer, inst.dst_field, u8(val))
        }
    case .Short:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok || val < -32768 || val > 32767 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_short(array_writer, inst.dst_field, i16(val))
        }
    case .Int:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok || val < -2147483648 || val > 2147483647 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_int(array_writer, inst.dst_field, i32(val))
        }
    case .Long:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_long(array_writer, inst.dst_field, val)
        }
    case .Date:
        if .HasFormat in inst.flags {
            return parse_array_element_flat_cold(eng, inst, array_writer, trimmed)
        }
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok || val < -2147483648 || val > 2147483647 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_int(array_writer, inst.dst_field, i32(val))
        }
    case .Timestamp:
        if .HasFormat in inst.flags {
            return parse_array_element_flat_cold(eng, inst, array_writer, trimmed)
        }
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_long(array_writer, inst.dst_field, val)
        }
    case:
        // Double/Float, Decimal, Struct, Array — all out-of-line.
        return parse_array_element_flat_cold(eng, inst, array_writer, trimmed)
    }
    return true
}

// parse_array_element_flat_cold is the out-of-line tail of parse_array_element_flat: the
// rarely-hit element arms (Date/Timestamp with a format program and their civil-from-days
// math, Double/Float, Decimal i128, nested Struct recursion, and the invalid nested-Array
// case). Keeping it #force_no_inline shrinks the hot write_nested_array_flat element loop —
// these arms are not inlined into it. `trimmed` is passed in from the hot entry which already
// did the bounds + trim + null prologue, so this never re-derives it; behavior is identical.
@(private="file")
parse_array_element_flat_cold :: #force_no_inline proc(
    eng: ^engine.EngineInstance,
    inst: ^bp.ParseInstruction,
    array_writer: ^UnsafeArrayWriter,
    trimmed: []u8,
) -> bool {
    #partial switch inst.type_code {
    case .Date:
        days, parse_ok := parse_date_dispatch(inst, trimmed)
        if !parse_ok do return false
        if days == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_int(array_writer, inst.dst_field, days)
        }
    case .Timestamp:
        micros, parse_ok := parse_timestamp_dispatch(inst, trimmed)
        if !parse_ok do return false
        if micros == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_long(array_writer, inst.dst_field, micros)
        }
    case .Float:
        val, parse_ok := parse_f64_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0.0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_float(array_writer, inst.dst_field, f32(val))
        }
    case .Double:
        val, parse_ok := parse_f64_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0.0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            array_writer_write_double(array_writer, inst.dst_field, val)
        }
    case .Decimal:
        val, parse_ok := parse_decimal_inline(eng, trimmed, int(inst.precision), int(inst.scale), int(eng.config.decimal_rounding_mode))
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            if inst.precision <= 18 {
                array_writer_write_long(array_writer, inst.dst_field, i64(val))
            } else {
                array_writer_write_decimal_large(array_writer, inst.dst_field, val)
            }
        }
    case .Struct:
        if !write_array_struct_element_flat(eng, inst, array_writer) do return false
    case .Array:
        return false
    }
    return true
}

// Parses and writes structural elements inside arrays using flat schedule.
write_array_struct_element_flat :: proc(
    eng: ^engine.EngineInstance,
    inst: ^bp.ParseInstruction,
    array_writer: ^UnsafeArrayWriter,
) -> bool {
    // instructions read via eng (eng.schedule.instructions) instead of by value, matching the
    // other nested writers; eng.cur_record is the record the child parsers read.
    offset := array_writer.current_var_offset
    nested_buf := array_writer.buffer[offset:]
    nested_writer: UnsafeRowWriter
    row_writer_init_precomputed(&nested_writer, nested_buf, inst.nested_count, int(inst.nested_null_bitset), int(inst.nested_var_offset), eng)

    if !parse_nested_fields_flat(eng, inst, &nested_writer) {
        return false
    }

    nested_size := row_writer_get_size(&nested_writer)
    slot_offset := array_writer.fixed_section_offset + int(inst.dst_field) * 8
    (transmute(^u64)&array_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(nested_size))
    array_writer.current_var_offset += (nested_size + 7) & ~int(7)
    return true
}

// Helper to write all nested arrays using flat schedule.
write_nested_array_flat :: proc(
    eng: ^engine.EngineInstance,
    inst: ^bp.ParseInstruction,
    parent_writer: ^UnsafeRowWriter,
) -> bool {
    // instructions read via eng (eng.schedule.instructions) instead of by value; the element
    // parser reads eng.cur_record itself. Removing the loop-invariant 16-byte slice args kills
    // the per-element vmovups %xmm0,(%rsp) respill that dominated this function's self-time.
    instructions := eng.schedule.instructions
    offset := parent_writer.current_var_offset
    array_buf := parent_writer.buffer[offset:]
    num_elements := inst.array_count
    // null_bitset_size and elem_size are precomputed on the instruction at schedule-build
    // time (build_parse_schedule), so the per-call ((n+63)/64)*8 divide and the per-element
    // type→size switch that used to run here are gone. Values are byte-identical.
    null_bitset_size := int(inst.nested_null_bitset)
    elem_size := int(inst.elem_size)

    fixed_section_size := int(num_elements) * elem_size
    header_fixed_size := 8 + null_bitset_size + fixed_section_size
    if len(array_buf) < header_fixed_size do return false
    
    array_writer: UnsafeArrayWriter
    write_nested_array_init(array_buf, num_elements, null_bitset_size, fixed_section_size, header_fixed_size, &array_writer)

    // Homogeneous-array fast lane. build_parse_schedule (parse_schedule.odin
    // populate_field_instructions, Array case) expands every array element from the SAME
    // def.array_element template, so all element instructions are byte-identical except
    // src_offset (= base + i*array_element_len) and dst_field (= i): identical type_code,
    // flags, src_length, precision, scale. The generic loop below reloads that 88-byte
    // instruction and re-dispatches inst.type_code per element; the profile charged the
    // per-element type_code reload (`mov 0x8(%rdi,%rax,1),%eax`) ~3.9% of this symbol.
    //
    // For the hot homogeneous element types (String/Boolean/Byte/Short/Int/Long) we hoist
    // type_code/flags/src_length/the src_offset base/stride out of the loop ONCE (read from
    // the template instruction), branch on the type ONCE, and run a tight per-type loop that
    // only advances start (base + i*stride) and the element index per element. The template
    // instruction pointer (`tmpl`) is still passed to trim_and_check_null / evaluate_boolean_flat
    // / array_writer_write_string — those read only loop-invariant fields (flags,
    // null_value_ptr, true_value_ptr, encoding), which are identical across all elements — so
    // the output is byte-identical to the generic per-element path below.
    //
    // Homogeneity is guaranteed structurally (one template stamped for every index), but the
    // fast lane is still GUARDED: only the listed scalar type_codes take it, and within those
    // only when .HasFormat is absent (Date/Timestamp with a format, Double/Float, Decimal,
    // Struct, and any Array element still fall through to the generic loop which routes them to
    // parse_array_element_flat / parse_array_element_flat_cold). Anything else falls back. The
    // per-element bounds check, the mid-array null / short fallback, and zero_numerics_as_null
    // (which can write a null bitset bit mid-array) are all preserved exactly.
    if num_elements > 0 {
        tmpl := &instructions[inst.nested_start]
        tc := tmpl.type_code
        is_hot := tc == .String || tc == .Boolean || tc == .Byte ||
                  tc == .Short || tc == .Int || tc == .Long
        if is_hot {
            record := eng.cur_record
            rec_len := len(record)
            base := int(tmpl.src_offset)
            stride := int(inst.array_element_len)
            length := int(tmpl.src_length)
            zna := eng.config.zero_numerics_as_null
            #partial switch tc {
            case .String:
                enc := u8(eng.config.encoding)
                for i in 0..<num_elements {
                    start := base + int(i) * stride
                    if start + length > rec_len {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    trimmed, is_null := trim_and_check_null(eng, record[start : start + length], tmpl)
                    if is_null {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    array_writer_write_string(&array_writer, i, trimmed, enc)
                }
            case .Boolean:
                for i in 0..<num_elements {
                    start := base + int(i) * stride
                    if start + length > rec_len {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    trimmed, is_null := trim_and_check_null(eng, record[start : start + length], tmpl)
                    if is_null {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    is_true := evaluate_boolean_flat(trimmed, tmpl)
                    array_writer_write_boolean(&array_writer, i, is_true)
                }
            case .Byte:
                for i in 0..<num_elements {
                    start := base + int(i) * stride
                    if start + length > rec_len {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    trimmed, is_null := trim_and_check_null(eng, record[start : start + length], tmpl)
                    if is_null {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    val, parse_ok := parse_long_inline(eng, trimmed)
                    if !parse_ok || val < -128 || val > 127 do return false
                    if val == 0 && zna {
                        array_writer_write_null(&array_writer, i)
                    } else {
                        array_writer_write_byte(&array_writer, i, u8(val))
                    }
                }
            case .Short:
                for i in 0..<num_elements {
                    start := base + int(i) * stride
                    if start + length > rec_len {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    trimmed, is_null := trim_and_check_null(eng, record[start : start + length], tmpl)
                    if is_null {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    val, parse_ok := parse_long_inline(eng, trimmed)
                    if !parse_ok || val < -32768 || val > 32767 do return false
                    if val == 0 && zna {
                        array_writer_write_null(&array_writer, i)
                    } else {
                        array_writer_write_short(&array_writer, i, i16(val))
                    }
                }
            case .Int:
                for i in 0..<num_elements {
                    start := base + int(i) * stride
                    if start + length > rec_len {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    trimmed, is_null := trim_and_check_null(eng, record[start : start + length], tmpl)
                    if is_null {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    val, parse_ok := parse_long_inline(eng, trimmed)
                    if !parse_ok || val < -2147483648 || val > 2147483647 do return false
                    if val == 0 && zna {
                        array_writer_write_null(&array_writer, i)
                    } else {
                        array_writer_write_int(&array_writer, i, i32(val))
                    }
                }
            case .Long:
                for i in 0..<num_elements {
                    start := base + int(i) * stride
                    if start + length > rec_len {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    trimmed, is_null := trim_and_check_null(eng, record[start : start + length], tmpl)
                    if is_null {
                        array_writer_write_null(&array_writer, i)
                        continue
                    }
                    val, parse_ok := parse_long_inline(eng, trimmed)
                    if !parse_ok do return false
                    if val == 0 && zna {
                        array_writer_write_null(&array_writer, i)
                    } else {
                        array_writer_write_long(&array_writer, i, val)
                    }
                }
            }
            array_size_hot := array_writer.current_var_offset
            slot_offset_hot := parent_writer.null_bitset_size + int(inst.dst_field) * 8
            (transmute(^u64)&parent_writer.buffer[slot_offset_hot])^ = (u64(offset) << 32) | u64(u32(array_size_hot))
            parent_writer.current_var_offset += (array_size_hot + 7) & ~int(7)
            return true
        }
    }

    for i in 0..<num_elements {
        child_inst := &instructions[inst.nested_start + i]
        if !parse_array_element_flat(eng, child_inst, &array_writer) {
            return false
        }
    }

    array_size := array_writer.current_var_offset
    slot_offset := parent_writer.null_bitset_size + int(inst.dst_field) * 8
    (transmute(^u64)&parent_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(array_size))
    
    parent_writer.current_var_offset += (array_size + 7) & ~int(7)
    return true
}

// Parses a single flat-scheduled field. The scalar core (every type except Struct/Array,
// which is the overwhelmingly common hot path) takes neither the record slice nor the
// schedule slice as by-value arguments — both are read via eng (eng.cur_record, set once
// per record in parse_normal_fields, and eng.schedule.instructions for the rare nested
// arms). This keeps the per-field call frame tiny and lets it #force_inline into the
// per-field loop, eliminating the per-call 16-byte slice spill the profile charged ~74-87%
// of parse_normal_record's L1 misses to.
parse_field_flat :: #force_inline proc(
    eng: ^engine.EngineInstance,
    inst: ^bp.ParseInstruction,
    writer: ^UnsafeRowWriter,
) -> bool {
    record := eng.cur_record
    trimmed: []u8
    is_null := false

    start := int(inst.src_offset)
    length := int(inst.src_length)
    if inst.type_code != .Struct && inst.type_code != .Array {
        // fixed_bounds_safe guarantees start+length <= record_length == len(record).
        if !eng.fixed_bounds_safe && start + length > len(record) {
            row_writer_write_null(writer, inst.dst_field)
            is_null = true
        } else {
            // Shared trim + global-null + per-column-sentinel prologue (also used by the
            // array element path). The global null rules are skipped via has_null_rules.
            trimmed, is_null = trim_and_check_null(eng, record[start : start + length], inst)
            if is_null {
                row_writer_write_null(writer, inst.dst_field)
            }
        }
    } else {
        if !eng.fixed_bounds_safe && start > len(record) {
            row_writer_write_null(writer, inst.dst_field)
            is_null = true
        }
    }

    if is_null do return true

    #partial switch inst.type_code {
    case .String:
        row_writer_write_string(writer, inst.dst_field, trimmed, u8(eng.config.encoding))
    case .Boolean:
        is_true := evaluate_boolean_flat(trimmed, inst)
        row_writer_write_boolean(writer, inst.dst_field, is_true)
    // Integer-family and Date/Timestamp scalar cases inline their bounds check and store
    // directly per concrete type. This collapses what was a triple switch on type_code
    // (the case switch here, then check_numeric_bounds, then write_numeric_value) into one,
    // and lets the typed store fold in via #force_inline.
    case .Byte:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok || val < -128 || val > 127 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_byte(writer, inst.dst_field, u8(val))
        }
    case .Short:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok || val < -32768 || val > 32767 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_short(writer, inst.dst_field, i16(val))
        }
    case .Int:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok || val < -2147483648 || val > 2147483647 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_int(writer, inst.dst_field, i32(val))
        }
    case .Long:
        val, parse_ok := parse_long_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_long(writer, inst.dst_field, val)
        }
    case .Date:
        if .HasFormat in inst.flags {
            days, parse_ok := parse_date_dispatch(inst, trimmed)
            if !parse_ok do return false
            if days == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_int(writer, inst.dst_field, days)
            }
        } else {
            val, parse_ok := parse_long_inline(eng, trimmed)
            if !parse_ok || val < -2147483648 || val > 2147483647 do return false
            if val == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_int(writer, inst.dst_field, i32(val))
            }
        }
    case .Timestamp:
        if .HasFormat in inst.flags {
            micros, parse_ok := parse_timestamp_dispatch(inst, trimmed)
            if !parse_ok do return false
            if micros == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_long(writer, inst.dst_field, micros)
            }
        } else {
            val, parse_ok := parse_long_inline(eng, trimmed)
            if !parse_ok do return false
            if val == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_long(writer, inst.dst_field, val)
            }
        }
    // Split Double/Float into separate arms: the outer #partial switch already
    // discriminated type_code, so a shared arm re-loaded inst.type_code (`if == .Float`)
    // per field (the hot cmpb on the float/double path). Two arms route directly.
    case .Float:
        val, parse_ok := parse_f64_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0.0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_float(writer, inst.dst_field, f32(val))
        }
    case .Double:
        val, parse_ok := parse_f64_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0.0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_double(writer, inst.dst_field, val)
        }
    case .Decimal:
        val, parse_ok := parse_decimal_inline(eng, trimmed, int(inst.precision), int(inst.scale), int(eng.config.decimal_rounding_mode))
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            if inst.precision <= 18 {
                row_writer_write_long(writer, inst.dst_field, i64(val))
            } else {
                row_writer_write_decimal_large(writer, inst.dst_field, val)
            }
        }
    case .Struct:
        if !write_nested_struct_flat(eng, inst, writer) do return false
    case .Array:
        if !write_nested_array_flat(eng, inst, writer) do return false
    }
    return true
}

// parse_long_inline resolves the integer parse without the indirect dispatch hop on
// little-endian hosts: it force-inlines parse_long_fast (the SWAR kernel) directly into the
// integer / date-int / timestamp-int arms so the SWAR fast path can fold into the caller.
// f64/decimal still go through engine.dispatch (their kernels are larger and the indirection
// is negligible there). On big-endian the SWAR constants don't hold, so fall back to dispatch.
parse_long_inline :: #force_inline proc(eng: ^engine.EngineInstance, trimmed: []u8) -> (i64, bool) {
    when ODIN_ENDIAN == .Little {
        return parse_long_fast(trimmed)
    } else {
        return eng.dispatch.parse_long(trimmed)
    }
}

// parse_f64_inline / parse_decimal_inline mirror parse_long_inline for the f64 and decimal
// leaf kernels. On little-endian hosts they call the concrete parse_f64_fast / parse_decimal_fast
// directly so the trimmed []u8 folds into the caller's register pair, eliminating the by-value
// 16-byte slice spill (`vmovups %xmm0,(%rsp)`) the indirect eng.dispatch.parse_f64/parse_decimal
// call forced — which the nested profile charged ~24% of parse_normal_record's self-time to.
// On big-endian (or any non-fast-path build) they fall back to eng.dispatch, exactly as
// parse_long_inline does, so behavior is identical. The kernels are unchanged; only the call
// shape differs. parse_f64_fast / parse_decimal_fast are the same procs stored in eng.dispatch.
parse_f64_inline :: #force_inline proc(eng: ^engine.EngineInstance, trimmed: []u8) -> (f64, bool) {
    when ODIN_ENDIAN == .Little {
        return parse_f64_fast(trimmed)
    } else {
        return eng.dispatch.parse_f64(trimmed)
    }
}

parse_decimal_inline :: #force_inline proc(eng: ^engine.EngineInstance, trimmed: []u8, precision, scale, rounding_mode: int) -> (i128, bool) {
    when ODIN_ENDIAN == .Little {
        return decimal.parse_decimal_fast(trimmed, precision, scale, rounding_mode)
    } else {
        return eng.dispatch.parse_decimal(trimmed, precision, scale, rounding_mode)
    }
}

// parse_date_dispatch / parse_timestamp_dispatch resolve a Date/Timestamp value using the
// precompiled format program when build_parse_schedule produced one (the normal hot path),
// and fall back to compiling the raw format bytes on the fly otherwise — e.g. instructions
// constructed directly in unit tests, or a compile failure. Both routes are bit-identical
// (interpret_program mirrors interpret_pattern; the parity test guards this).
parse_date_dispatch :: #force_inline proc(inst: ^bp.ParseInstruction, trimmed: []u8) -> (i32, bool) {
    if inst.dt_program != nil {
        return dt.parse_date_program(trimmed, inst.dt_program)
    }
    return dt.parse_date(trimmed, inst.format_ptr[:inst.format_len])
}

parse_timestamp_dispatch :: #force_inline proc(inst: ^bp.ParseInstruction, trimmed: []u8) -> (i64, bool) {
    if inst.dt_program != nil {
        return dt.parse_timestamp_program(trimmed, inst.dt_program)
    }
    return dt.parse_timestamp(trimmed, inst.format_ptr[:inst.format_len])
}

// Adaptation of evaluate_boolean taking ParseInstruction
evaluate_boolean_flat :: #force_inline proc(trimmed: []u8, inst: ^bp.ParseInstruction) -> bool {
    if .HasTrueValue in inst.flags && inst.true_value_ptr != nil {
        true_bytes := inst.true_value_ptr[:inst.true_value_len]
        return mem.compare(trimmed, true_bytes) == 0
    }
    if len(trimmed) == 0 do return false
    if len(trimmed) == 4 {
        return (trimmed[0] == 't' || trimmed[0] == 'T') &&
               (trimmed[1] == 'r' || trimmed[1] == 'R') &&
               (trimmed[2] == 'u' || trimmed[2] == 'U') &&
               (trimmed[3] == 'e' || trimmed[3] == 'E')
    }
    if len(trimmed) == 1 {
        c := trimmed[0]
        return c == 'T' || c == 't' || c == 'Y' || c == 'y' || c == '1'
    }
    return false
}
