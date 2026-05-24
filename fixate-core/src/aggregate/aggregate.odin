package aggregate

import "core:mem"

import bp "../blueprint"
import eng "../engine"
import wr "../writer"
import dt "../datetime"

// AggOp enumerates the supported aggregate operations.
// Values must match the u8 op codes in FixateAggDef.
AggOp :: enum u8 {
    CountStar = 0,
    Sum       = 1,
    Min       = 2,
    Max       = 3,
    CountCol  = 4,
}

// agg_is_integral returns true when the type is an integer-backed numeric.
agg_is_integral :: proc(tc: bp.FieldType) -> bool {
    #partial switch tc {
    case .Byte, .Short, .Int, .Long, .Date, .Timestamp:
        return true
    }
    return false
}

// agg_is_float returns true for Float or Double.
agg_is_float :: proc(tc: bp.FieldType) -> bool {
    return tc == .Float || tc == .Double
}

// agg_parse_bool_default interprets a trimmed field as a boolean using the default rules
// ("true" case-insensitive, or a single T/t/Y/y/1 -> true). Booleans aggregate as 0/1 so
// MIN yields false and MAX yields true.
agg_parse_bool_default :: proc(trimmed: []u8) -> bool {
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

// agg_apply_int folds one integral value (Byte/Short/Int/Long/Date/Timestamp/Boolean,
// all carried as i64) into the accumulator for the given op.
agg_apply_int :: proc(state: ^eng.AggState, op: AggOp, val: i64) {
    switch op {
    case .CountCol:
        state.acc_i64 += 1
    case .Sum:
        state.seen = true
        state.acc_i64 += val
    case .Min:
        if !state.seen || val < state.acc_i64 {
            state.seen = true
            state.acc_i64 = val
        }
    case .Max:
        if !state.seen || val > state.acc_i64 {
            state.seen = true
            state.acc_i64 = val
        }
    case .CountStar:
        // handled by the caller before field parsing
    }
}

// agg_update_record processes one DATA record, updating all agg accumulators.
// Called from parse_normal_record when agg_mode is active.
agg_update_record :: proc(engine: ^eng.EngineInstance, record: []u8) {
    rounding := int(engine.config.decimal_rounding_mode)
    zero_as_null := engine.config.zero_numerics_as_null
    for i in 0..<int(engine.agg_count) {
        def := &engine.agg_defs[i]
        state := &engine.agg_states[i]
        op := AggOp(def.op)

        // COUNT(*) counts every record (including all-null rows), like Spark.
        if op == .CountStar {
            state.acc_i64 += 1
            continue
        }

        // Bounds-guard the field window in the raw record.
        off := int(def.src_offset)
        length := int(def.src_length)
        if off + length > len(record) do continue

        raw := record[off : off + length]
        trimmed := wr.trim_space_bytes(raw)

        // Null definition must match the full-parse path (field_parsers_flat.odin):
        //   1) global blank_as_null / null_guard (is_field_null)
        //   2) per-column null_value sentinel
        //   3) zero_numerics_as_null (a parsed numeric 0 becomes null) — applied below
        // so a pushed aggregate ignores exactly the rows Spark would see as null.
        if wr.is_field_null(engine, trimmed) do continue
        if def.null_value_len > 0 &&
           mem.compare(trimmed, def.null_value_ptr[:int(def.null_value_len)]) == 0 {
            continue
        }

        tc := bp.FieldType(def.type_code)

        if tc == .Date {
            // Date column: parse via the column format when present (else integer epoch days).
            days: i64
            ok: bool
            if def.format_len > 0 {
                d, k := dt.parse_date(trimmed, def.format_ptr[:int(def.format_len)])
                days, ok = i64(d), k
            } else {
                v, k := engine.dispatch.parse_long(trimmed)
                days, ok = v, k
            }
            if !ok do continue
            if zero_as_null && days == 0 do continue
            agg_apply_int(state, op, days)
        } else if tc == .Timestamp {
            micros: i64
            ok: bool
            if def.format_len > 0 {
                m, k := dt.parse_timestamp(trimmed, def.format_ptr[:int(def.format_len)])
                micros, ok = m, k
            } else {
                v, k := engine.dispatch.parse_long(trimmed)
                micros, ok = v, k
            }
            if !ok do continue
            if zero_as_null && micros == 0 do continue
            agg_apply_int(state, op, micros)
        } else if tc == .Boolean {
            // Booleans aggregate as 0/1 (false < true). zero_numerics_as_null does not
            // apply to booleans; COUNT(col) counts every non-null value.
            v: i64 = agg_parse_bool_default(trimmed) ? 1 : 0
            agg_apply_int(state, op, v)
        } else if agg_is_integral(tc) {
            val, ok := engine.dispatch.parse_long(trimmed)
            if !ok do continue
            if zero_as_null && val == 0 do continue
            agg_apply_int(state, op, val)
        } else if tc == .Decimal {
            val, ok := engine.dispatch.parse_decimal(trimmed, int(def.precision), int(def.scale), rounding)
            if !ok do continue
            if zero_as_null && val == 0 do continue
            switch op {
            case .CountCol:
                state.acc_i64 += 1
            case .Sum:
                state.seen = true
                // M5: detect i128 addition overflow. Spark returns NULL on decimal
                // SUM overflow rather than wrapping. Two's-complement overflow occurs
                // when the operands share a sign and the result's sign differs.
                sum := state.acc_i128 + val
                if (state.acc_i128 >= 0) == (val >= 0) && (sum >= 0) != (state.acc_i128 >= 0) {
                    state.overflowed = true
                }
                state.acc_i128 = sum
            case .Min:
                if !state.seen || val < state.acc_i128 {
                    state.seen = true
                    state.acc_i128 = val
                }
            case .Max:
                if !state.seen || val > state.acc_i128 {
                    state.seen = true
                    state.acc_i128 = val
                }
            case .CountStar:
                // handled above
            }
        } else if agg_is_float(tc) {
            val, ok := engine.dispatch.parse_f64(trimmed)
            if !ok do continue
            if zero_as_null && val == 0.0 do continue
            switch op {
            case .CountCol:
                state.acc_i64 += 1
            case .Sum:
                state.seen = true
                state.acc_f64 += val
            case .Min:
                if !state.seen || val < state.acc_f64 {
                    state.seen = true
                    state.acc_f64 = val
                }
            case .Max:
                if !state.seen || val > state.acc_f64 {
                    state.seen = true
                    state.acc_f64 = val
                }
            case .CountStar:
                // handled above
            }
        } else if op == .CountCol {
            // String / Boolean / other non-numeric: not summable, but COUNT(col)
            // still counts every non-null value (zero-as-null does not apply).
            state.acc_i64 += 1
        }
        // Other non-numeric SUM/MIN/MAX: not aggregatable; silently skip.
    }
}

// agg_emit_partial builds the single partial UnsafeRow and writes it into
// eng.row_buffer, then sets eng.row_ready = true and eng.agg_emitted = true.
// This must be called exactly once at EOF when agg_mode is active.
agg_emit_partial :: proc(engine: ^eng.EngineInstance) {
    // Use get_row_buffer so the partial row lands in the buffer the caller reads:
    // batch_row_buffer (at batch_write_offset) under fixate_next_rows, else row_buffer.
    row_buf := wr.get_row_buffer(engine)
    row_wr: wr.UnsafeRowWriter
    // Pass nil engine so row_writer_init uses the generic formula
    // (the output schema is agg_count fields, not blueprint.field_count).
    wr.row_writer_init(&row_wr, row_buf, u32(engine.agg_count), nil)

    for i in 0..<int(engine.agg_count) {
        def := &engine.agg_defs[i]
        state := &engine.agg_states[i]
        op := AggOp(def.op)
        tc := bp.FieldType(def.type_code)
        fi := u32(i)

        switch op {
        case .CountStar, .CountCol:
            // COUNT always emits 0 (never null) even when there were no rows.
            wr.row_writer_write_long(&row_wr, fi, state.acc_i64)

        case .Sum:
            if !state.seen {
                wr.row_writer_write_null(&row_wr, fi)
            } else if agg_is_integral(tc) {
                wr.row_writer_write_long(&row_wr, fi, state.acc_i64)
            } else if tc == .Decimal && state.overflowed {
                // M5: decimal SUM overflowed the i128 accumulator → Spark returns NULL.
                wr.row_writer_write_null(&row_wr, fi)
            } else if tc == .Decimal {
                // Output precision = min(38, source_precision + 10), scale = source_scale.
                out_prec := int(def.precision) + 10
                if out_prec > 38 do out_prec = 38
                if out_prec <= 18 {
                    wr.row_writer_write_long(&row_wr, fi, i64(state.acc_i128))
                } else {
                    wr.row_writer_write_decimal_large(&row_wr, fi, state.acc_i128)
                }
            } else if agg_is_float(tc) {
                wr.row_writer_write_double(&row_wr, fi, state.acc_f64)
            } else {
                wr.row_writer_write_null(&row_wr, fi)
            }

        case .Min, .Max:
            if !state.seen {
                wr.row_writer_write_null(&row_wr, fi)
            } else {
                #partial switch tc {
                case .Int, .Date:
                    wr.row_writer_write_int(&row_wr, fi, i32(state.acc_i64))
                case .Long, .Timestamp:
                    wr.row_writer_write_long(&row_wr, fi, state.acc_i64)
                case .Short:
                    wr.row_writer_write_short(&row_wr, fi, i16(state.acc_i64))
                case .Byte:
                    wr.row_writer_write_byte(&row_wr, fi, u8(state.acc_i64))
                case .Boolean:
                    wr.row_writer_write_boolean(&row_wr, fi, state.acc_i64 != 0)
                case .Float:
                    wr.row_writer_write_float(&row_wr, fi, f32(state.acc_f64))
                case .Double:
                    wr.row_writer_write_double(&row_wr, fi, state.acc_f64)
                case .Decimal:
                    if int(def.precision) <= 18 {
                        wr.row_writer_write_long(&row_wr, fi, i64(state.acc_i128))
                    } else {
                        wr.row_writer_write_decimal_large(&row_wr, fi, state.acc_i128)
                    }
                case:
                    wr.row_writer_write_null(&row_wr, fi)
                }
            }
        }
    }

    engine.last_row_size = i32(wr.row_writer_get_size(&row_wr))
    engine.row_ready = true
    engine.agg_emitted = true
}
