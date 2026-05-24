package main

import "core:os"
import "core:fmt"
import "core:mem"
import "core:strconv"
import "core:c"

import zlib "../zlib"

// Statically link the project-built zlib-ng (path relative to this file: src/generator/)
// instead of `system:z`, so the generator has no dynamic libz.so.1 dependency either.
foreign import zlib_imp "../../zlib-ng/build/libz.a"

@(default_calling_convention="c")
foreign zlib_imp {
    deflateInit2_ :: proc(strm: ^zlib.z_stream, level, method, windowBits, memLevel, strategy: c.int, version: cstring, stream_size: c.int) -> c.int ---
    deflate       :: proc(strm: ^zlib.z_stream, flush: c.int) -> c.int ---
    deflateEnd    :: proc(strm: ^zlib.z_stream) -> c.int ---
}

// Convenience wrapper over the C deflateInit2_ macro that fixes method=deflate, memLevel=8,
// and the default strategy, supplying the zlib version and stream size.
//
// Parameters:
//   strm: The z_stream to initialize for compression.
//   level: The deflate compression level.
//   windowBits: The zlib window-bits parameter (e.g. 31 for gzip).
//
// Returns:
//   A zlib return code (0 on success).
deflateInit2 :: proc(strm: ^zlib.z_stream, level, windowBits: int) -> c.int {
    return deflateInit2_(strm, c.int(level), 8, c.int(windowBits), 8, 0, zlib.ZLIB_VERSION, size_of(zlib.z_stream))
}

// Writes a string into buf at offset, truncated or right-padded with spaces to exactly
// `width` bytes, and advances offset by width.
//
// Parameters:
//   buf: The destination buffer.
//   offset: In/out write cursor into buf.
//   val: The string value to write.
//   width: The fixed field width in bytes.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_padded_str :: proc(buf: []u8, offset: ^int, val: string, width: int) {
    len_to_copy := min(len(val), width)
    mem.copy(&buf[offset^], raw_data(val), len_to_copy)
    offset^ += len_to_copy
    for i in len_to_copy..<width {
        buf[offset^] = ' '
        offset^ += 1
    }
}

// Formats an integer as decimal and writes it into buf as a fixed-width, space-padded field.
//
// Parameters:
//   buf: The destination buffer.
//   offset: In/out write cursor into buf.
//   val: The integer value to write.
//   width: The fixed field width in bytes.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_padded_int :: proc(buf: []u8, offset: ^int, val: int, width: int) {
    temp_buf: [32]u8
    val_str := fmt.bprintf(temp_buf[:], "%d", val)
    write_padded_str(buf, offset, val_str, width)
}

// Formats a float with 6 decimal places and writes it into buf as a fixed-width,
// space-padded field.
//
// Parameters:
//   buf: The destination buffer.
//   offset: In/out write cursor into buf.
//   val: The float value to write.
//   width: The fixed field width in bytes.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_padded_float :: proc(buf: []u8, offset: ^int, val: f64, width: int) {
    temp_buf: [64]u8
    val_str := fmt.bprintf(temp_buf[:], "%.6f", val)
    write_padded_str(buf, offset, val_str, width)
}

// Formats a value with 4 decimal places and writes it into buf as a fixed-width,
// space-padded decimal field.
//
// Parameters:
//   buf: The destination buffer.
//   offset: In/out write cursor into buf.
//   val: The value to write.
//   width: The fixed field width in bytes.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_padded_decimal :: proc(buf: []u8, offset: ^int, val: f64, width: int) {
    temp_buf: [64]u8
    val_str := fmt.bprintf(temp_buf[:], "%.4f", val)
    write_padded_str(buf, offset, val_str, width)
}

// generate_record writes one fixed-width record. When flat is true, only the 140
// scalar columns are emitted (matching BenchmarkSchema.flatSchema) — covering every flat
// parse path, incl. large-decimal (i128/BigInteger) and integer-epoch date/timestamp; when
// false, the 30 nested struct/array/array-of-struct columns are appended (the wide schema).
generate_record :: proc(buf: []u8, offset: ^int, row_idx: int, flat: bool) {
    // str_1 cycles through 10 distinct values ("strval_0".."strval_9") so a string-equality
    // predicate is genuinely selective (~10% of rows); str_2..str_10 stay constant so the
    // other phases are unaffected.
    for j in 1..=10 {
        if j == 1 {
            sbuf: [16]u8
            sval := fmt.bprintf(sbuf[:], "strval_%d", row_idx % 10)
            write_padded_str(buf, offset, sval, 10)
        } else {
            write_padded_str(buf, offset, "str_val", 10)
        }
    }
    for j in 1..=10 do write_padded_int(buf, offset, row_idx + j, 8)
    for j in 1..=10 do write_padded_int(buf, offset, 1000000000 + row_idx + j, 12)
    for j in 1..=10 do write_padded_decimal(buf, offset, 12345.6789 + f64(row_idx % 100), 15)
    for j in 1..=10 do write_padded_str(buf, offset, (row_idx + j) % 2 == 0 ? "true" : "false", 5)
    for j in 1..=10 do write_padded_float(buf, offset, 123.456789 + f64(row_idx % 10), 12)
    for j in 1..=10 do write_padded_float(buf, offset, 12.345678 + f64(row_idx % 10), 10)
    for j in 1..=10 do write_padded_int(buf, offset, (row_idx + j) % 30000, 6)
    for j in 1..=10 do write_padded_int(buf, offset, (row_idx + j) % 120, 4)
    for j in 1..=10 do write_padded_str(buf, offset, "2026-05-23", 10)
    for j in 1..=10 do write_padded_str(buf, offset, "2026-05-23 11:35:00.000", 23)
    // decbig: Decimal(28,6) — precision > 18 forces the i128 accumulator + BigInteger
    // var-len write path (the small dec_* columns above only exercise the i64 inline path).
    for j in 1..=10 do write_padded_float(buf, offset, 1234567.123456 + f64(row_idx % 1000), 30)
    // dateint / tsint: DateType / TimestampType with NO format in the schema — exercise the
    // integer epoch-days / epoch-micros fallback parse path (distinct from format-driven parsing).
    for j in 1..=10 do write_padded_int(buf, offset, (row_idx + j) % 20000, 8)
    for j in 1..=10 do write_padded_int(buf, offset, 1700000000000000 + row_idx + j, 18)
    if !flat {
        for j in 1..=10 do write_padded_str(buf, offset, "usr1 025", 8)
        for j in 1..=10 do write_padded_str(buf, offset, "12345678", 8)
        for j in 1..=10 do write_padded_str(buf, offset, "12345678", 8)
    }
    buf[offset^] = '\n'
    offset^ += 1
}

// Deflates `input` through the zlib stream and writes the compressed output to fd, looping
// until the input is consumed (or the stream finishes for Z_FINISH). Accumulates the number
// of compressed bytes written.
//
// Parameters:
//   fd: The output file.
//   strm: The deflate stream.
//   input: The uncompressed input bytes (may be empty when flushing).
//   out_buf: Scratch buffer for compressed output.
//   total_written: In/out accumulator of compressed bytes written.
//   flush: The zlib flush mode (Z_NO_FLUSH while streaming, Z_FINISH to end).
//
// Returns:
//   False on a fatal deflate error, true otherwise.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
compress_and_write :: proc(fd: ^os.File, strm: ^zlib.z_stream, input: []u8, out_buf: []u8, total_written: ^i64, flush: c.int) -> bool {
    strm.next_in = len(input) > 0 ? transmute([^]u8)raw_data(input) : nil
    strm.avail_in = u32(len(input))
    
    for strm.avail_in > 0 || flush == zlib.Z_FINISH {
        strm.next_out = transmute([^]u8)raw_data(out_buf)
        strm.avail_out = u32(len(out_buf))
        
        res := deflate(strm, flush)
        produced := len(out_buf) - int(strm.avail_out)
        if produced > 0 do os.write(fd, out_buf[:produced])
        
        total_written^ += i64(produced)
        
        if res == zlib.Z_STREAM_END && flush == zlib.Z_FINISH do break
        if res != 0 && res != zlib.Z_BUF_ERROR do return false
        if flush == zlib.Z_NO_FLUSH && strm.avail_in == 0 do break
    }
    return true
}

// Generates and gzip-compresses benchmark records until the compressed output reaches
// target_size, then finalizes the stream. Records are produced in ~64 KiB input batches.
//
// Parameters:
//   fd: The output file.
//   strm: The deflate stream.
//   target_size: Target compressed output size in bytes.
//   flat: When true, generates the flat (scalar-only) schema; otherwise the wide schema.
//
// Allocator behavior:
//   Allocates and frees temporary input/output buffers (via make/delete).
write_loop :: proc(fd: ^os.File, strm: ^zlib.z_stream, target_size: i64, flat: bool) {
    in_buf := make([]u8, 64 * 1024)
    defer delete(in_buf)
    out_buf := make([]u8, 64 * 1024)
    defer delete(out_buf)

    total_written := i64(0)
    row_idx := 0

    for total_written < target_size {
        in_offset := 0
        // Guard must exceed the largest record (flat 1711, wide 1951 bytes) so generate_record
        // never writes past in_buf.
        for in_offset + 2048 < len(in_buf) {
            generate_record(in_buf, &in_offset, row_idx, flat)
            row_idx += 1
        }
        
        if !compress_and_write(fd, strm, in_buf[:in_offset], out_buf, &total_written, zlib.Z_NO_FLUSH) {
            break
        }
    }
    compress_and_write(fd, strm, nil, out_buf, &total_written, zlib.Z_FINISH)
}

// Entry point for the benchmark data generator CLI. Usage:
//   fixate_generator <output_path> <target_size_bytes> [flat]
// Opens the output file, initializes a gzip deflate stream, and writes generated records
// until the compressed size reaches the target. Exits non-zero on argument or I/O errors.
//
// Allocator behavior:
//   Uses the default context allocator for temporary buffers.
main :: proc() {
    args := os.args
    if len(args) < 3 {
        fmt.println("Usage: fixate_generator <output_path> <target_size_bytes> [flat]")
        os.exit(1)
    }
    out_path := args[1]
    target_size, ok := strconv.parse_int(args[2])
    if !ok || target_size <= 0 {
        fmt.println("Invalid target size:", args[2])
        os.exit(1)
    }
    flat := len(args) >= 4 && args[3] == "flat"
    fd, ferr := os.open(out_path, os.O_WRONLY | os.O_CREATE | os.O_TRUNC)
    if ferr != nil {
        fmt.println("Failed to open file:", out_path)
        os.exit(1)
    }
    defer os.close(fd)
    
    strm: zlib.z_stream
    if deflateInit2(&strm, 6, 31) != 0 {
        fmt.println("Failed to initialize deflate")
        os.exit(1)
    }
    defer deflateEnd(&strm)
    write_loop(fd, &strm, i64(target_size), flat)
}
