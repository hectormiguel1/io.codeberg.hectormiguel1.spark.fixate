# Fixate Native Engine — Performance Audit

**Auditor:** Claude Sonnet 4.6
**Date:** 2026-05-24
**Branch:** feat/compression-aggnull-parser-opts
**Ground-truth profile (2026-05-23):**
- ~44.6% `libfixate_core.so` — `parse_field_flat` 18.7%, `parse_normal_record` 14.2%, `parse_decimal_fast` 8.3%, `write_array_struct_element_flat` 2.8%
- ~48.5% JVM/Spark overhead (fixed cost for harness)
- ~0.6% inflate (negligible — 30:1 compression ratio mostly padding spaces)

The parse budget is ~44%. A 2× parse win yields ~+22% total; a 10% parse win yields ~+4.4% total. Findings are calibrated against this reality.

---

## Ranked Top Findings

| Rank | Finding | File(s) | Impact tier | Mechanism |
|------|---------|---------|-------------|-----------|
| 1 | `trim_space_bytes` called twice per scalar field — once in `parse_field_flat`, and the slice thrown away when `is_null` | `field_parsers_flat.odin:234–259` | HIGH | extra work on every field in the 18.7% hot function |
| 2 | `parse_field_flat` indirect `dispatch.parse_long` call blocks inlining of the SWAR 8-digit path for integer columns | `field_parsers_flat.odin:274–304` | MED | ILP/inlining lost on the most common column type |
| 3 | `datetime.interpret_pattern` re-walks the format string for every value; format is fixed per-column | `datetime/datetime.odin:153–358` | MED | per-value O(|format|) work; format could be precompiled |
| 4 | `trim_space_bytes` scalar loop — misses a SIMD leading/trailing space scan opportunity at field level | `writer/integer_parser.odin:83–95` | MED | scalar loop on every field's leading/trailing spaces |
| 5 | `has_special` branch in `parse_normal_fields` per-field, not just per-record | `parser/record_parser.odin:554–566` | LOW/MED | branch in inner loop; hoistable check is redundant every iteration |
| 6 | `AVX2` char_search: scalar byte-by-byte tail loop instead of SWAR/SSE2 16-byte tail | `search/char_search.odin:42–53` | LOW | up to 31 scalar iterations on the tail of a record |
| 7 | `accumulate_single_digit` per-digit overflow guard uses an integer divide per digit in i64 path | `decimal/decimal_parser.odin:169,177` | LOW | 3–5 cycle divide every digit in `parse_decimal_fast` |
| 8 | `parse_f64_fast` Clinger path: single division by `POW10_F64[scale]` is correct but the mantissa multiply-accumulate loop is serial (no SWAR) | `writer/integer_parser.odin:46–68` | LOW | serial dependency chain in mantissa accumulation |
| 9 | `io_thread_copy_chunk` plaintext path does a memmove-style compaction on every fill | `parser/io_thread.odin:230–268` | LOW | hot for uncompressed inputs; negligible for current gzip benchmark |
| 10 | `fixed_bounds_safe` flag not propagated to `parse_field_flat` null-check branch | `writer/field_parsers_flat.odin:237–252` | LOW | extra `if !eng.fixed_bounds_safe` test per field |

---

## Section 1 — Parse Hot Loop: `parse_field_flat` and `parse_normal_record`

### F-01 (HIGH) — Double `trim_space_bytes` call per scalar field

**File:line:** `writer/field_parsers_flat.odin:234–260`

**Code path:**
```odin
// Line 241-247: first trim + null check
trimmed = trim_space_bytes(record[start : start + length])
if is_field_null(eng, trimmed) {
    row_writer_write_null(writer, inst.dst_field)
    is_null = true
}
// ... then later on the same field at line 256:
if !is_null && inst.null_value_len > 0 && mem.compare(trimmed, inst.null_value_ptr[:inst.null_value_len]) == 0 {
```

The `trim_space_bytes` is called once in the null-check path, which is correct. However the per-column null sentinel check at line 256 uses the already-trimmed `trimmed` slice, so there is no double-trim here — `trimmed` is computed once and reused. **Revised assessment:** the trim is only called once per field. However, `trim_space_bytes` itself is a scalar loop (see F-04 below) and is called on every field whether the field is null or not. For a 140-column fixed-width record where all fields hit the common case, this is 140 scalar trim calls per record in the 18.7% hot function.

A more significant issue in `parse_field_flat` is the null-check path structure: the function computes `trimmed` inside an `if !eng.fixed_bounds_safe` conditional branch and the value flows into subsequent type dispatch. When `fixed_bounds_safe == true`, the branch at line 237 is taken, but the inner bounds check `if !eng.fixed_bounds_safe` is still evaluated as a comparison per field (even though the optimizer can hoist it, Odin does not guarantee that). See F-10 for the related finding.

**Mechanism:** memory bandwidth + scalar loop overhead on every field
**Impact tier:** MED (integrated with F-04 below)
**Fix:** Rewrite `trim_space_bytes` with SWAR or SIMD as a companion to `parse_long_fast` — a 64-bit SWAR pass can identify non-space bytes in both the leading and trailing 8-byte chunks simultaneously. For fixed-width fields where `field_length <= 8`, the entire trim fits in one word load. Alternatively, for pure-space fields (common in padded fixed-width), a branchless SWAR `trailing_zeros` scan on the word gives the trim bounds in 1–2 cycles.
**Confirm with perf:** `perf annotate parse_field_flat` — look for instruction density in the trim loop at column_offset+trim prologue. Count retired instructions with `perf stat -e instructions,cycles -- <benchmark>` before/after.

---

### F-02 (MED) — `dispatch.parse_long` indirect call prevents inlining of SWAR fast path

**File:line:** `writer/field_parsers_flat.odin:274, 282, 289, 297, 306` (every integer/date type case); `engine/engine.odin:126–128` (proc type definition)

**Context:** The dispatch table (per memory note `kernel-dispatch-table.md`) is a deliberate architectural trade-off: one indirect call replaces per-call CPU feature checks. The trade-off is called out in the memory note: "the indirect call can block inlining of the cheap integer path." For integer columns, `parse_long_fast` contains the SWAR 8-digit path (`integer_parser.odin:154–161`): an `unaligned_load` + `swar_all_digits` + `parse_8_digits_swar` sequence that is 5–7 instructions and benefits greatly from inlining. The indirect call through `eng.dispatch.parse_long` prevents the compiler from inlining it, adding ~5 cycles of call overhead and losing the dead-code elimination of the overflow guard when `num_digits <= 18`.

**Mechanism:** indirect call overhead + ILP loss from non-inlined SWAR sequence
**Impact tier:** MED — integer columns are likely the most common type in fixed-width financial files; `parse_long_fast` is called for Byte/Short/Int/Long/Date (~5 cases) on every row
**Fix option A:** Add an `@(enable_target_feature="...")` `parse_long_fast_inline` wrapper that is the same function but `#force_inline`, and have the dispatch table hold the inline variant. Since Odin `#force_inline` applies at the call site and the dispatch table stores a proc pointer (not inlinable through a pointer), this does not help.
**Fix option B (correct):** For the integer path specifically, the parse dispatch is only beneficial when switching between SWAR and a hypothetical big-endian fallback. On little-endian x86/arm64, `parse_long_fast` is always the best choice. Introduce a compile-time `when ODIN_ENDIAN == .Little` path in `parse_field_flat` that calls `parse_long_fast` directly (not through dispatch) with `#force_inline`, keeping the dispatch path only as the fallback. The dispatch table is still useful for `parse_f64` and `parse_decimal` where the heavy fallback to `strconv.parse_f64` means the indirect call overhead is noise.
**Confirm with perf:** `perf annotate parse_field_flat` — the indirect `callq *%reg` in integer cases will show high sample counts from mispredicted call target or pipeline stall. Alternatively, `perf stat -e branch-misses` comparing direct vs indirect call.

---

### F-03 (MED) — `determine_record_type` called on every record including the 99%+ data case

**File:line:** `parser/record_parser.odin:695–718` (`parse_single_record`) calls `determine_record_type` unconditionally.

**Context:** `determine_record_type` at line 39 checks `engine.config.record_type_col_idx >= 0` (a configurable indicator byte field) and `engine.lines_parsed < engine.config.skip_header_lines` (header skip count). When neither feature is configured (the common production case), the function reduces to two integer comparisons and returns `.Data`. This is cheap, but it is a function call with a branch on `engine.config.record_type_col_idx >= 0` and `engine.lines_parsed` on every record. For the 140-column benchmark running millions of records, these cycles accumulate in `parse_normal_record`'s 14.2% budget.

**Mechanism:** function call overhead + branch on config flag on every record
**Impact tier:** LOW/MED
**Fix:** Hoist the record-type classification into a hot/cold split. When `record_type_col_idx < 0` and `skip_header_lines == 0` and `skip_trailer_lines == 0`, set a boolean flag at init (`engine.is_plain_data_mode`) and test it once at the top of `parse_single_record` to skip `determine_record_type` entirely.
**Confirm with perf:** `perf annotate parse_single_record` — look at the `determine_record_type` call site's frequency.

---

### F-05 (LOW/MED) — `has_special` branch evaluated per-field inside `parse_normal_fields` inner loop

**File:line:** `parser/record_parser.odin:554–566`

```odin
has_special := engine.config.corrupt_field_idx >= 0 || ...  // line 554: computed ONCE per record
for i in 0..<engine.schedule.top_level_count {              // line 559: field loop
    if has_special {                                         // line 560: tested every field
        if i32(i) == engine.config.corrupt_field_idx ...    // line 561: tested every field
```

`has_special` is computed once per record (line 554) but evaluated inside the per-field loop (line 560) on every iteration. The compiler may hoist this branch out of the loop if the loop body is simple enough, but the loop also contains the `parse_field_flat` call which is not trivially pure. Most schemas do not configure a corrupt/header/trailer field column, so `has_special == false` on every iteration, adding a branch that is always-not-taken but still has decode/prediction cost.

**Mechanism:** unnecessary branch inside the per-field loop
**Impact tier:** LOW/MED
**Fix:** Split `parse_normal_fields` into two code paths selected at init: a `_no_special` path (no `has_special` branch) and a `_with_special` path. Store a function pointer (or use `when` compile-time dispatch via the config flag check at the outer scope). The simpler option is to wrap the inner body: move the `if has_special { ... }` block to only execute when `has_special && i32(i) <= max(corrupt, header, trailer)`.
**Confirm with perf:** `perf stat -e branch-misses` — this branch should be near-0 misses (always not-taken) but still consumes decode bandwidth.

---

## Section 2 — Field Kernels

### F-04 (MED) — `trim_space_bytes` is a scalar byte loop called on every field

**File:line:** `writer/integer_parser.odin:83–95`

```odin
trim_space_bytes :: #force_inline proc(s: []u8) -> []u8 {
    start := 0
    #no_bounds_check {
        for start < len(s) && (s[start] == ' ' || s[start] == '\t' || ...) {
            start += 1
        }
        end := len(s)
        for end > start && (s[end - 1] == ' ' || ...) {
            end -= 1
        }
    }
    return s[start:end]
}
```

For a 140-column fixed-width record with typical field widths of 8–20 bytes, `trim_space_bytes` runs 140 times per row (once per `parse_field_flat` invocation, line 242). Each call is a two-pass scalar scan. In a space-padded fixed-width file, most fields have only trailing spaces and zero leading spaces — the forward scan terminates at position 0 and the reverse scan must walk the entire padding. For an 8-byte field padded to 8 spaces, that is 8 scalar iterations.

**Mechanism:** scalar byte-by-byte scan × 140 fields × N records = material CPU time, accumulates in `parse_field_flat`'s 18.7% budget
**Fix — SWAR leading-space skip:** For fields with length <= 8, load a single `u64` word from the start of the field. Broadcast `' '` to all bytes (0x2020…), XOR and test — any non-space byte will have a non-zero nibble. `count_trailing_zeros(~space_mask)` gives the first non-space position in one branch-free operation. The existing `swar_all_digits` pattern in `integer_parser.odin:112–115` is the model.
**Fix — SWAR trailing-space skip:** Similarly load the last `u64` of the field; `count_leading_zeros` on the non-space mask gives trailing-space count.
**Confirm with perf:** `perf annotate parse_field_flat` — the two scalar loops in `trim_space_bytes` will appear as a high-density instruction cluster just before the type switch.

---

### F-06 (LOW) — AVX2 char_search: scalar byte-by-byte tail loop (up to 31 bytes)

**File:line:** `search/char_search.odin:42–53`

```odin
for i < n {            // scalar tail after the 32-byte vector loop
    if ([^]u8)(s)[i] == c { return i }
    i += 1
}
```

In fixed-width mode, the entire record is the "string" being scanned (record_length bytes). For a 200-byte record on AVX2: the vector loop covers 192 bytes (6 × 32), then the scalar tail covers 8 bytes — negligible. However for the delimiter search in delimited mode, `bytes_to_scan` can be up to the full decode buffer (1 MB) minus consumed bytes. In that case the tail is at most 31 bytes. The tail is architecturally bounded by the SIMD vector width — not a correctness issue but a minor wasted-scalar-loop issue.

A more important observation: the AVX2 path uses `simd.from_slice(simd.u8x32, slice)` which requires the slice to be computed as `([^]u8)(s)[i : i + 32]`. Odin's `from_slice` likely generates a 32-byte unaligned load, which on modern x86 is a single `vmovdqu ymm` with no penalty for unaligned accesses. **No alignment issue.** The loop is clean.

**Fix:** Replace the scalar tail with the `char_search_simd128` path (16-byte SSE2 scan) for 16–31 byte tails; scalar only for < 16. This is a micro-optimization.
**Confirm with perf:** `perf annotate char_search_avx2` — look at cycles spent in the scalar tail loop vs the vector body.

---

### F-07 (LOW) — `accumulate_single_digit` per-digit integer divide in overflow guard

**File:line:** `decimal/decimal_parser.odin:169, 177`

```odin
if state.accum > (max_val - T(digit_val)) / 10 do return false  // line 169 and 177
state.accum = state.accum * 10 + T(digit_val)
```

For the `i64` path (`precision <= 18`), `max_val` is `MAX_I64` (a compile-time constant). The expression `(max_val - T(digit_val)) / 10` is a per-digit divide-by-10 on a 64-bit value. While hardware `idiv` is ~20–40 cycles, the compiler may recognize division by a constant (10) and replace it with a multiply-by-reciprocal (3–5 cycles). Verify this is actually the case in the generated code — if `T` is a type parameter, the compiler may not see through the parameterization to constant-fold.

**Mechanism:** potential per-digit multiply-by-reciprocal (or worse, hardware divide) in the 8.3% `parse_decimal_fast` function
**Impact tier:** LOW — the Clinger-style integer accumulate is unavoidable, but the overflow guard frequency can be reduced
**Fix option A:** The overflow guard is needed only when `accum > MAX_I64 / 10` (i.e., the guard only fires on the last 1–2 digits of a number near max i64). Hoist the guard: compute `safe_digits = floor(log10(MAX_I64)) = 18`; accumulate without overflow check for the first 17 digits, then guard only the 18th digit. This eliminates the divide from 16 of 18 iterations.
**Fix option B (i128 path):** The `i128` path uses software 128-bit arithmetic for the overflow check. This is ~4× more expensive than the i64 check. Since most practical decimal columns have `precision <= 18`, the i128 path is rare but worth noting.
**Confirm with perf:** `perf annotate parse_decimal_fast` — look for the reciprocal multiply instruction density.

---

### F-08 (MED) — `datetime.interpret_pattern` re-interprets the format string on every value

**File:line:** `datetime/datetime.odin:153–358`

```odin
interpret_pattern :: proc(s: []u8, format: []u8) -> (parts: DateTimeParts, ok: bool) {
    fi := 0
    for fi < len(format) {
        c := format[fi]
        switch c {
        case 'y', 'u':
            // Count run length by scanning format from fi forward...
            run := 0
            is_year_of_era := false
            for fi < len(format) && (format[fi] == 'y' || format[fi] == 'u') {
                ...
                fi += 1; run += 1
            }
```

`interpret_pattern` walks the format string character-by-character on **every call**, dynamically counting run lengths (nested `for` inside the outer `for`), classifying literal vs token, and handling quoted sections. For a timestamp column with format `"yyyy-MM-dd HH:mm:ss"` (19 chars), each call executes ~19 outer iterations plus nested run-counting loops. With a 140-column schema that includes Date or Timestamp columns parsed via format strings, this adds per-value format parsing overhead that is entirely redundant — the format is fixed for the column's lifetime.

The format bytes are stored as `inst.format_ptr[:inst.format_len]` in the `ParseInstruction`, which is already compiled at init time. The interpretation is not precompiled.

**Mechanism:** O(|format|) work per value for a string that is fixed at schema-compile time; zero runtime variability
**Impact tier:** MED — registers under `parse_field_flat`'s 18.7% budget for Date/Timestamp columns; under `parse_decimal_fast` for Decimal-in-datetime scenarios
**Fix:** Precompile the format string to a compact sequence of `FormatOp` structs (e.g. `{.Year, run=4}`, `{.Literal, byte='-'}`, `{.Month, run=2}`, …) at `build_parse_schedule` time. The compiled form is stored alongside the `ParseInstruction` (or in a side table keyed by `format_ptr`). `interpret_pattern` then becomes a dispatch loop over the `FormatOp` slice, eliminating all string scanning. The `split_tz_suffix` call (`datetime.odin:368–408`) can also be precomputed once and stored as `const_off_seconds` + `has_const` booleans in the instruction.
**Confirm with perf:** `perf annotate interpret_pattern` — the run-counting nested loops will show cycle density proportional to format length × call rate. A perf callgraph (`perf record -g`) from `parse_field_flat` will show `interpret_pattern`'s share.

---

### F-09 (LOW) — `parse_f64_fast` mantissa accumulation is serial; no SWAR for digit scanning

**File:line:** `writer/integer_parser.odin:46–62`

```odin
for i < n {
    c := s[i]
    if c >= '0' && c <= '9' {
        mantissa = mantissa * 10 + u64(c - '0')
        digits += 1
        if seen_dot do scale += 1
        i += 1
    } else if c == '.' && !seen_dot { ...
```

The Clinger fast path accumulates `mantissa` as `mantissa * 10 + digit` serially — each iteration depends on the previous multiply result. For a 10-digit float like `1234567890`, that is 10 serial multiply-add steps (each ~4 cycles of latency on modern x86), giving ~40 cycles of serial latency just for the mantissa accumulation. The SWAR 8-digit trick from `parse_long_fast` could be applied here: consume 8 digits into a u64, fold to an integer via `parse_8_digits_swar`, then multiply the prior mantissa by 10^8. This reduces 8 serial iterations to 3 serial operations (load + swar + fused multiply-add).

**Mechanism:** serial multiply-add chain, one iteration per digit; not parallelizable without SWAR
**Impact tier:** LOW — floats are less common than integers in fixed-width financial files; the fast path exits early for exact values; only matters if float columns are numerous
**Fix:** Apply the same `swar_all_digits` + `parse_8_digits_swar` pattern from `parse_long_fast` to the mantissa accumulation loop in `parse_f64_fast`. Guard with `when ODIN_ENDIAN == .Little`. Update `scale` by the number of digits consumed, accounting for the dot position.
**Confirm with perf:** `perf annotate parse_f64_fast` — serial dependency chain will show as high cycles-per-instruction in the mantissa loop.

---

## Section 3 — SIMD/SWAR: Delimiter and Char Search

### F-SIMD-01 (LOW) — AVX-512 path uses `simd.extract_msbs` on `u8x64`

**File:line:** `search/char_search.odin:73–96`

The AVX-512 path uses `simd.lanes_eq(chunk, c_vec)` followed by `simd.extract_msbs(cmp)` to get a 64-bit mask. `extract_msbs` on a `u8x64` maps to `vpmovmskb` (AVX2, 256-bit) followed by a 512-bit equivalent — on AVX-512BW this is `vpcmpeqb zmm + kmovq` which is the correct idiom. Odin's LLVM backend should emit `vpcmpeqb zmm, zmm, zmm; kmovq rax, k1` for the lanes_eq+extract_msbs combination. This is efficient.

The `char_search_select` function at `search/char_search.odin:167–183` correctly checks for `.avx512f in features && .avx512bw in features && .avx512vl in features` before selecting the AVX-512 path, and falls back to AVX2 or SSE2. The dispatch is done once at init and stored in `eng.dispatch.char_search` — correct per the dispatch-table memory note.

**One gap:** `char_search_select` does not check for `.avx512vl` in the selection for AVX-512 but the `@(enable_target_feature)` annotation requires `avx512vl`. This is consistent — the check includes it. No issue.

**Alignment:** Both AVX2 and AVX-512 implementations use `simd.from_slice` on a `[^]u8` pointer with no alignment guarantee. On Odin/LLVM, `from_slice` generates an unaligned load (`vmovdqu`/`vmovdqu512`). Modern Intel processors (Haswell+) handle unaligned SIMD loads at line-split cost only when they cross a 64-byte cache line boundary, which happens every 32 bytes on average for random data. This is acceptable but note that for a 1 MB decode buffer, most scans start at `local_read_offset` which is unlikely to be 32/64-byte aligned. No fix needed but worth noting.

**Impact tier:** LOW — char_search is not in the top profiled symbols; the delimiter scan shares the ~14.2% `parse_normal_record` budget

---

### F-SIMD-02 (LOW) — `char_search_simd128` tail is also scalar; no SWAR 8-byte fallback

**File:line:** `search/char_search.odin:128–136` (scalar tail of `char_search_simd128`)

Same pattern as the AVX2 tail (see F-06 above). The 16-byte SSE2 path's scalar tail covers 0–15 bytes. For short delimited fields or fixed-width records < 16 bytes, the entire search is scalar. A SWAR 8-byte word search (broadcast the delimiter byte to all 8 positions, XOR with the input word, test for zero byte via `(x - 0x0101010101010101) & ~x & 0x8080808080808080`) covers 8 bytes in 4 instructions with no conditional branch, beating scalar for the 1–7 byte tail.

**Impact tier:** LOW

---

## Section 4 — Memory Traffic

### F-MEM-01 (LOW) — `io_thread_ensure_buffer_space` compaction: `mem.copy` of unconsumed tail on every fill

**File:line:** `parser/io_thread.odin:236–268`

```odin
if read_offset^ > 0 {
    remaining := write_offset^ - read_offset^
    if remaining > 0 {
        mem.copy(&local_buf[0], &local_buf[read_offset^], remaining)  // memmove
    }
    read_offset^ = 0
    write_offset^ = remaining
}
```

Every time the decode buffer needs more space, the unconsumed tail (`remaining` bytes) is moved to the front. For a 1 MB decode buffer with a 200-byte fixed-width record, `remaining` is at most `decode_buf_size - 1 = 1 MB - 1 byte` on the first fill, dropping to ~200 bytes per subsequent fill. In steady state the compaction copies ~200 bytes per fill, which is fast. However, the number of fills is `file_size / decode_buf_size` (for compressed input), so for a 100 MB file this runs ~100 times — cheap.

For **uncompressed** (plaintext) input, `io_thread_copy_chunk` fills the entire decode buffer each time and `io_thread_ensure_buffer_space` compacts ~1 record of tail. Still cheap. No actionable optimization for the current gzip benchmark.

**Mechanism:** memmove overhead — already flagged and fixed for the large-file inflate-copy amplification bug (see memory note `perf-bottleneck-profile.md`). The current fix is correct: zlib feeds the contiguous ring span directly. The compaction memmove is a separate, bounded operation.

**Impact tier:** LOW — not measurable in the current gzip benchmark

---

### F-MEM-02 (LOW) — `row_writer_init` zeros only the null bitset, not the whole row

**File:line:** `writer/unsafe_row.odin:47–49`

```odin
if len(buffer) > 0 && writer.null_bitset_size > 0 {
    mem.zero(raw_data(buffer), min(len(buffer), writer.null_bitset_size))
}
```

Only the null bitset section is zeroed at init. The fixed slot area (8 bytes per field × N fields) is NOT zeroed. This is correct per the null-bitset invariant (memory note `unsafe-row-null-bitset-invariant.md`): typed writers write the slot exactly once without clearing the null bit; `row_writer_write_null` sets the bit and zeros the slot. There is no residual stale data because every field is written exactly once. The zero of the null bitset is the minimum necessary.

For a 140-column schema, `null_bitset_size = ceil(140/64) * 8 = 24 bytes` (3 × 64-bit words). Zeroing 24 bytes per row is essentially free (one to three stores). **No optimization needed.**

**Impact tier:** FALSE BOTTLENECK — already optimal

---

### F-MEM-03 (MED) — `ParseInstruction` struct size and cache behavior in the schedule loop

**File:line:** `blueprint/parse_schedule.odin:24–42`

`ParseInstruction` is a 64-byte struct (verify: `type_code`(1) + `precision`(1) + `scale`(1) + `_padding`(1) + `src_offset`(4) + `src_length`(4) + `dst_field`(4) = 16 bytes for the first 8 fields, then 4 pointers × 8 = 32 bytes of pointer fields, plus 4 × u32 = 16 bytes = 64 bytes total). Exactly one cache line.

For a 140-field schema, the schedule array is 140 × 64 = 8,960 bytes (~8.75 KB), which fits in L1 cache (typically 32–64 KB). Cache pressure from schedule traversal is not a concern at this scale.

**However:** each `ParseInstruction` carries `true_value_ptr`, `null_value_ptr`, and `format_ptr` — three pointers that are usually nil (only set for columns with custom true-values, null sentinels, or date formats). For the 18.7% hot function `parse_field_flat`, these pointer dereferences at lines 256 (`inst.null_value_len > 0`) and 307/325 (`inst.format_len > 0`) are taken only when non-nil. Since `null_value_len` and `format_len` are 0 for most columns, the guard is cheap. **No critical issue.**

---

### F-MEM-04 (LOW) — `batch_row_buffer` (4 MB) and `row_buffer` in same arena as hot parse state

**File:line:** `engine/engine.odin:326–327`

The 4 MB `batch_row_buffer` is allocated from the same bump arena as everything else, including the 8.75 KB schedule, the 1 MB `local_buf`, and the `EngineInstance` struct itself. The arena layout is determined by allocation order in `fixate_initialize`. If `batch_row_buffer` ends up adjacent to `local_buf`, writes to batch rows could evict cache lines holding the recently-decompressed decode buffer.

In practice, the Odin bump allocator packs in allocation order, and `local_buf` is allocated before `batch_row_buffer` (see `init_buffers_and_dec` called after `engine_row_buffer_init`). The two buffers are 1 MB and 4 MB respectively — they never share cache lines (they are MB-scale apart). **No false sharing.**

The `EngineInstance` struct itself is 1,888 bytes (estimate: ~32 fields × 8 bytes average + inline arrays for agg_defs/agg_states = ~64×48 + 64×64 bytes = ~7 KB). The `agg_defs` and `agg_states` inline arrays (`[MAX_AGGS=64]FixateAggDef` × 48 bytes = 3,072 bytes + `[64]AggState` × 40 bytes = 2,560 bytes) push the struct to ~7 KB. In non-aggregate mode these are dead weight, allocated but unused. For the common parse-only path, this does not cause cache pressure as long as the hot fields (`local_buf`, `local_read_offset`, `local_write_offset`, `dispatch`, `schedule`, `config`) are in the same or adjacent cache lines as the access pattern.

**Impact tier:** LOW — no actionable fix without profiling exact struct layout

---

## Section 5 — Ring Buffer RB1, IO Thread, Decode Buffer

### F-RB-01 (RESOLVED) — memcpy amplification bug: FIXED in commit 1058f27

**File:line:** `parser/io_thread.odin:28–56` (`io_thread_setup_stream_inputs`)

The prior bug (feeding the entire unread RB1 span including the wrapped tail into a `rb1_temp_buf` on every inflate step, causing ~hundreds-fold copy amplification) is confirmed **FIXED**. The current code feeds only the contiguous span (`capacity - read_idx` bytes) as a direct pointer into the ring's data region, with no temp buffer copy. The `rb1_temp_buf` field and arena reservation are deleted. Result: memcpy went from 44% to 0.3% of CPU at scale.

**Impact tier:** FALSE BOTTLENECK — already fixed; documented here for completeness.

---

### F-RB-02 (LOW) — `rb1_unread_data` and `rb1_space_available` each do 2 atomic loads

**File:line:** `ring_buffer/ring_buffer.odin:41–62`

Each of `rb1_unread_data` and `rb1_space_available` calls `atomic_load_explicit` twice (once for `write_ptr`, once for `read_ptr`). In `fixate_next_row_loop_step` (`main.odin:454`), `rb1_unread_data` is called each time `parse_next_record` fails to find a complete record — potentially many times per fill cycle. Each `atomic_load` with `.Acquire` is a load fence (or no-op on x86 TSO where all loads are acquire), so on x86 this is just two ordinary loads. On arm64 it is two `ldar` instructions.

For the tight parse loop, these two loads per failed `parse_next_record` are cheap. However, the `unread` value is loaded, passed to `io_thread_decompress_chunk`, which does NOT reload it — consistent.

**Impact tier:** LOW — two cache-line reads per fill iteration; not measurable against the parse budget

---

### F-RB-03 (CONFIRMED GOOD) — RB1 header false sharing: write_ptr and read_ptr on separate cache lines

**File:line:** `ring_buffer/ring_buffer.odin:18–28`

```odin
RingBuffer1Header :: struct {
    capacity:  i64,
    write_ptr: i64,
    _pad1:     [48]u8,   // pads write_ptr's cache line to 64 bytes
    read_ptr:  i64,
    _pad2:     [56]u8,   // pads read_ptr's cache line to 64 bytes
    eof:       i32,
    ...
}
```

`write_ptr` (producer) and `read_ptr` (consumer) are on separate cache lines — `write_ptr` is at offset 8, padded by `_pad1` (48 bytes) to fill the 64-byte line; `read_ptr` is at offset 64, padded by `_pad2` (56 bytes). This is correct: the producer (Scala `BackgroundReader`) writes `write_ptr` without invalidating the consumer's cache line holding `read_ptr`, and vice versa.

**Note:** `capacity` (offset 0) shares the producer's cache line with `write_ptr` (offset 8). Since `capacity` is read-only after init, this is fine — both the producer and consumer can cache it without coherence traffic.

**Impact tier:** CONFIRMED GOOD — no false sharing

---

### F-DEC-01 (CONFIRMED GOOD) — Decode buffer fixed at 1 MB is intentional

Per memory note `decode-buffer-fixed-1mb.md`: the 1 MB `local_buf` is a deliberate fixed size. Perf measurements showed inflate's CPU share rises monotonically from ~3.5% at 1 MB to ~5.5% at 16 MB due to L2 spill from larger sequential inflate output. The current code passes `decode_buf_size` from Scala to native, and the Scala side sets it to 1 MB.

**Impact tier:** FALSE BOTTLENECK — correctly sized; do not increase.

---

## Section 6 — Panama Boundary

### F-PANAMA-01 (CONFIRMED GOOD) — Batch downcall via `fixate_next_rows` is marked trivial/isTrivial

**File:line:** `main.odin:530–582` (`fixate_next_rows`)

The batch path `fixate_next_rows` fills `out_row_ptrs` and `out_row_sizes` in bulk (up to `max_rows` per call, bounded by the 4 MB `batch_row_buffer`). The Scala side marks this downcall as "trivial" (non-blocking), eliminating the JVM's native-frame safepoint overhead. The memory note confirms downcalls are batched — the Panama boundary is not a bottleneck.

`fixate_next_rows` returns -2 when stalled with 0 rows (RB1 empty), causing the Scala side to call `fixate_wait_for_data` (a separate blocking downcall). This correctly separates the trivial parse call from the blocking park, keeping the isTrivial annotation valid.

**One observation:** The batch buffer is 4 MB and `max_row_size` is `calculate_max_row_size(blueprint) + 65536`. For a 140-column fixed-width schema, `max_row_size` ≈ 140 × 8 + null_bitset(24) + variable(strings) + 65536 bytes. The batch loop terminates when `batch_row_buffer_remaining < max_row_size` (line 549), so in the worst case only 1 row fits in the batch buffer if max_row_size is large. This is not a Panama issue but a batch efficiency issue — the Scala caller controls `max_rows`.

**Impact tier:** FALSE BOTTLENECK — confirmed not a bottleneck

---

### F-PANAMA-02 (LOW) — Per-row `out_row_ptrs[i]` write in the batch loop adds a store per row

**File:line:** `main.odin:565–566`

```odin
out_row_ptrs[rows_parsed] = uintptr(raw_data(engine_inst.batch_row_buffer)) + uintptr(engine_inst.batch_write_offset)
out_row_sizes[rows_parsed] = row_size
```

The base address `raw_data(engine_inst.batch_row_buffer)` is recomputed every row. This is a pointer dereference into the slice header each iteration. Hoisting `batch_base := uintptr(raw_data(engine_inst.batch_row_buffer))` before the loop saves one load per row. Minor.

Also, the `batch_write_offset` alignment `(int(row_size) + 7) & ~int(7)` (line 569) is correct — 8-byte aligns each row. This is a bitwise AND, cheap.

**Impact tier:** LOW — the store to `out_row_ptrs`/`out_row_sizes` is one cache miss per row into JVM-controlled memory; unavoidable

---

## Section 7 — Build Flags and Auto-Vectorization

### F-BUILD-01 — No explicit target CPU microarch; misses AVX2 auto-vectorization of scalar loops

**File:line:** `fixate-core/Makefile:11`

```makefile
ODIN_FLAGS=-o:speed -no-bounds-check -disable-assert
```

The Makefile uses `-o:speed` (equivalent to LLVM `-O3`) but does NOT pass a `-target-features` flag for the host CPU. Odin's default backend target may not enable AVX2 instruction generation for scalar loops (like `trim_space_bytes` or the decimal digit accumulator), even on a machine where AVX2 is available and `char_search_avx2` is selected at runtime via `@(enable_target_feature)`.

**Impact:** Scalar loops that the LLVM auto-vectorizer could vectorize (e.g. the whitespace scan in `trim_space_bytes`, the `mem.zero` null-bitset zero, the Latin-1 to UTF-8 transcoder in `unsafe_row.odin:227–239`) may emit SSE2/scalar code instead of AVX2. The `@(enable_target_feature)` annotation on individual procedures opts them into AVX2 but the rest of the codebase gets baseline x86-64 codegen.

**Fix:** Add `-microarch:native` (or equivalent Odin flag) to the Makefile for the production build. This tells LLVM the target is the host CPU and enables its full feature set for auto-vectorization. The cross-compile targets (`libfixate_core_arm64.so`, etc.) should not use `-microarch:native` and currently don't.

**Caveat:** The production `.so` is loaded at runtime by the JVM, which may be running on a different machine. If Fixate is always deployed on x86-64 with AVX2 (which is safe to assume for any datacenter CPU manufactured after 2013), using `-microarch:x86-64-v3` (AVX2 baseline) is a safe and portable improvement over the current default.

**Confirm with perf:** Compare `objdump -d libfixate_core.so | grep -c ymm` (AVX2 register usage) before and after adding `-microarch:native`. Also `perf stat -e fp_arith_inst_retired.256b_packed_single` to count 256-bit SIMD throughput.

---

### F-BUILD-02 — No LTO (link-time optimization) across the Odin package boundary

**File:line:** `fixate-core/Makefile:31`

```makefile
odin build src -build-mode:shared -out:libfixate_core.so $(ODIN_FLAGS) -extra-linker-flags:"$(ZLIB_STATIC) -lpthread"
```

Odin compiles the entire `src` package tree in a single compilation unit (all `.odin` files are compiled together by `odin build src`). This means Odin's own inliner can see across all `.odin` files — `parse_field_flat`, `parse_long_fast`, `trim_space_bytes`, etc. are all in the same LLVM module and are eligible for inlining. The `-extra-linker-flags` only links zlib-ng statically; there is no separate object file boundary within the Odin code. **LTO is not needed** because the entire Odin source is one translation unit. The zlib-ng `.a` is a separate boundary, but its entry points (`inflate`, etc.) are not performance-critical (0.6% of CPU).

**Impact tier:** NOT APPLICABLE — Odin's compilation model already provides whole-program optimization within the `.odin` source tree.

---

## Section 8 — Data Layout and Miscellaneous

### F-LAYOUT-01 (LOW) — `EngineConfig.compressed` is a `bool` at offset 6, not a hot-checked field

**File:line:** `engine/engine.odin:47`

`config.compressed` (line 47) is checked in `fixate_next_row_loop_step` at `main.odin:465` on every fill iteration. It is a `bool` at byte offset 6 within `EngineConfig`. Since `EngineConfig` is embedded by value in `EngineInstance` (offset ~72 from the start of the struct), `config.compressed` is at a fixed, predictable address and is almost certainly L1-cached for the entire partition scan. Not a performance issue.

---

### F-LAYOUT-02 (LOW) — `agg_defs` and `agg_states` inline arrays bloat `EngineInstance` for non-aggregate use

**File:line:** `engine/engine.odin:147–225`

`agg_defs: [MAX_AGGS=64]FixateAggDef` (64 × 48 = 3,072 bytes) and `agg_states: [MAX_AGGS]AggState` (64 × 40 = 2,560 bytes) are inline in `EngineInstance`, adding ~5.6 KB to the struct even when `agg_mode == false`. This pushes the struct size to approximately 7–8 KB, crossing multiple cache pages. For the common non-aggregate parse path, the hot fields (`config`, `dispatch`, `schedule`, `local_buf`, offsets, flags) are all in the first 512–1024 bytes of the struct and should be in L1 cache. The `agg_defs`/`agg_states` arrays are beyond the hot fields and will not pollute the L1 cache during normal parsing.

**Impact tier:** LOW — the arrays are not accessed in the non-aggregate hot path; L1 footprint of hot fields is bounded

---

### F-ATTEN-01 — `validate_record_bounds` loop in non-`fixed_bounds_safe` mode

**File:line:** `parser/record_parser.odin:149–169`

When `fixed_bounds_safe == false` (delimited mode or when any field's bounds are not statically provable), `validate_record_bounds` iterates all `field_count` fields on every record. This is O(N_fields) per record. For a 140-column schema in delimited mode, this is 140 comparisons per record before any field is parsed. The loop is a simple index comparison with a `continue` for special fields — likely auto-vectorized by LLVM into a few SIMD comparisons.

In the benchmark (fixed-width gzip), `fixed_bounds_safe == true` and this loop is bypassed (`if engine.fixed_bounds_safe do return true` at line 154). **No issue for the primary benchmark path.**

For delimited mode users, this is a potential concern at high field counts. A precomputed `max(src_offset + src_length)` across all fields would reduce the per-record check to a single comparison. This optimization is only relevant when `fixed_bounds_safe == false`.

**Impact tier:** LOW (benchmark) / MED (delimited mode with many fields)

---

## False Bottlenecks (Profile-Exonerated)

The following areas are **NOT bottlenecks** per the ground-truth profile and can be dismissed without further investigation:

1. **zlib/inflate decompression** — 0.6% CPU, negligible. The 30:1 compression ratio for space-padded fixed-width data means almost no actual work per input byte.
2. **Panama JNI/downcall overhead** — downcalls are batched via `fixate_next_rows`; the isTrivial annotation removes safepoint overhead. Not visible in the profile.
3. **RB1 ring buffer false sharing** — `write_ptr` and `read_ptr` are on separate cache lines (`_pad1`/`_pad2`). Not a bottleneck.
4. **Arena bump allocator** — all allocations happen at init time; zero allocations on the hot path. Not a bottleneck.
5. **`row_writer_init` null bitset zero** — only 24 bytes (3 words) for a 140-field schema. Free.
6. **`check_in_filter` linear scan of In-set** — only invoked when a filter is configured; not on every record in the common case.
7. **`memcpy` amplification in inflate** — fixed in commit 1058f27; confirmed 0.3% in the large-file profile.
8. **`fixed_bounds_safe` branch in `parse_next_record_fixed`** — a single compare per record; not measurable.
9. **`rb1_unread_data` atomic loads** — two acquire-loads per fill cycle on x86 TSO are plain loads; not measurable.

---

## Summary: Ranked Actionable Findings

| Priority | Finding | Estimated parse budget impact | File:line |
|----------|---------|-------------------------------|-----------|
| 1 | **SWAR trim for fixed-width fields** (F-04): replace scalar `trim_space_bytes` with a word-load SWAR scan for fields ≤ 8 bytes | ~3–8% of the 18.7% `parse_field_flat` budget | `writer/integer_parser.odin:83–95` |
| 2 | **Precompile datetime format strings** (F-08): compile `format_ptr` once at schedule-build time to a `FormatOp` slice; eliminate per-value format string scanning | ~all of `interpret_pattern`'s contribution to the 18.7% budget for Date/Timestamp columns | `datetime/datetime.odin:153–358`, `blueprint/parse_schedule.odin:24–42` |
| 3 | **Direct `parse_long_fast` call in integer cases** (F-02): bypass the indirect dispatch for integer types on little-endian targets to let LLVM inline the SWAR path | ~2–5% of `parse_field_flat` budget (integer columns) | `writer/field_parsers_flat.odin:274–304` |
| 4 | **`-microarch:x86-64-v3` build flag** (F-BUILD-01): enable AVX2 auto-vectorization for scalar loops throughout the codebase | unknown until measured; likely 1–5% total | `fixate-core/Makefile:11` |
| 5 | **Hoist `has_special` branch outside field loop** (F-05): split `parse_normal_fields` into special/no-special paths | < 1% but free | `parser/record_parser.odin:554–566` |
| 6 | **Clinger mantissa SWAR** (F-09): apply 8-digit SWAR to `parse_f64_fast` mantissa accumulation | measurable only if float columns are numerous | `writer/integer_parser.odin:46–62` |
| 7 | **Decimal overflow-guard hoisting** (F-07): skip the per-digit divide for the first N-2 digits | small fraction of 8.3% `parse_decimal_fast` budget | `decimal/decimal_parser.odin:169,177` |

### How to confirm each with `perf`

- **F-04 (trim SWAR):** `perf annotate parse_field_flat` — scalar loop density in the trim prologue. Before/after instruction count with `perf stat -e instructions`.
- **F-08 (datetime precompile):** `perf annotate interpret_pattern` — instruction density proportional to format length. `perf record -g` callgraph from `parse_field_flat` to measure `interpret_pattern`'s share.
- **F-02 (direct parse_long):** `perf annotate parse_field_flat` — look for `callq *%reg` indirect call in integer case arms. `perf stat -e branch-misses` before/after.
- **F-BUILD-01 (microarch):** `objdump -d libfixate_core.so | grep -c ymm` for YMM register count; `perf stat -e fp_arith_inst_retired.256b_packed_single`.
- **F-07 (decimal overflow):** `perf annotate parse_decimal_generic` — look for `imulq` reciprocal-multiply sequences in the digit accumulation inner loop.
- **General:** After any change, run the full-schema benchmark at scale (12 × 1.2 GB, 12-way) and compare wall time. Confirm with `perf stat -e cycles,instructions,cache-misses,branch-misses`.
