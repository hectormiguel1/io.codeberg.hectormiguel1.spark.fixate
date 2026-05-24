# Fixate ODIN Engine — Performance Audit (Opus)

Date: 2026-05-24. Scope: `fixate-core/src` ODIN engine. **READ-ONLY** analysis; no source, build,
or benchmark was touched.

## Ground truth this audit is anchored to

From the established perf profile (`perf-bottleneck-profile.md`), the full-parse benchmark
(140-col fixed-width, gzip, `local[*]`) splits roughly:

- ~48.5% `[JIT]` — JVM/Spark plumbing, `foreach`/`count`, UnsafeRow consumption, Panama stubs.
- ~44.6% `libfixate_core.so` parse: `parse_field_flat` 18.7%, `parse_normal_record` 14.2%,
  `parse_decimal_fast` 8.3%, `write_array_struct_element_flat` 2.8%.
- `inflate*` ~0.6% — negligible.

So the budget to attack is the **~44% native parse**, and because it is ~44% of the whole, even a
large native win is ~halved at the total level. Everything below is sized against that 44%.

All impact tiers are estimates **to be confirmed with perf** (per the project rule: claims must be
perf-backed, not assumed). Each finding states exactly which counter/annotation confirms it.

---

## RANKED TOP FINDINGS

1. **[HIGH] Build target is generic baseline x86-64 (SSE2), so the whole parse budget runs un-vectorized / no BMI.** The `-o:speed` flags carry no `-microarch:native` / `-target-features`. Only the `@(enable_target_feature)` char-search procs get AVX2/512; `parse_field_flat`, the SWAR int kernel, float, decimal — the actual 44% — compile to baseline. (Finding A)
2. **[HIGH] Decimal parser is the single most expensive kernel per byte (8.3%) and is fully scalar with a hardware divide in the per-digit overflow guard.** No SWAR, divide-by-10 on the hot i64 path. (Finding F)
3. **[MED-HIGH] `parse_field_flat` dispatches every scalar field through an indirect proc pointer (`eng.dispatch.parse_long/parse_f64/parse_decimal`), defeating inlining of the cheap integer path.** 18.7% self-time; the int path is short enough that the indirect call + no-inline is a real fraction of it. (Finding B)
4. **[MED] Per-field redundant work inside the hot loop: `trim_space_bytes` re-scans both ends of every field, `is_field_null` runs even when no null config is set, and the type `#partial switch` is a per-field branch that could be a precompiled per-instruction kernel pointer.** (Finding C, D)
5. **[MED] `validate_record_bounds` + `determine_record_type` + `has_special` recompute per record what is constant for the whole run.** Per-record branch/though mostly hoisted, `determine_record_type` still re-derives indices and re-trims. (Finding E)
6. **[MED] Float fast path divides by `POW10_F64[scale]` (division, not the faster multiply-by-reciprocal) and falls back to full `strconv` for any exponent / >15 digit / scale>22 — and re-scans from byte 0 on fallback.** (Finding G)
7. **[LOW-MED] Date/Timestamp general pattern matcher re-parses the format string token-by-token for every value** (no precompiled token program). Only matters for date/ts-heavy schemas. (Finding H)
8. **[LOW] SWAR int path only consumes 8 digits when `>=8` remain and bails the whole SWAR block on first non-digit; could be widened and the digit-validity test fused.** (Finding I)
9. **[LOW] UnsafeRow writer does one 8-byte store per field via a recomputed `slot_offset`; fine, but the null-bitset zeroing in `row_writer_init` re-zeros the whole bitset each row.** (Finding J)
10. **[LOW / confirmed-NOT-a-bottleneck] Decompression copy path, RB1 ring, 1MB decode buffer, Panama boundary** — explicitly de-prioritized; see "Do NOT chase" section. (Finding K)

---

## DETAILED FINDINGS

### Finding A — [HIGH] Generic baseline build target leaves the 44% parse un-vectorized
**Where:** `fixate-core/Makefile:11` — `ODIN_FLAGS=-o:speed -no-bounds-check -disable-assert`. No
`-microarch:native`, no `-target-features:...`.

**Cost / mechanism:** Odin (LLVM) defaults the shared-lib target to a generic x86-64 baseline
(SSE2, no AVX2, no BMI2, no `lzcnt`/`tzcnt`-as-`tzcnt`, no `popcnt`). The SIMD char-search is safe
because each variant is gated by `@(enable_target_feature="avx2"/"avx512...")` (`char_search.odin:30,72`)
and selected at runtime. But **everything else** — `parse_field_flat`, the SWAR int fold
(`integer_parser.odin:122-127`), `parse_f64_fast`, the entire decimal parser, the date interpreter,
the UnsafeRow stores — is compiled for baseline. Consequences:
- LLVM cannot auto-vectorize the per-field loops or the `latin1_to_utf8` / trim scans with AVX2.
- `intrinsics.count_trailing_zeros` (used in char-search) and any bit ops legalize without BMI.
- The SWAR multiply chains run fine on baseline but the compiler can't widen anything.

Because this multiplies across the **entire** 44% parse budget rather than one kernel, it is the
highest-leverage single change.

**Suggested change:** Add `-microarch:native` (or a chosen floor like `-microarch:x86-64-v3` for a
portable AVX2/BMI2 baseline) to the release `ODIN_FLAGS`. Keep the runtime SIMD dispatch as the
portability fallback for char-search, but let the scalar kernels benefit from the wider ISA. Verify
the deployment hosts actually support the chosen level (the `cpu_features()` check already implies
AVX2/AVX-512 are present at runtime). Also evaluate `-no-bounds-check` is already on (good) and
consider whether Odin exposes an LTO/`-thread-count` knob — confirm with `odin build -help`.

**Confirm with perf:**
- `perf stat -e instructions,cycles,fp_arith_inst_retired.256b_packed_single` on the parse phase
  before/after; vectorized stores show up as 256b-packed activity.
- `perf annotate parse_field_flat` / `parse_decimal_fast` — baseline build shows scalar `mov`/`imul`;
  a `-microarch:native` build should show `vmovdqu`/`tzcnt` and folded loads. Compare IPC
  (`instructions/cycles`) — expect IPC up on the same instruction count, or fewer instructions.
- This is a build-flag change, so the cleanest confirmation is two `perf record` captures (baseline
  vs native) with self-time attributed by symbol; the parse symbols should shrink proportionally.

---

### Finding B — [MED-HIGH] Indirect dispatch defeats inlining of the cheap integer path
**Where:** `field_parsers_flat.odin:274,282,290,298,315,333,342,354` — every scalar numeric field
calls `eng.dispatch.parse_long(trimmed)` / `parse_f64` / `parse_decimal` through the `Dispatch`
proc-pointer struct (`engine.odin:134-139`, populated in `main.odin:187-192`).

**Cost / mechanism:** The dispatch table is the right pattern for the *expensive* float/decimal
kernels (the memory note explicitly accepts the indirect-call cost there). But for **integer**
columns — the common fixed-width case — `parse_long_fast` is short (sign, SWAR-or-scalar loop) and
the indirect call (a) costs a load + indirect branch the predictor must learn, and (b) **prevents
LLVM from inlining the parser into `parse_field_flat`**, so the bounds-check constant-folding (the
`val < -128 || val > 127` etc. immediately after) cannot fuse with the parse, and `trimmed`'s
`len`/`ptr` must be materialized into registers across the call. `parse_field_flat` is 18.7%
self-time; a meaningful slice of that is call overhead + the lost fusion on the hottest (int) arm.

**Suggested change:** Keep the indirect dispatch for `parse_f64`/`parse_decimal`, but give the
integer path a direct, inlinable call: either call `wr.parse_long_fast` directly from the int/short/
byte/long/date(int) arms (it already has a scalar fallback selectable for non-x86 via build-time
`when`), or mark `parse_long_fast` `#force_inline` and route the dispatch pointer at it for the rare
non-x86 case. The memory note's stated trade-off ("indirect call can block inlining of the cheap
integer path, but they prefer uniform dispatch; the real target is float/decimal") means this is a
*known* accepted cost — re-measure whether it's still worth it now that parse is the bottleneck.

**Confirm with perf:**
- `perf annotate parse_field_flat` — look for a `call *%rXX` (indirect) in the integer arms and the
  spill/reload of `trimmed.len`/`.ptr` around it.
- `perf stat -e br_inst_retired.near_call,br_misp_retired.indirect` — indirect-call count should be
  ~1 per scalar field; mispredicts on a mixed-type schema indicate the BTB churns.
- Build a one-off variant calling `parse_long_fast` directly (separate experiment branch) and
  compare `parse_field_flat` self-time.

---

### Finding C — [MED] `trim_space_bytes` re-scans every field's whitespace on every row
**Where:** `field_parsers_flat.odin:242` (`trimmed = trim_space_bytes(record[start:start+length])`),
called for *every* scalar field of *every* row; impl at `integer_parser.odin:83-95`.

**Cost / mechanism:** Two scalar byte loops (leading + trailing) per field. For fixed-width data
the fields are space-padded, so the trailing loop walks the full pad width every time — e.g. a
20-char field holding "42" scans ~18 trailing spaces. At 140 columns × N rows this is a large scalar
byte traffic that the baseline build (Finding A) does not vectorize. It is also redundant with the
numeric parsers, which separately re-validate digits.

**Suggested change:** (1) After Finding A, the trim loops auto-vectorize. (2) For numeric columns,
the parsers (`parse_long_fast`, decimal) already tolerate/handle surrounding context — consider a
trim that only strips leading spaces for the SWAR path and lets the parser stop at the first
non-digit, avoiding the trailing scan. (3) For fixed-width, the pad side is known per column
(left/right justified) — a per-instruction "trim direction" flag could skip one of the two loops.

**Confirm with perf:** `perf annotate` on `parse_field_flat` (trim is `#force_inline`d into it) — the
two `cmp $0x20`/`je` byte loops will be hot lines; count their sample share. `perf stat -e
mem_inst_retired.all_loads` before/after a trim change.

---

### Finding D — [MED] `is_field_null` and the per-column sentinel run on every field even when unconfigured
**Where:** `field_parsers_flat.odin:243` (`is_field_null`), `:256` (per-column `null_value_len`
sentinel `mem.compare`). `is_field_null` at `field_parsers.odin:18-29`.

**Cost / mechanism:** `is_field_null` is `#force_inline`, but it still tests `blank_as_null` and
`null_guard_len > 0` per field. When neither is configured (common), these are two loads + branches
per field that are loop-invariant for the whole run. The per-column sentinel check at `:256` is
guarded by `inst.null_value_len > 0` so it's cheap when unused, but the `is_field_null` call is
unconditional.

**Suggested change:** Hoist a single engine-level boolean `has_null_rules := blank_as_null ||
null_guard_len>0` (computed once at init, like `fixed_bounds_safe`) and gate the `is_field_null`
call on it, mirroring the `has_special` hoist already done in `parse_normal_fields:555`. This makes
the no-null-config path a single predictable branch per field instead of two loads + compares.

**Confirm with perf:** `perf annotate parse_field_flat` — the `blank_as_null`/`null_guard_len`
loads from the `config` struct per field; `perf stat -e mem_load_retired.l1_hit` (config line is hot
but the loads still issue). Confirm branch is well-predicted via `br_misp_retired.all_branches`.

---

### Finding E — [MED] Per-record overhead: `determine_record_type` + bounds re-derivation
**Where:** `record_parser.odin:39-60` (`determine_record_type`), `:149-169`
(`validate_record_bounds`), `:695-718` (`parse_single_record`).

**Cost / mechanism:** Per record (14.2% in `parse_normal_record`):
- `determine_record_type` re-reads `record_type_col_idx`, and when set, re-slices + `trim_space_bytes`
  the type column — a second trim of a field that the field loop will trim again. In the common
  benchmark (no record-type column) it's a single branch + the `lines_parsed < skip_header_lines`
  compare, cheap.
- `validate_record_bounds` short-circuits via `fixed_bounds_safe` (good — `:154`), so in the
  fixed-width benchmark it's `len(record)!=record_length` then return. Fine.
- `parse_single_record` increments `lines_parsed` and branches on header/trailer/T every record.

The `fixed_bounds_safe` fast path is already well done. The residual is `determine_record_type`'s
re-trim when a record-type column is configured (not the benchmark's case) and the unconditional
function-call structure (these are separate non-inlined procs per record).

**Suggested change:** When no record-type column and `skip_header_lines==0` and `skip_trailer_lines==0`
(the steady state after the header), route directly to `parse_normal_record` and skip
`determine_record_type` entirely — a hoisted `is_plain_data_stream` flag. The header lines are a
tiny prefix; pay the classification only until `lines_parsed >= skip_header_lines`.

**Confirm with perf:** `perf annotate parse_normal_record` / `parse_single_record` — sample share of
the `determine_record_type` call and the `lines_parsed`/`skip_header_lines` compares. `perf record`
self-time on `determine_record_type` as its own symbol.

---

### Finding F — [HIGH] Decimal parser: 8.3% self-time, scalar, hardware-divide per digit
**Where:** `decimal/decimal_parser.odin` — `accumulate_single_digit:169,177`
(`state.accum > (max_val - T(digit_val)) / 10`), `decimal_accumulate_digits:200-216` (per-byte loop),
`decimal_apply_padding:233-240`.

**Cost / mechanism:** `parse_decimal_fast` is 8.3% of the whole — the heaviest per-byte kernel.
Issues:
1. **Hardware divide in the overflow guard, per digit.** `(max_val - digit)/10` is a `div` (or
   `idiv`) on the critical path of every accumulated digit. Even on the i64 fast path (`precision<=18`)
   this is ~20-40 cycle latency that serializes the digit loop. The constant `max_val/10` could be
   precomputed once (it's `max_val` divided by a literal 10 → a multiply-by-reciprocal LLVM already
   does for a *constant* divisor, but here `max_val` is a parameter, so it may emit a real `div`).
2. **No SWAR.** Unlike `parse_long_fast`, the decimal path consumes one byte at a time with a branch
   per char (`'.'`? digit? else). Fixed-width decimal fields (prices, amounts) are the bulk of
   financial schemas.
3. **Per-digit branching** for `dot_seen`, `decimals_count <= scale`, `== scale+1`, significant-digit
   tracking — a lot of dependent branches per byte.

**Suggested change:**
- Hoist the overflow bound: the guard only matters near the type max; for `precision<=18` with a
  known digit budget, the accumulator *cannot* overflow i64 within `precision` digits (same argument
  `parse_long_fast` uses for `<=18` digits). Precompute `limit = 10^precision` (already done at
  `:322`) and **drop the per-digit divide** — only the final `accum >= limit` check is needed when
  `precision<=18`, exactly mirroring the integer fast path's "18 digits can't overflow" reasoning.
- Add a SWAR digit-fold for the integer part (reuse `swar_all_digits`/`parse_8_digits_swar` from
  `integer_parser.odin`) when the field has no dot in the first 8 bytes.
- After Finding A (native build), the byte loop also gets better codegen.

**Confirm with perf:**
- `perf annotate parse_decimal_fast` — look for `div`/`idiv` inside the digit loop; that single
  instruction's sample share is the prize.
- `perf stat -e arith.divider_active` (or `cycles` with `int_div` events on the uarch) on a
  decimal-heavy schema; divider occupancy quantifies #1.
- Compare `parse_decimal_fast` self-time on a decimal-heavy vs decimal-free schema to isolate it.

---

### Finding G — [MED] Float fast path uses division and a from-scratch fallback
**Where:** `integer_parser.odin:28-71` (`parse_f64_fast`). Division at `:66` (`f = f / POW10_F64[scale]`);
fallback to `strconv.parse_f64` at `:59,70`.

**Cost / mechanism:**
1. **`f / POW10_F64[scale]` is an FP divide** (~14-20 cycle latency, not pipelined well). Multiplying
   by a precomputed reciprocal `INV_POW10[scale]` is faster — but **not bit-identical** (the comment
   at `:64-68` correctly relies on exact division for correct rounding). So this is a correctness/
   speed trade: a reciprocal-multiply table would need a verified-equal proof or an acceptance of
   ULP differences. Lower priority than decimal because the divide is once per value (not per digit).
2. **Fallback re-scans from byte 0.** On any exponent char, >15 digits, or scale>22, it calls
   `strconv.parse_f64(string(s))` — re-parsing the whole field after already walking it. For data
   with scientific notation this doubles the scan. The fast loop could hand off its cursor/state.
3. The digit loop itself is scalar (no SWAR) — same as decimal; Finding A helps.

**Suggested change:** (a) Leave the divide unless a reciprocal table can be proven equal (it likely
can for scale where both operands are exact, but verify against `strconv` over the domain). (b) For
the fallback, at minimum it's correct; only optimize if perf shows the float kernel is hot AND the
data has many exponent forms. (c) SWAR the mantissa digit fold.

**Confirm with perf:** `perf annotate parse_f64_fast` — the `divsd` line and (if data has exponents)
the `call strconv.parse_f64`. `perf record` self-time on `parse_f64_fast` vs `strconv` — if `strconv`
shows up, the fallback is firing often (exponent-heavy data) and #2 matters.

---

### Finding H — [LOW-MED] Date/Timestamp interpreter re-parses the format per value
**Where:** `datetime/datetime.odin:153-358` (`interpret_pattern`), called per value from
`field_parsers_flat.odin:307,325` and `aggregate.odin:117,130`. `split_tz_suffix:368-408` scans for
a NUL per value too.

**Cost / mechanism:** `interpret_pattern` walks the **format string** token-by-token for every single
value — counting run lengths (`for ... format[fi]=='y'`), re-classifying each token, re-deciding
min/max digit counts — work that is identical for every row of a given column. `split_tz_suffix` also
linearly scans the whole format for a NUL on every `parse_date`/`parse_timestamp` call. For a
date/timestamp-heavy schema this is pure per-row waste; for the benchmark (mostly numeric/string)
it's marginal, hence LOW-MED.

**Suggested change:** Precompile the format once per column into a small "token program" (array of
`{kind, width, literal_byte}`) at schedule-build time (`parse_schedule.odin` / blueprint), stored on
the `ParseInstruction`. The per-value parser then executes a flat opcode list — no run-length
counting, no NUL scan (the const-TZ offset is resolved once and stored on the instruction). This also
removes the repeated `split_tz_suffix` scan.

**Confirm with perf:** `perf record` self-time on `interpret_pattern` / `split_tz_suffix` on a
date-heavy schema; `perf annotate interpret_pattern` shows the token-counting inner `for` loops. On
the numeric benchmark these symbols should be near-zero (confirming LOW priority there).

---

### Finding I — [LOW] SWAR integer path width / fusion
**Where:** `integer_parser.odin:154-167` (SWAR block + scalar tail), `swar_all_digits:112-115`,
`parse_8_digits_swar:122-127`.

**Cost / mechanism:** The SWAR loop processes 8 digits per iteration only while `len(s)-idx >= 8`,
then a scalar tail. For a 1-7 digit field (very common) the SWAR block never runs and it's pure
scalar. The `swar_all_digits` validity test and the fold are two separate passes over the same word.
This is already a good kernel (it's why int isn't a top cost) — the residual is the short-field case
falling to scalar and the un-fused validate+fold. Low impact: the int parse isn't called out as a
dominant symbol.

**Suggested change:** Minor — consider a masked SWAR for the 1-7 digit tail (load 8 bytes with a
length mask), and fuse the validity check into the fold (compute the fold, detect non-digit from the
same word). Only worth it if perf shows the scalar tail hot.

**Confirm with perf:** `perf annotate parse_long_fast` — sample share of the scalar tail loop vs the
SWAR block tells you the field-length distribution. If the tail dominates, fields are short and SWAR
isn't helping.

---

### Finding J — [LOW] UnsafeRow writer per-field stores and per-row bitset zeroing
**Where:** `unsafe_row.odin:34-50` (`row_writer_init` zeros the whole null bitset every row),
typed writers `:104-199` (each recomputes `slot_offset = null_bitset_size + field_idx*8`).

**Cost / mechanism:** The null-bitset invariant (writers don't clear bits, init zeros once) is
already a documented win (memory note). Remaining: `row_writer_init` `mem.zero`s the bitset for
**every** row (`:47-49`); for a 140-col schema that's 24 bytes/row — small but on the critical path,
and the batch path reuses one big buffer so most of it could be init'd differently. The typed stores
each recompute `slot_offset` from `null_bitset_size` (a load) + `field_idx*8`; since fields are
written in `dst_field` order, a running pointer would avoid the per-field multiply+add. These are
genuinely LOW (single stores, well-predicted), listed for completeness.

**Suggested change:** Marginal. The per-field `slot_offset` could be a running cursor advanced by 8,
but the multiply-add is cheap and Finding A may fold it. The per-row bitset zero is unavoidable for
correctness unless the fixed-section write order guarantees coverage. Do not prioritize.

**Confirm with perf:** `perf annotate` on the write_* procs — if any shows meaningful self-time it's
the `mem.zero` in init; otherwise ignore. The profile already shows these are not top symbols.

---

### Finding K — DO NOT CHASE (looks like a bottleneck, profile says it isn't)
These are explicitly de-prioritized; spending the parse budget here is wasted:

- **Decompression / `inflate`** — ~0.6% in the profile. The 30:1 gzip (mostly pad spaces)
  decompresses almost free. `io_thread_decompress_chunk` / `io_thread_setup_stream_inputs`
  (`io_thread.odin:28-145`) already fixed the memcpy-amplification bug (feeds zlib the *contiguous*
  RB1 span, no temp copy). Confirm it stays low with `perf record` self-time on `inflate*` and
  `__memmove_*` — both should be ~0%.
- **1MB decode buffer (`local_buf`)** — deliberately fixed; the perf sweep showed *bigger is slower*
  (inflate L2 spill: ~3.5%@1MB → 5.5%@16MB). Do not "tune up". Confirm via the same inflate-share
  sweep if ever revisited.
- **RB1 ring / semaphores / false sharing** — `RingBuffer1Header` already pads `write_ptr`/`read_ptr`
  onto separate cache lines (`ring_buffer.odin:18-28` `_pad1[48]`/`_pad2[56]`). The parser parks on
  `rb1_sem` (no busy-spin); `empty_stalls_*` is the starvation meter. The profile is parse-bound, not
  stall-bound — confirm `empty_stalls_count` is ~0 in `fixate_get_metrics` rather than optimizing the
  ring. (One nit: `_pad1` is 48 bytes after an 8-byte `capacity`+8-byte `write_ptr` = the 64-byte
  line is shared by `capacity`+`write_ptr`; since `capacity` is read-only after init this is fine.)
- **Panama boundary** — `fixate_next_rows` (`main.odin:529-582`) batches rows into one contiguous
  buffer and returns ptr/size arrays; the prior commit bulk-reads ptr/size arrays into JVM arrays.
  The downcall is per-batch, not per-row. The ~48% JVM time is Spark's UnsafeRow consumption, not the
  boundary. Confirm: `perf` self-time on `fixate_next_rows` itself should be small relative to the
  parse symbols it calls.
- **`pre_touch_arena`, `mem.zero` of guard, filter copies, schedule build** — all one-time init
  (`main.odin`, `engine.odin`), not per-row. Ignore for hot-path perf.

---

## Cross-cutting recommendation order (perf-gated)

1. Finding A (build target) — one flag, multiplies across the whole 44%. Confirm with two perf
   captures (baseline vs `-microarch:native`) and `fp_arith_inst_retired.256b_*`.
2. Finding F (decimal divide-per-digit) — biggest single-kernel win; confirm divider occupancy.
3. Finding B (int dispatch inlining) + Finding D (null-rule hoist) + Finding C (trim) — all in
   `parse_field_flat` (18.7%); confirm with `perf annotate`.
4. Finding E (skip classification in steady state) — `parse_normal_record` (14.2%).
5. Findings G/H/I/J — only if perf shows the relevant data shape makes them hot.

Each step: re-`perf record`, re-attribute self-time by symbol, and verify the targeted symbol shrank
before moving on (the project rule: wall-clock can mislead; the divide and the un-vectorized scans
will show in `perf annotate`, not in a stopwatch).
