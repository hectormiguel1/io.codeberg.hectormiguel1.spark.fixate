# Fixate ODIN Engine — Performance Audit Relay (Sonnet)

**Date:** 2026-05-24
**Auditor:** Claude Sonnet 4.6 — Escalation Relay (Stage 1)
**Role:** Validate/refute/re-size Haiku's findings (pass 1 + pass 2) against source,
then escalate deeper findings for Opus review. READ-ONLY; no source modified.

**Profile ground truth (anchoring all impact tiers):**
- `parse_field_flat` 18.7%, `parse_normal_record` 14.2%, `parse_decimal_fast` 8.3%,
  `write_array_struct_element_flat` 2.8% — total native ~44.6%.
- `inflate*` ~0.6%. Panama boundary ~0%. 48.5% JVM/Spark (fixed cost).
- Parse budget = 44.6%; a 2× parse win → +22% total; a 10% parse win → +4.4% total.

---

## PART 1 — HAIKU FINDING REVIEW (Pass 1 + Pass 2)

### H-01: Redundant Per-Field Null Checks — PARTIALLY REFUTED (mechanism mis-described; impact re-sized DOWN)

**Haiku claim:** Three consecutive null checks on every field; "2–3% win" (pass 1), corrected
to "1–1.5%" in pass 2.

**Code reality** (`field_parsers_flat.odin:236–259`):
```odin
// Line 236: guard for Struct/Array types — skips trim entirely for those
if inst.type_code != .Struct && inst.type_code != .Array {
    if !eng.fixed_bounds_safe && start + length > len(record) {
        // OOB path — only fires when bounds are not pre-validated
        row_writer_write_null(writer, inst.dst_field); is_null = true
    } else {
        trimmed = trim_space_bytes(record[start : start + length])  // line 242
        if is_field_null(eng, trimmed) {  // line 243
            row_writer_write_null(writer, inst.dst_field); is_null = true
        }
    }
}
// Line 256: per-column sentinel — gated on !is_null AND null_value_len > 0
if !is_null && inst.null_value_len > 0 && mem.compare(trimmed, inst.null_value_ptr[:inst.null_value_len]) == 0 {
    row_writer_write_null(writer, inst.dst_field); is_null = true
}
```

**Verdict: Haiku's claim is structurally wrong on two counts:**

1. There are NOT three independent null checks — it is two, separated by a short-circuit
   `!is_null` guard. The structure is already logically correct.
2. The `is_field_null` call (line 243, `field_parsers.odin:18–29`) does exactly two loads:
   `blank_as_null` (bool) and `null_guard_len` (u32). When NEITHER is configured (the common
   production case: blank_as_null=false, null_guard_len=0), `is_field_null` returns false
   after two predictable zero-comparisons. This is ~1–2 cycles per field, not a memcmp.
3. The per-column sentinel (line 256) gates on `inst.null_value_len > 0` first — a u32
   load+compare from the same `ParseInstruction` cache line as `type_code`. This is
   free when null_value_len==0 (the vast majority of columns).

**The real issue** is that `is_field_null` does TWO separate config-flag loads per field
(`blank_as_null` and `null_guard_len`) that are loop-invariant for the entire partition run.
These loads hit L1 cache reliably (config is hot) but are still two instructions + two
branches per field = 280 such checks per row at 140 columns.

**Corrected impact:** ~0.3–0.7% of parse budget (not 1–3%). The loads are L1-cache hits and
the branches are perfectly predictable (always-taken-false). Confirmed by Opus audit's more
careful analysis. The Opus recommendation — hoist a single `has_null_rules` boolean at init
and gate the entire `is_field_null` call on it — is the correct fix (one branch per field
instead of two loads + two compares).

**Re-sizing vs profile:** even if we eliminate the two loads entirely, savings are within
noise given the 18.7% `parse_field_flat` budget and the perfectly-predicted branch. The
Haiku "1–1.5% win" is a 2–4× overestimate. Mark: **LOW** (not HIGH as Haiku claimed).

**Perf confirmation:** `perf annotate parse_field_flat` — look for the `cmpb $0x0,%reg` and
`test %reg,%reg` instructions from `blank_as_null`/`null_guard_len` loads. Their sample share
tells the real cost. `perf stat -e mem_load_retired.l1_hit` before/after hoisting.

---

### H-02: Missing Branch Hints on Numeric Parser Fast Paths — LARGELY CORRECT, IMPACT RE-SIZED

**Haiku claim:** `parse_f64_fast` lacks `intrinsics.expect()` on digit check (line 48) and
envelope check (line 64). "1–2% win."

**Code reality** (`integer_parser.odin:46–68`):
```odin
for i < n {
    c := s[i]
    if c >= '0' && c <= '9' {           // line 48: NO expect() hint
        mantissa = mantissa * 10 + u64(c - '0')
        digits += 1
        if seen_dot do scale += 1
        i += 1
    } else if c == '.' && !seen_dot { ... }
    else { return strconv.parse_f64(string(s)) }
}
if digits <= 15 && scale <= 22 {        // line 64: NO expect() hint
    f := f64(mantissa)
    if scale > 0 do f = f / POW10_F64[scale]
    return neg ? -f : f, true
}
```

**Validated:** Both hints are genuinely absent. Contrast with `parse_long_fast` lines 164 and
173, which DO have `intrinsics.expect(c >= '0' && c <= '9', true)`.

**However, `parse_long_fast:145` is also missing a hint:**
```odin
if num_digits <= 18 {    // line 145: NO expect() hint — common case for any fixed-width int
```

**Impact re-sizing:** For fixed-width columns (the benchmark), digit runs are homogeneous
(no mixed-content). The CPU branch predictor learns the pattern quickly from repeated
identical fields — branch misprediction rate is likely already near-zero by the second row.
`intrinsics.expect()` emits a GCC-style `__builtin_expect` which influences the compiler's
static branch layout (branch-free ordering, cold block placement) rather than runtime
prediction. The gain is in code layout and instruction scheduling, not branch prediction
per se. Likely real but smaller than Haiku claimed.

**Corrected impact:** ~0.3–0.8% of parse budget on `parse_f64_fast`'s fraction of 18.7%
(float columns are less common than integer in typical fixed-width financial schemas). For
`parse_long_fast:145`, the hint makes the SWAR-vs-scalar branch cold-block-free, which helps
ILP. Combined: ~0.3–0.7% total parse budget.

**Actionable:** YES. Low-effort fix (30 min). Add:
- `parse_f64_fast:48`: `if !intrinsics.expect(c >= '0' && c <= '9', true) {`
- `parse_f64_fast:64`: `if intrinsics.expect(digits <= 15 && scale <= 22, true) {`
- `parse_long_fast:145`: `if intrinsics.expect(num_digits <= 18, true) {`

**Mark:** LOW-MED (not HIGH as Haiku claimed). Correct fix, wrong impact magnitude.

**Perf confirmation:** `perf stat -e branch-misses:u,branches:u` before/after. Also compare
`objdump -d libfixate_core.so` around `parse_f64_fast` — the cold-path block for the
non-digit branch should move to a separate section.

---

### H-03: Decimal Padding/Rounding Optimization — MECHANISM CORRECTED, IMPACT SUSTAINED

**Haiku pass 1 claim:** "loops unconditionally even when already at scale — paying divide
even when 0 iterations." WRONG: loop is `for state.decimals_count < scale` — a while-guard,
not do-while. Zero iterations cost is just the condition check, not the divide.

**Haiku pass 2 corrected claim:** The real issue is the per-iteration divide in the loop body:
`if state.accum > max_val / 10 do return false` (`decimal_parser.odin:234`).

**Code reality** (`decimal_parser.odin:232–244`):
```odin
decimal_apply_padding :: proc(state: ^DecimalParseState($T), scale: int, max_val: T) -> bool {
    for state.decimals_count < scale {
        if state.accum > max_val / 10 do return false   // divide per padding step
        state.accum *= 10
        state.decimals_count += 1
        ...
    }
    ...
}
```

**Analysis:** `max_val` is either `MAX_I64` (i64 constant) or `MAX_I128`. The i64 path:
`MAX_I64 = i64(0x7fffffffffffffff)` — LLVM CAN constant-fold `max_val / 10` to a constant
when `max_val` is a literal constant (not a runtime parameter). BUT `max_val` is passed as a
procedure parameter of type `T`, so LLVM sees it as a runtime variable (generics don't
resolve to compile-time constants for LLVM unless the proc is inlined and the argument is
constant at the call site).

`parse_decimal_generic` is called as:
- `parse_decimal_generic(s, precision, scale, rounding_mode, MAX_I64)` — MAX_I64 is a
  package-level `:: i64(0x7fffffffffffffff)`, a named constant. If LLVM inlines
  `decimal_apply_padding` into `parse_decimal_generic`, it will see `max_val = MAX_I64 = const`
  and will constant-fold the division to a reciprocal multiply. Odin compiles the full
  `src` tree as one TU; inlining across file boundaries is plausible. Confirm with `objdump`.

**The actual per-iteration cost:** If LLVM did NOT fold it, hardware `idiv` is 20–40 cycles;
if it DID fold it to `imulq` reciprocal, it's 3–5 cycles. At `parse_decimal_fast` 8.3% of
total, with `decimal_apply_padding` called on short-decimal fields (e.g., "42" for scale 2
→ 2 padding iterations), this is measurable if idiv is present.

**More significant optimization (Haiku missed):** For the i64 path with `precision<=18`, the
overflow check `state.accum > max_val / 10` is structurally analogous to the old
`parse_long_fast` guard that was already REMOVED for the `num_digits<=18` case. If
`state.decimals_count_initial + scale_delta <= 18`, the accumulator literally cannot overflow
i64 from padding alone. A precomputed `safe_digits_remaining` check at the start of the
padding loop could eliminate ALL per-iteration overflow guards for the common case, mirroring
what `parse_long_fast` does.

**Rounding switch** (`decimal_apply_rounding:261–275`): The `case 2: round_up = false` arm
is a no-op but the switch still executes. However, `state.discarded_digit == -1` early-exit
at line 262 fires for all fields where the input has scale == target_scale (no excess digits
— the common case for exact-precision inputs). The DOWN-mode no-op is executed only when
there ARE excess digits AND mode is DOWN. Low real-world frequency.

**Corrected impact:** 0.8–2% of `parse_decimal_fast`'s 8.3% budget = 0.07–0.17% of total
IF LLVM already folds the divide (likely). Up to 0.5% of total if idiv is actually emitted.
Use `perf annotate parse_decimal_generic` to check for `idiv` or `imulq $reciprocal`.

**Mark:** MED (not HIGH) for decimal-heavy schemas; LOW for the benchmark's 140-column
fixed-width (likely only a few decimal columns).

---

### H-04: AVX-512 Dispatch — CONFIRMED FALSE POSITIVE (Haiku self-corrected)

**Code** (`char_search.odin:72–96`): AVX-512 path exists, correctly gated. `char_search_select`
does check `.avx512f && .avx512bw && .avx512vl` and selects `char_search_avx512` first. The
dispatch is stored in `eng.dispatch.char_search` at init. No issue.

**Status:** NOT a finding. Profile exonerates `parse_normal_record`'s char_search contribution
as embedded within the 14.2% budget — delimiter search is not called out as a top symbol.

---

### H-05: Datetime Pattern Re-interpretation — VALIDATED, IMPACT CORRECTLY SIZED

**Code** (`datetime/datetime.odin:153–358`): `interpret_pattern` walks `format` byte-by-byte,
executing a `switch c` per format byte plus nested run-counting loops (`for fi < len(format) &&
format[fi]=='y'`). `split_tz_suffix` adds a linear NUL scan per `parse_date`/`parse_timestamp`
call. Both are called per-value; the format is fixed for the column's lifetime.

**Validated against source:** CONFIRMED. The actual code at line 170–248 walks the format with
nested loops for each token type. For a `"yyyy-MM-dd"` format (10 bytes), each call executes:
- Outer loop iteration for 'y': inner run-count loop (4 iterations) + 1 read_digits call
- Outer loop iteration for '-': literal match
- Outer loop iteration for 'M': inner run-count loop (2 iters) + 1 read_digits call
- Outer loop iteration for '-': literal match
- Outer loop iteration for 'd': inner run-count loop (2 iters) + 1 read_digits call
Total: ~15–25 inner loop iterations + 3 digit reads per call.

**`split_tz_suffix`** (`datetime.odin:368–408`): called unconditionally on EVERY `parse_date`
and `parse_timestamp` invocation (lines 422 and 437). It does a linear scan for a NUL byte
through the full format string (typically 10–25 bytes). No early-exit optimization.

**Impact for the benchmark:** The 140-column fixed-width schema is "mostly numeric/string"
per the profile — Date/Timestamp columns are schema-dependent. IF the schema has 5–10
timestamp columns, they contribute to `parse_field_flat`'s 18.7% budget. On a timestamp-heavy
schema, `interpret_pattern` + `split_tz_suffix` overhead is real. For the benchmark's
current profile, this is LOW-MED unless timestamp columns are numerous.

**Fix confirmed viable:** Precompile at `build_parse_schedule` time into a compact token
program (`{kind, width, literal_byte}[]`); store alongside `ParseInstruction`. Eliminates
per-value format walk and `split_tz_suffix` linear scan. Medium effort (~4h), correct approach.

**Status:** VALIDATED. Impact is schema-dependent: LOW for all-integer schemas, MED for
date/timestamp-heavy schemas.

---

### H-06: Integer SWAR Tail Loop — CONFIRMED EXONERATION

**Code** (`integer_parser.odin:162–167`): scalar tail loop for 0–7 remaining digits with
`intrinsics.expect` on the digit check (already present at line 164). Data dependency
`accum = accum*10 + digit` prevents SWAR here.

**Additional validation:** The benchmark's 140-column schema uses fixed-width fields. Most
numeric fields are short (4–12 digits typically), so the SWAR block (`for len(s) - idx >= 8`)
only fires for 8+-digit integers. For shorter fields, the scalar loop handles everything.
This is not a bottleneck: `parse_long_fast` is not a top profile symbol independently.

**Status:** EXONERATED. Not a finding.

---

### H-07: RB1 Semaphore False Sharing — CONFIRMED EXONERATION

**Code** (`ring_buffer.odin:18–28`): `_pad1[48]` after `write_ptr` ensures write_ptr and
read_ptr are on separate 64-byte cache lines. The Opus audit confirms this is correctly
implemented and `capacity` sharing the producer line with `write_ptr` is fine (read-only
after init). Profile confirms parser is not stall-bound (`empty_stalls_count` should be ~0).

**Status:** EXONERATED. Not a finding.

---

### Haiku Pass 2 "New Findings" 8–11 — BRIEF DISPOSITION

**H-08 (Loop-invariant hoisting in numerics):** The per-type bounds checks
(`val < -128 || val > 127`) are NOT loop-invariant — they depend on the parsed value.
Haiku's proposed "type-aware dispatch" doesn't actually eliminate the checks. The real
opportunity here is that the bounds checks for Byte/Short/Int can be folded into a
saturating-cast if the parser is inlined, but since the dispatch is indirect (Finding S-02
below), this fusion is blocked anyway. Mark as follow-on to S-02.

**H-09 (Envelope check branch hints):** Correctly identified. Subsumes into the branch hints
fix (H-02 above). Not a separate finding.

**H-10 (Zero-as-null redundancy):** `eng.config.zero_numerics_as_null` is a `bool` load from
the config struct (L1-cached, perfectly predicted). Specializing the function adds code
complexity for <0.1% gain. Not actionable.

**H-11 (Unaligned load in SWAR):** Cross-cache-line unaligned loads are ~1 extra cycle on
modern Intel (Sandy Bridge+). For fixed-width fields that are byte-sequential within the
decode buffer, alignment is data-dependent. Not a bottleneck relative to the parse budget.
EXONERATED.

---

## PART 2 — ESCALATION: FINDINGS HAIKU MISSED

### S-01 [HIGH]: Build Target is Generic x86-64 (SSE2 Baseline) — the 44% Parse Budget Runs Un-vectorized

**Location:** `fixate-core/Makefile:11`

```makefile
ODIN_FLAGS=-o:speed -no-bounds-check -disable-assert
```

**No `-microarch:...` flag is present.**

**What this means in practice:**
- Odin (LLVM backend) defaults to generic x86-64, which enables only SSE2 and the baseline
  instruction set. No AVX2, no BMI1/BMI2, no `lzcnt`/`tzcnt` (without the BMI prefix).
- The char-search SIMD paths (`char_search_avx2`, `char_search_avx512`) are safe because
  they are guarded by `@(enable_target_feature="avx2")` / `@(enable_target_feature=
  "avx512f,avx512bw,avx512vl")` — LLVM compiles those proc bodies with AVX2/512 enabled,
  independent of the module-level target.
- EVERYTHING ELSE compiles for baseline SSE2:
  - `trim_space_bytes` (scalar byte loop, `integer_parser.odin:83–95`): LLVM cannot
    auto-vectorize to AVX2 16-byte scans without the target feature enabled.
  - `decimal_accumulate_digits` (per-digit loop, `decimal_parser.odin:200–216`): no SIMD.
  - `interpret_pattern` (format-walk loop, `datetime.odin:167–358`): no SIMD.
  - `SWAR` ops in `parse_long_fast`: the SWAR itself is fine (scalar u64 ops), but
    BMI2's `pext`/`pdep` and `tzcnt` (used conceptually in char_search) are not available
    for any scalar code outside the `@(enable_target_feature)` procs.
  - The `latin1_to_utf8` transcoder in `unsafe_row.odin` (if the schema uses Latin-1
    encoding) runs scalar without any SIMD acceleration.

**The critical point for Opus:** This is a MULTIPLIER across the entire 44% parse budget,
not a single-kernel fix. Any scalar loop that LLVM's auto-vectorizer could have widened to
AVX2 (128/256-bit SIMD) with the right target is instead emitting 8-byte or 1-byte ops.

**The correct fix (NOT `-microarch:native`):**
`-microarch:native` would compile to the current developer's CPU — fine for local testing
but wrong for the deployable artifact. The artifact runs on AWS EMR / Databricks / GKE
clusters where the CPU generation cannot be assumed. The correct choice is:

**`-microarch:x86-64-v3`** — the x86-64 "v3" microarchitecture level (AVX2 + BMI2 + FMA,
AVX2 available since Haswell/Broadwell 2013). Every x86-64 datacenter CPU manufactured
since ~2015 supports this level. This is the same baseline AWS EMR instances use (the
minimum instance type with AVX2 support covers all current-generation EC2 families).

The Makefile already separates cross-compile targets (`libfixate_core_arm64.so`,
`libfixate_core_amd64.so`) — `-microarch:x86-64-v3` applies only to the x86-64 builds
and is idempotent with the existing `when ODIN_ARCH == .amd64` guards.

**Interaction with other findings:** S-01 MUST be applied FIRST. After applying
`-microarch:x86-64-v3`, re-profile before acting on other findings — some of the scalar
loop findings (trim, decimal, int tail) may partially self-resolve via auto-vectorization.

**Impact estimate:** Cannot be stated precisely without measurement (the rules of this
codebase are correct: perf first). However, the class of change is a full-module codegen
uplift. Expect measurable improvement in `parse_field_flat` and `parse_decimal_fast` as
scalar loops potentially widen. The Sonnet-1st-pass audit (perf-audit-sonnet.md) estimates
"1–5% total" which is plausible but unconfirmed.

**Perf confirmation:**
```bash
# Before (baseline):
objdump -d libfixate_core.so | grep -c "ymm"   # expect near-0 outside char_search procs
perf stat -e fp_arith_inst_retired.256b_packed_single,cycles,instructions -- <benchmark>

# After adding -microarch:x86-64-v3:
objdump -d libfixate_core.so | grep -c "ymm"   # expect increase throughout
perf record -e cycles:u -F 99 -- <benchmark>
perf report --stdio | head -20
# Parse symbols should shrink proportionally; if trim/decimal loops vectorized,
# IPC (instructions/cycles) should increase.
```

**Flag also this compiler-interaction risk:** `when ODIN_ENDIAN == .Little` guards in
`parse_long_fast:154` are already compile-time — correct, no issue. The `@(rodata)` on
`POW10_F64` and `POWERS_OF_10` is fine with any microarch. No correctness risk from the
flag change.

---

### S-02 [MED-HIGH]: Indirect Dispatch Blocks Inlining of Integer Fast Path — Already in Sonnet-1st-pass and Opus, Escalated with Evidence

**Location:** `field_parsers_flat.odin:274,282,290,298,315,333` (every integer/date arm)

**Code reality:**
```odin
// field_parsers_flat.odin:274 — Byte case
case .Byte:
    val, parse_ok := eng.dispatch.parse_long(trimmed)  // indirect call via proc pointer
    if !parse_ok || val < -128 || val > 127 do return false
    ...
// Same pattern at lines 282 (Short), 290 (Int), 297 (Long), 315 (Date-int), 333 (Timestamp-int)
```

**Dispatch struct** (`engine.odin:134–139`):
```odin
Dispatch :: struct {
    char_search:   sh.CharSearchProc,
    parse_long:    ParseLongProc,       // proc pointer: ([]u8) -> (i64, bool)
    parse_f64:     ParseF64Proc,
    parse_decimal: ParseDecimalProc,
}
```

`ParseLongProc` is a proc-pointer type. `eng.dispatch.parse_long` is an indirect call (a
`call *%reg` on x86). The called target is `parse_long_fast` (`integer_parser.odin:129`),
which is 54 lines of logic including the SWAR block and scalar tail.

**The inlining trade-off (per kernel-dispatch-table memory note):** The dispatch table is
explicitly chosen to avoid per-field CPU feature checks. The memory note acknowledges "the
indirect call can block inlining of the cheap integer path."

**Why the cost is real at 18.7%:** `parse_long_fast` is short enough that it's borderline
for inlining. If inlined, LLVM can:
1. Eliminate the `neg ? -i64(accum) : i64(accum)` conditional (Byte/Short fields are never
   negative in their range, so the sign branch can be folded with the bounds check).
2. Eliminate the `len(s) == 0` early-exit check (trimmed slice is guaranteed non-empty by
   the time parse_field_flat is called for non-null fields).
3. Constant-fold `num_digits <= 18` for fixed-width fields where `src_length` is a compile-
   time constant stored in `ParseInstruction`.
4. Fuse the bounds check (`val < -128 || val > 127`) with the parse result — eliminates one
   branch.

**Concrete fix (not blocking on Haiku's suggestion):** For the integer path specifically,
since `parse_long_fast` is ALWAYS the correct implementation on little-endian x86-64 (the
`when ODIN_ENDIAN == .Little` guard in the SWAR block already selects it), call it directly
with `#force_inline` from the Byte/Short/Int/Long/Date(int)/Timestamp(int) arms:

```odin
// Replace eng.dispatch.parse_long(trimmed) with direct call:
when ODIN_ENDIAN == .Little {
    val, parse_ok := parse_long_fast(trimmed)  // direct, #force_inline => inlinable
} else {
    val, parse_ok := eng.dispatch.parse_long(trimmed)  // fallback keeps dispatch for big-endian
}
```

Alternatively, mark `parse_long_fast` as `#force_inline` and store its address in the
dispatch table only for big-endian fallback. The dispatch table remains useful for
`parse_f64` and `parse_decimal` (heavier kernels where the call overhead is noise).

**Impact:** Fraction of the 18.7% `parse_field_flat` budget for integer columns. For a
140-column all-integer schema, this is potentially 3–7% of parse budget (integer columns
are the dominant type in fixed-width financial files). For a mixed schema, 1–3%.

**Perf confirmation:** `perf annotate parse_field_flat` — look for `call *%rXX` (indirect)
in the integer arms. After fix, those should disappear and the SWAR/scalar body should
appear inline. `perf stat -e br_inst_retired.near_call` before/after — indirect calls
should drop by ~1 per integer field per row.

---

### S-03 [MED-HIGH]: `ParseInstruction` Layout — Hot/Cold Cache-Line Split Needed

**Location:** `blueprint/parse_schedule.odin:24–42`

**Struct layout (computed from actual field sizes and Odin's natural-alignment rules):**
```
Offset  0: type_code         u8       (FieldType enum)
Offset  1: precision         u8
Offset  2: scale             u8
Offset  3: _padding          u8
Offset  4: src_offset        u32
Offset  8: src_length        u32
Offset 12: dst_field         u32
Offset 16: true_value_ptr    [^]u8    (pointer = 8 bytes)
Offset 24: true_value_len    u32
Offset 28: [4 bytes implicit padding]
Offset 32: null_value_ptr    [^]u8
Offset 40: null_value_len    u32
Offset 44: [4 bytes implicit padding]
Offset 48: format_ptr        [^]u8
Offset 56: format_len        u32
Offset 60: nested_start      u32
Offset 64: nested_count      u32
Offset 68: array_count       u32
Offset 72: array_element_len u32
Total:     76 bytes, padded to 80 bytes (struct alignment = 8)
```

**The problem:** `parse_field_flat` accesses these fields in hot-path order:
1. `type_code` (offset 0), `src_offset` (4), `src_length` (8), `dst_field` (12) — always hot
2. `null_value_len` (40) — checked every field (line 256)
3. `format_len` (56) — checked for Date/Timestamp (lines 306, 324)
4. `true_value_ptr`/`true_value_len` (16/24) — Boolean only (line 375)
5. `null_value_ptr` (32) — only when null_value_len > 0
6. `format_ptr` (48) — only when format_len > 0

The hot scalar fields (offsets 0–12 = 16 bytes) fit in one quarter of a cache line.
The cold pointer fields (offsets 16–75 = 60 bytes) span the remaining 1.5 cache lines.
**At 80 bytes per instruction, 140 instructions = 11,200 bytes (~10.9 KB) — just within L1.**

The per-field cost: to reach `null_value_len` at offset 40, the CPU must fetch the entire
cache line covering offsets 0–63. This is the same line as `true_value_ptr` (rarely used)
and `true_value_len` (rarely non-zero). For 140 fields per row, that is 140 cache-line
accesses for the instruction array — all L1 hits, but 140 × 64-byte loads = 8.96 KB of L1
pressure per row, plus the 1.25 extra line per instruction for offsets 64–79.

**Opportunity — SoA (Structure of Arrays) or hot/cold split:**

Option A (SoA split): Create two parallel arrays:
- `ScalarInstruction[N]` containing {type_code, src_offset, src_length, dst_field,
  null_value_len, format_len} — 20 bytes, 3 instructions per cache line.
- `PtrInstruction[N]` containing {null_value_ptr, format_ptr, true_value_ptr, ...} — cold,
  accessed only when the corresponding `len` field is non-zero.

This packs 3 hot scalar instructions per cache line (vs. 0.8 currently), reducing the
L1 working set for the hot path from 11.2 KB to ~3.7 KB. For a 140-column schema: 48 cache
lines (hot) + 48 cache lines (cold, rarely fetched) vs. the current 176 lines (all fetched).

Option B (field reorder within existing struct): Move `null_value_len` from offset 40 to
offset 12 (before the pointers), and `format_len` similarly. Requires `dst_field` to shift,
which has no ABI implications (this struct is Odin-internal, not FFI-exposed). Then the hot
fields {type_code, src_offset, src_length, null_value_len, format_len, dst_field} would all
fit in the first 20 bytes = one cache line for almost 3 instructions.

**Impact estimate:** For the 18.7% `parse_field_flat` budget, reducing the cache-line
footprint of the schedule array reduces L1 pressure and potentially improves prefetch
efficiency. Not measurable without profiling (`perf stat -e L1-dcache-loads,L1-dcache-load-
misses` before/after). For a schema with many infrequently-null columns, the current layout
means the cold pointer fields pollute cache lines shared with the hot scalars — a real cost.

**Note:** This is a NEW finding not present in either Haiku pass. It requires verifying the
actual struct size with `#assert(size_of(ParseInstruction) == N)` in the source, which is
absent — the Opus reviewer should request or add this assertion.

**Perf confirmation:** `perf stat -e L1-dcache-loads,L1-dcache-load-misses,LLC-loads` on
a 140-column schema before/after SoA split. If L1 load-misses decrease, the split pays off.

---

### S-04 [MED]: `trim_space_bytes` Scalar Loop Called on Every Field — ESCALATION WITH SWAR OPPORTUNITY

**Location:** `integer_parser.odin:83–95`

```odin
trim_space_bytes :: #force_inline proc(s: []u8) -> []u8 {
    start := 0
    #no_bounds_check {
        for start < len(s) && (s[start] == ' ' || s[start] == '\t' || ...) { start += 1 }
        end := len(s)
        for end > start && (s[end - 1] == ' ' || ...) { end -= 1 }
        return s[start:end]
    }
}
```

Called at `field_parsers_flat.odin:242` for every scalar field in the hot path = 140 calls
per row. For fixed-width space-padded data, the typical pattern is: 0 leading spaces (most
fixed-width fields are left-justified), N trailing spaces where N is the field width minus
the value length.

**Haiku mentioned this only briefly; the Sonnet-1st-pass audit (F-04) and Opus audit
(Finding C) both identify it more concretely. This relay escalates it with the mechanism:**

For a typical 8-byte field holding "42      " (6 trailing spaces):
- Forward scan: 0 iterations (no leading spaces for numeric fields)
- Reverse scan: 6 iterations to find the last digit

At 140 fields/row with an average of 4–8 trailing-space iterations per field:
= 560–1120 scalar byte iterations per row, just for trim. This contributes to the 18.7%
`parse_field_flat` budget.

**SWAR trim (not yet implemented, not in any existing finding correctly):**
Load a u64 word from the END of the field (the last 8 bytes). Broadcast `' '` to all bytes:
```
space_mask = 0x2020202020202020
NOT_space = word XOR space_mask   // non-zero bytes are non-space
```
`count_trailing_zeros(NOT_space)` (which on x86-64-v3 becomes a single `tzcnt` instruction)
gives the trailing-space count in 2 instructions. For fields ≤ 8 bytes, one word covers the
entire field. For longer fields, at most 2 word loads suffice for the tail.

This eliminates the scalar reverse-scan loop and replaces it with 1–2 word loads + 1 bit op.
After S-01 (microarch uplift), LLVM may auto-vectorize the forward scan too.

**Interaction with S-01:** After applying `-microarch:x86-64-v3`, LLVM may partially
auto-vectorize `trim_space_bytes` with SSE2/AVX2 `pcmpeqb`. The SWAR approach gives
deterministic performance for short fields (≤8 bytes) without relying on auto-vectorizer.

**Perf confirmation:** `perf annotate parse_field_flat` — the `trim_space_bytes` body (it's
`#force_inline`d, so it appears inline in `parse_field_flat`) shows as the leading/trailing
loop instructions. Count their sample share relative to the total `parse_field_flat` budget.

---

### S-05 [MED]: `decimal_apply_padding` Divide — Confirmed Structural Issue, but Compiler Behaviour Unknown

**Location:** `decimal_parser.odin:234`

**ESCALATION over Haiku:** The key question Haiku left unresolved is whether LLVM actually
emits a hardware `idiv` for `max_val / 10` or a reciprocal multiply. This is the difference
between a ~30-cycle and ~5-cycle cost per padding iteration.

**Evidence from source:** `parse_decimal_generic` (`decimal_parser.odin:301`) calls
`decimal_apply_padding(&state, scale, max_val)` where `max_val` is `MAX_I64 =
i64(0x7fffffffffffffff)` — a named package-level constant. If `decimal_apply_padding` is
inlined into `parse_decimal_generic` AND `parse_decimal_generic` is inlined into
`parse_decimal_fast`, LLVM will see the divide as `9223372036854775807 / 10` = a
compile-time constant `922337203685477580`, replacing `idiv` with an immediate load.

BUT: `decimal_apply_padding` is a generic proc parameterized by `T`. Odin's generics are
monomorphized (separate instances for T=i64 and T=i128). The i64 monomorph would receive
`MAX_I64` as a concrete literal if the LLVM IR sees a constant there after inlining.

**The prescriptive fix that eliminates the question entirely:** Replace the per-iteration
divide with a precomputed constant bound stored in the `ParseInstruction`:
```odin
// At schedule-build time:
max_accum_before_pad := MAX_I64 / 10  // = 922337203685477580, computed once
// Store this in ParseInstruction.max_accum_for_pad or pass as a parameter

// In decimal_apply_padding:
for state.decimals_count < scale {
    if state.accum > max_accum_before_pad do return false  // no divide
    state.accum *= 10
    ...
}
```

This hoists the divide entirely out of the parse hot path. For i64 it's one i64 constant
comparison per padding iteration. Zero divides.

**Perf confirmation:** `perf annotate parse_decimal_generic` — look for `idiv` or
`imulq $-8070450532247928832, %rax; shrq $3, %rax` (the reciprocal-multiply form of `/ 10`
on i64). If `idiv` appears: high priority. If reciprocal: the divide is already folded, and
the real cost is the multiply itself (3–5 cycles latency) — still eliminable with the above.

---

### S-06 [MED]: `determine_record_type` Called Per-Record — Confirm Only for Non-Trivial Schemas

**Location:** `record_parser.odin:39–60`, called from `parse_single_record:695–718`

**Code reality:**
```odin
determine_record_type :: proc(engine: ^engine.EngineInstance, record: []u8) -> RecordType {
    if engine.config.record_type_col_idx >= 0 {
        // ... trim, char compare — NOT executed when record_type_col_idx == -1
    }
    if engine.lines_parsed < int(engine.config.skip_header_lines) {
        return .Header
    }
    return .Data
}
```

When `record_type_col_idx == -1` AND `skip_header_lines == 0` (the normal production case
for a pure data file), `determine_record_type` executes: one i32 compare (col_idx >= 0 →
false), one int compare (lines_parsed < 0 → false), return .Data. Two comparisons per record,
each loading from the config struct (L1-cached).

**At 14.2% `parse_normal_record` budget:** `determine_record_type` is a non-inlined function
call, adding function call overhead (save/restore frame, branch to call target) per record.
For a schema processing 5M records/second, this is 5M function calls/second. Each is cheap
(~10 cycles) but not free.

**Fix:** Add an `is_plain_data_stream` boolean to `EngineInstance`, set at init when
`record_type_col_idx < 0 && skip_header_lines == 0 && skip_trailer_lines == 0`. In
`parse_single_record`, gate the `determine_record_type` call on this flag's negation:
```odin
rec_type: RecordType = .Data
if !engine.is_plain_data_stream {
    rec_type = determine_record_type(engine, record)
}
```
This eliminates the function call entirely for the common case.

**Impact:** Fraction of the 14.2% `parse_normal_record` budget. Likely 0.2–0.5% of parse
budget. Confirmed by Opus audit (Finding E).

**Perf confirmation:** `perf annotate parse_normal_record` — look for the `call
determine_record_type` instruction and its sample density.

---

### S-07 [LOW-MED]: `has_special` Branch Per-Field Even When Always-False

**Location:** `record_parser.odin:555–566`

**Code reality:**
```odin
has_special := engine.config.corrupt_field_idx >= 0 ||
               engine.config.header_field_idx >= 0 ||
               engine.config.trailer_field_idx >= 0  // computed once per record

for i in 0..<engine.schedule.top_level_count {
    if has_special {       // tested every field — 140 times per row when false
        ...
    }
    ...
    success = writer.parse_field_flat(...)
}
```

`has_special` is a bool computed once per record (correct) but tested inside the field loop
(140 times). When false (common case), it is a branch that is always-not-taken — the CPU
predicts it correctly after a few rows, but it still occupies a decode slot and a branch
prediction entry.

**Fix:** Split `parse_normal_fields` into two paths selected once at init. Or wrap the inner
body with a compile-time dispatch (less clean). The simpler option: test `has_special` once
before the loop and use two loop implementations:

```odin
if has_special {
    for i in 0..<engine.schedule.top_level_count {
        // special-column handling + parse
    }
} else {
    for i in 0..<engine.schedule.top_level_count {
        // parse only, no special checks
    }
}
```

This duplicates ~10 lines of loop body but eliminates 140 predictable-but-decoded branches
per row. For the common no-special-column case, this tightens the inner loop.

**Impact:** LOW (well-predicted branch, just decode bandwidth). However, it also enables
better auto-vectorization in the future — the simpler inner loop body is more amenable.

**Perf confirmation:** `perf stat -e branches:u,branch-misses:u` — if branch-misses are
already near-zero for `has_special`, the gain is code-layout only.

---

## PART 3 — INTERACTION MAP AND APPLICATION ORDER

**Mandatory first step:** S-01 (build flag `-microarch:x86-64-v3`). This is a pure build
change with no source risk; it may partially address S-04 (trim) and S-05 (decimal) via
auto-vectorization. Re-profile before applying source changes.

**After S-01, apply in this order (each gated by a perf measurement):**

1. **S-01** — Build flag. Confirm with `objdump` YMM register count + perf self-time by symbol.
2. **S-02** — Direct `parse_long_fast` call in integer arms. Confirm with `perf annotate`.
3. **H-02** — Branch hints on `parse_f64_fast:48,64` and `parse_long_fast:145`. Confirm with
   branch-miss ratio.
4. **S-04** — SWAR trim for short fields. Confirm with `perf annotate parse_field_flat`.
5. **H-05 / S-06** — Datetime precompile + `is_plain_data_stream` hoist. Schema-dependent;
   apply only if the profile still shows `interpret_pattern` contribution.
6. **S-03** — `ParseInstruction` SoA split. Higher engineering effort; confirm L1-dcache-
   miss benefit first.
7. **H-03 / S-05** — Decimal divide hoist. Confirm `idiv` vs `imulq` in `objdump` first.

**Interactions to watch:**
- S-01 + S-02 interact positively: with the direct call + inlining, LLVM can also vectorize
  the SWAR block for integer fields when microarch is x86-64-v3.
- S-03 (SoA split) changes how `parse_field_flat` accesses `ParseInstruction` — do this
  AFTER other `parse_field_flat` changes are stabilized, or do it first if L1 miss data
  suggests it's the bottleneck.
- H-05 (datetime precompile) and S-06 (`is_plain_data_stream`) are independent and
  low-risk; can be applied in parallel.

---

## PART 4 — RANKED ESCALATION SUMMARY FOR OPUS

| Rank | Finding | Source | Tier | Mechanism | File:line | Perf Counter |
|------|---------|--------|------|-----------|-----------|--------------|
| 1 | Generic x86-64 build — entire parse budget un-vectorized | NEW (S-01) | HIGH | codegen, ISA | `Makefile:11` | `fp_arith_inst_retired.256b_*`, `objdump ymm count` |
| 2 | Indirect `parse_long` dispatch blocks integer inlining | S-02 / Opus-B | MED-HIGH | ILP, call overhead | `field_parsers_flat.odin:274–342` | `br_inst_retired.near_call`, `perf annotate` |
| 3 | `ParseInstruction` hot/cold cache-line split needed | NEW (S-03) | MED | cache, L1 bandwidth | `parse_schedule.odin:24–42` | `L1-dcache-load-misses` |
| 4 | `trim_space_bytes` scalar — SWAR trailing-space scan | S-04 / Opus-C | MED | scalar loop, bandwidth | `integer_parser.odin:83–95` | `perf annotate parse_field_flat` |
| 5 | `decimal_apply_padding` per-iteration divide | H-03/S-05 | MED | divide vs const cmp | `decimal_parser.odin:234` | `perf annotate` for `idiv` vs `imulq` |
| 6 | Datetime format re-interpreted per value | H-05 / Opus-H | MED | O(format) per value | `datetime.odin:153–358` | `perf annotate interpret_pattern` |
| 7 | `determine_record_type` called per-record | S-06 / Opus-E | LOW-MED | function call overhead | `record_parser.odin:39,695` | `perf annotate parse_normal_record` |
| 8 | Branch hints on `parse_f64_fast` and `parse_long_fast:145` | H-02 | LOW-MED | branch layout | `integer_parser.odin:48,64,145` | `branch-misses:u` |
| 9 | `has_special` branch per-field in inner loop | S-07 / Sonnet-F5 | LOW | decode bandwidth | `record_parser.odin:560` | loop code layout |
| 10 | `is_field_null` config loads per-field (no `has_null_rules` hoist) | H-01 corrected | LOW | L1 load + branch | `field_parsers_flat.odin:243` | `perf annotate` |

**Profile-exonerated (do not revisit unless profile changes):**
- `inflate*` decompression (0.6%, 1MB decode buffer intentional)
- Panama boundary (~0% with batched downcalls)
- RB1 ring buffer / semaphore (padded cache lines, parser not stall-bound)
- `memcpy` amplification (fixed in commit 1058f27)
- SWAR integer tail loop (data dependency, already optimal)
- AVX-512 dispatch (correct runtime selection)

---

## SUMMARY: WHAT CHANGED VS HAIKU

**Refuted/corrected:**
- H-01: "3 null checks per field" — WRONG. Two checks, second gated. Impact 2–3% →
  corrected to ~0.3–0.7% (LOW, not HIGH). Root cause is loop-invariant config loads, not
  redundant memcmp.
- H-03 mechanism: "unconditional loop even at target scale" — WRONG. Loop is correctly
  guarded. Real issue is per-iteration divide (may or may not be hardware idiv depending on
  LLVM inlining depth).
- H-02 impact: "1–2% win" → corrected to ~0.3–0.7% (branch hints improve layout, not
  runtime prediction for homogeneous fixed-width data).

**Validated (Haiku was directionally correct):**
- H-02 (branch hints): missing `intrinsics.expect()` confirmed in code, plus `parse_long_fast:145`
  also missing (Haiku missed this instance).
- H-05 (datetime re-interpretation): CONFIRMED with line-level evidence. `split_tz_suffix`
  per-call overhead also confirmed (missed by Haiku).
- H-04, H-06, H-07: all exonerations hold.

**Escalated (not in Haiku at all):**
- S-01: Build target is generic x86-64 SSE2 — highest leverage finding, affects entire
  44% parse budget.
- S-02: Indirect dispatch cost confirmed with code evidence; concrete fix prescribed.
- S-03: `ParseInstruction` 80-byte layout with hot/cold cache-line pollution — new finding
  with layout computed from actual source.
- S-04: SWAR trim escalation with concrete mechanism (tzcnt on trailing-space word).
- S-05: Decimal divide precision question escalated with resolution strategy.

Only `docs/audits/perf-audit-relay-sonnet.md` was written. No source was modified.
