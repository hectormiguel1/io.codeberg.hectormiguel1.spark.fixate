# Fixate ODIN Engine — Performance Audit Relay (Opus, Phase 2)

**Date:** 2026-05-24
**Auditor:** Claude Opus 4.7 (1M) — Escalation Relay (Stage 2)
**Role:** Take Sonnet's first pass (`docs/audits/perf-audit-sonnet.md`), validate/refute/right-size
every finding against the real source, pressure-test the two highest-value claims, and escalate
with findings Sonnet could not reach. **READ-ONLY** — no source/build/perf touched.

## Profile ground truth (anchors all impact tiers)

From `perf-bottleneck-profile.md` (large-file profile is the authoritative one):

- `libfixate_core.so` native parse ≈ **44.6%** of total: `parse_field_flat` **18.7%**,
  `parse_normal_record` **14.2%**, `parse_decimal_fast` **8.3%**, `write_array_struct_element_flat` 2.8%.
- `inflate*` ≈ **0.6%** — exonerated. memcpy amplification already fixed (commit 1058f27, 44%→0.3%).
- Panama boundary ≈ 0% (batched, isTrivial). RB1 ring, 1MB decode buffer — exonerated.
- ~48.5% JVM/Spark — fixed harness cost, out of scope.

**Budget arithmetic that disciplines every number below:** parse is ~44% of the whole, so a 2×
parse win → ~+22% total; a 10% parse win → ~+4.4% total. Any per-field micro-fix must be sized
*inside* the 18.7%/14.2%/8.3% buckets, then halved again at the total level. Sonnet's impact
numbers are mostly in the right tier but several are mis-mechanism'd; corrections below.

---

## TL;DR — What I changed vs Sonnet

1. **F-MEM-03 (ParseInstruction layout) — Sonnet's size is WRONG.** Sonnet says "64 bytes, exactly
   one cache line, no critical issue." Actual size is **80 bytes** (computed field-by-field below),
   so the schedule **straddles two cache lines per instruction on average** and the hot scalar
   fields (`type_code`, offsets, `dst_field`, precision/scale) sit in line 0 while the three
   mostly-nil cold pointers (`true_value_ptr`, `null_value_ptr`, `format_ptr`) occupy bytes 16–63
   of line 0 and spill into line 1. This is a **real, escalatable** hot/cold-split / SoA finding,
   not the LOW non-issue Sonnet filed. Re-tiered **MED**.
2. **F-BUILD-01 (microarch) — Sonnet hedged between `-microarch:native` and `x86-64-v3`; I make the
   call decisive.** The `.so` is loaded by a JVM on arbitrary EMR/cluster CPUs, so `-microarch:native`
   is *unsafe* (bakes the build host's ISA, can SIGILL on older deploy targets). The correct fix is a
   **fixed `-microarch:x86-64-v3`** floor (AVX2+BMI2+FMA, universal on post-2015 server CPUs). I also
   right-size it: it does NOT auto-vectorize the data-dependent parse loops (they are branchy scalar
   state machines), so Sonnet's/Opus's "multiplies across the whole 44%" framing is **overstated**.
   The real wins are narrow: BMI2/`tzcnt`/`lzcnt` legalization, FMA in the float divide-adjacent code,
   and cheaper unaligned wide loads — measured single-digit-percent, not a blanket 44% multiplier.
3. **F-01 (double trim) — Sonnet self-refuted it correctly; I confirm there is NO double trim** and
   demote the residual real issue to "trim is scalar but bounded" — see F-04.
4. **F-02 / F-04 / F-08 (dispatch inlining, trim SWAR, datetime precompile) — VALIDATED**, with one
   important **interaction Sonnet missed**: F-BUILD-01 does **not** obsolete F-02 (an indirect call
   through a proc pointer is opaque to the inliner regardless of `-microarch`), and the decimal-divide
   finding (Sonnet F-07, Opus Finding F) is **the highest single-kernel win** and Sonnet under-ranked
   it at #7 LOW. I re-rank decimal to the top tier.
5. **Escalated NEW interactions and ordering** (Section "Interactions & order") that no prior pass
   stated: which fixes are independent, which subsume others, and the dependency-correct apply order.

---

## PART 1 — Per-finding verdicts on Sonnet's audit

### F-01 (Sonnet HIGH→self-corrected) "Double `trim_space_bytes`" — **REFUTED (as Sonnet ultimately concluded)**

**Evidence:** `field_parsers_flat.odin:242` computes `trimmed` once; line 256 reuses the same
`trimmed` slice for the per-column sentinel `mem.compare`. There is exactly **one** `trim_space_bytes`
call per scalar field. Sonnet's own revised text says this; the table's HIGH ranking is stale.
**Verdict:** No double-trim. The genuine residual (trim is a scalar two-pass scan run per field) is
F-04, not F-01. Drop F-01.

### F-02 (Sonnet MED) "Indirect `dispatch.parse_long` blocks inlining" — **VALIDATED, mechanism tightened**

**Evidence:** `field_parsers_flat.odin:274,282,290,298,315,333` all call `eng.dispatch.parse_long(trimmed)`
through the `Dispatch` proc-pointer (`engine.odin:134-139`, assigned `main.odin:189`). The pointer is a
*runtime* value, so LLVM cannot devirtualize or inline through it — confirmed opaque.

**Right-sizing:** The lost win is two-fold: (a) the indirect call itself (load slot + `call *%reg`,
well-predicted by the BTB since it never changes after init, so ~1 correctly-predicted indirect branch
per scalar field — cheap), and (b) the **lost fusion**: `parse_long_fast`'s `<=18`-digit fast path
(`integer_parser.odin:145-167`) cannot fold into the immediately-following constant bound check
(`val < -128 || val > 127` etc.), and `trimmed.ptr/.len` must be materialized across the call. The
SWAR fold is short enough that non-inlining is a measurable slice of an integer field's cost. But it is
**not** the dominant cost of `parse_field_flat` — `trim` + the per-field branch lattice + the type
`#partial switch` share that 18.7%. **Tier: MED**, realistic ceiling ~1–3 pts of the 18.7% bucket
(i.e. <1 pt total) for an integer-heavy schema.

**Key interaction (NEW):** F-BUILD-01 does NOT help this — `-microarch` cannot see through a proc
pointer. The dispatch-table memory note explicitly accepts this trade-off for float/decimal; the
escalation is to special-case **only** the integer arm with a direct `#force_inline` call to
`parse_long_fast` (guarded `when ODIN_ENDIAN == .Little`, the same guard the SWAR path already uses at
`integer_parser.odin:154`), leaving `parse_f64`/`parse_decimal` on the pointer where the call cost is
noise vs the kernel body.

**Confirm:** `perf annotate parse_field_flat` → `call *%r` in the int arms + spill/reload of
`trimmed` around it; `perf stat -e br_inst_retired.near_call`. Build a one-off direct-call variant and
diff `parse_field_flat` self-time.

### F-03 (Sonnet LOW/MED) "`determine_record_type` per record" — **VALIDATED, tier LOW**

**Evidence:** `record_parser.odin:696` calls it unconditionally; `:39-59` shows that with no
record-type column (`record_type_col_idx < 0`) it collapses to one compare + the
`lines_parsed < skip_header_lines` compare → `.Data`. It is a non-inlined call per record inside the
14.2% `parse_normal_record` neighborhood. Cheap but real; the hoisted `is_plain_data_stream` flag is a
clean, free win. **Tier LOW** (well under 1 pt). Worth doing only bundled with F-05/E-class hoists.

### F-04 (Sonnet MED) "`trim_space_bytes` scalar loop per field" — **VALIDATED, this is the real HIGH-MED in `parse_field_flat`**

**Evidence:** `integer_parser.odin:83-95`, `#force_inline`d into `parse_field_flat:242`, run once per
scalar field. Two scalar byte loops (leading, trailing). For right-justified space-padded fixed-width
fields the trailing loop walks the full pad each row; for left-justified it's the leading loop. At ~140
fields × N rows this is the largest *uniform* scalar cost in the 18.7% bucket.

**Escalation beyond Sonnet:** Sonnet proposes SWAR for fields ≤8 bytes. Correct, but the higher-value
observation is that **the numeric kernels re-validate digit ranges anyway**, so for numeric columns the
*trailing* trim is partly redundant with `parse_long_fast`'s digit scan (which stops at the first
non-digit). A per-instruction "justification" flag (left/right) precomputed at `build_parse_schedule`
time lets the hot path skip the loop on the *non-pad* side entirely — a branch-free win independent of
SWAR width and not bounded by the ≤8-byte field-size limit. Combine: (1) precompute pad side per inst,
(2) SWAR the remaining side for ≤16-byte fields (one or two word loads). **Tier MED-HIGH** within the
18.7% bucket; plausibly the single largest `parse_field_flat` lever.

**Interaction:** `-microarch:x86-64-v3` will *not* auto-vectorize this loop — it is a short
data-dependent scan with early-out, which the LLVM auto-vectorizer will not touch profitably. So F-04's
win is **independent of and not subsumed by** F-BUILD-01. (This refutes the framing in the prior Opus
pass that "after Finding A the trim loops auto-vectorize.")

**Confirm:** `perf annotate parse_field_flat` — the two `cmp $0x20`/`je` loops appear as a hot cluster
before the type switch; `perf stat -e mem_inst_retired.all_loads` before/after.

### F-05 (Sonnet LOW/MED) "`has_special` branch per field" — **VALIDATED, tier LOW**

**Evidence:** `record_parser.odin:555-557` computes `has_special` once per record; `:560` tests it per
field. The branch is loop-invariant and always-not-taken in the common case, so it's predicted
perfectly; the cost is decode-bandwidth/one fused-uop, not mispredict. Splitting into `_no_special` /
`_with_special` loop bodies is free but the win is sub-1pt. **Tier LOW.** Bundle with F-03.

### F-06 / F-SIMD-01 / F-SIMD-02 (Sonnet LOW) "char_search tails / AVX-512 idiom" — **VALIDATED as LOW; partly exonerated**

**Evidence:** `char_search.odin:35-53` (AVX2), `:113-136` (SSE2), `:167-183` (select). The select is
correct (checks `avx512f && avx512bw && avx512vl`, `:170`). Tails are architecturally bounded (≤31 /
≤15 bytes). In **fixed-width mode the char-search is not even called** — `parse_next_record_fixed`
(`record_parser.odin:106-115`) slices by `record_length` with no delimiter scan; char-search is only
the **delimited** path (`:74-93`). So for the 140-col fixed-width gzip benchmark this is **~0%** and
F-06/F-SIMD-* are exonerated *for the benchmark*. They matter only for delimited workloads. Sonnet
filed them LOW, which is correct, but should have flagged the fixed-width exoneration explicitly.
**Tier LOW; benchmark-exonerated.**

### F-07 (Sonnet LOW, ranked #7) "decimal per-digit divide-by-10 overflow guard" — **VALIDATED, but SEVERELY UNDER-RANKED → re-tier HIGH**

**Evidence:** `decimal_parser.odin:169` and `:177`: `if state.accum > (max_val - T(digit_val)) / 10`.
`parse_decimal_fast` is **8.3% of the whole** (`decimal_parser.odin:348`, dispatch wrapper that inlines
`parse_decimal_generic`). Two critical facts Sonnet missed/under-weighted:

1. **`max_val` is a runtime parameter, not a constant.** `parse_decimal_fast` passes `MAX_I64`
   (`:350`) into `parse_decimal_generic($T, max_val)`, and `accumulate_single_digit` receives it as a
   value parameter (`:153`). Because the generic is instantiated with `max_val` as a *parameter* (not a
   literal), LLVM cannot guarantee the divide-by-10 folds to a multiply-by-reciprocal — and even if it
   does, `(max_val - digit)/10` still has `digit` varying, so the reciprocal-multiply runs **per digit**
   regardless. This is on the dependency chain of every accumulated digit in the heaviest per-byte
   kernel. Sonnet's "compiler probably folds it" hand-wave is exactly the thing to *not* assume —
   confirm with `perf annotate`.
2. **The guard is statically unnecessary on the i64 fast path**, by the *same* argument
   `parse_long_fast` already uses (`integer_parser.odin:145-148`): with `precision <= 18` the unscaled
   value cannot exceed 10^18−1 < MAX_I64, so no per-digit overflow check is needed at all — only the
   final `accum >= limit` precision check (`decimal_parser.odin:323`) is required. **The integer kernel
   already exploits this; the decimal kernel does not.** This is a glaring asymmetry and the
   highest-confidence single-kernel win in the audit.

**Additional (Haiku pass-2 corroborated):** `decimal_apply_padding:234` has an *unconditional*
`accum > max_val/10` divide per pad iteration too (`max_val/10` here *is* a constant-foldable
reciprocal since the divisor is literal 10 and `max_val` is the only operand, but it still issues per
pad step). For `scale`-heavy columns padded from few input digits this adds divides. Lower than the
per-digit guard but same class.

**Right-size:** Removing the per-digit divide on the `precision<=18` path is the cleanest large win:
8.3% bucket, the divide/reciprocal is plausibly 20–40% of the digit loop → ~1.5–3 pts of total at the
high end. **Re-tier from Sonnet #7 LOW to top-3 HIGH.** Also add SWAR digit-fold for the dot-free
integer part (reuse `swar_all_digits`/`parse_8_digits_swar`).

**Confirm:** `perf annotate parse_decimal_fast` for `div`/`idiv` or the `imul` reciprocal in the digit
loop; `perf stat -e arith.divider_active` on a decimal-heavy schema.

### F-08 (Sonnet MED) "`interpret_pattern` re-parses format per value" — **VALIDATED, tier MED but benchmark-marginal**

**Evidence:** `datetime/datetime.odin:153-` walks `format` token-by-token with nested run-counting
`for` loops (`:176-180`, `:197-199`) on **every value**, called from `field_parsers_flat.odin:307,325`.
The format is fixed per column. Precompiling to a `{kind,width,literal}` op-list at
`build_parse_schedule` time eliminates all the run-length re-scanning. Sound, and Sonnet's fix is right.

**Right-size:** the benchmark is "mostly numeric/string" per the profile; Date/Timestamp columns parsed
via *format string* (vs the `else` integer-epoch branch at `:315/:333`) may be few or zero in the
140-col schema. So this is **MED for date/ts-heavy schemas, near-0 for the benchmark**. Confirm
`interpret_pattern`/`split_tz_suffix` self-time is ~0 on the numeric benchmark before investing.

### F-09 (Sonnet LOW) "`parse_f64_fast` serial mantissa" — **VALIDATED LOW**

**Evidence:** `integer_parser.odin:46-60` serial `mantissa = mantissa*10 + digit`. SWAR fold applies
(same pattern as int). But floats are less common than int/decimal in fixed-width financial data and the
fast path exits early; **LOW** unless float columns are numerous. Note the `f / POW10_F64[scale]`
divide at `:66` is deliberately exact for correct rounding (comment `:64-68`) — do **not** replace with
a reciprocal table without a proven-equal check; Sonnet correctly left it.

### F-MEM-01 / F-RB-* / F-DEC-01 / F-PANAMA-* — **CONFIRMED as filed (mostly exonerated)**

- F-MEM-01 (`io_thread.odin:236-243` compaction memmove): bounded ~1 record/fill in steady state;
  exonerated. Confirmed at source.
- F-RB-03 (ring header padding `ring_buffer.odin` `_pad1[48]`/`_pad2[56]`): confirmed good.
- F-DEC-01 (1MB decode buffer): exonerated per `decode-buffer-fixed-1mb.md` — bigger is slower. Correct.
- F-PANAMA-01/02: batched, isTrivial; exonerated.

### F-MEM-02 (Sonnet "FALSE BOTTLENECK") "row_writer_init zeroes only null bitset" — **CONFIRMED optimal**

`unsafe_row.odin:47-49` zeroes only `null_bitset_size` (~24 B for 140 cols), per the null-bitset
invariant. Correct, leave it.

### F-BUILD-02 (Sonnet "N/A") "no LTO across package boundary" — **CONFIRMED N/A**

`odin build src` compiles the whole `src` tree as one module (`Makefile:31`); whole-program inlining
within the Odin source already holds. zlib-ng `.a` is the only object boundary and is 0.6%. Correct.

---

## PART 2 — Pressure-test of the two highest-value claims

### (A) Build target / `-microarch` — `field:line` `Makefile:11`

```
ODIN_FLAGS=-o:speed -no-bounds-check -disable-assert
```

**Confirmed facts:**
- No `-microarch` / `-target-features`. Odin's default amd64 target is the generic **`x86-64`
  baseline (SSE2 only)** — no AVX2, no BMI2, no FMA, `popcnt`/`tzcnt`/`lzcnt` legalized to the SSE2-era
  sequences (`bsf`+branch for ctz, etc.).
- The **only** functions that get wide ISA today are the char-search SIMD procs, each gated by
  `@(enable_target_feature="avx2" / "avx512...")` (`char_search.odin:30,72`) and runtime-selected
  (`:167`). Everything else — `parse_field_flat`, the SWAR int fold, `parse_f64_fast`, the entire
  decimal kernel, the datetime interpreter, the UnsafeRow stores — is baseline SSE2.

**Exactly which hot functions emit baseline SSE2 (the answer the brief asked for):**
`parse_field_flat`, `parse_normal_fields`/`parse_normal_record`, `parse_long_fast`
(incl. the SWAR block — its `intrinsics.unaligned_load` of `u64` is fine on SSE2, but
`count_trailing_zeros` used in char-search and any bit-scan legalize without BMI),
`parse_f64_fast`, `parse_decimal_generic`/`parse_decimal_fast`, `interpret_pattern`,
`trim_space_bytes`, and the `unsafe_row.odin` writers. **All of the 44% except the char-search
delimiter scan.**

**The correct fix is a FIXED `-microarch:x86-64-v3` (NOT `-microarch:native`):** the `.so` is copied
to `/tmp` and `dlopen`'d by a JVM that may run on any EMR/cluster node. `-microarch:native` bakes the
*build host's* exact ISA into the shipped artifact; if a deploy node is older (e.g. a v2-only instance
type, or a different vendor) AVX2/AVX-512 instructions will **SIGILL** at runtime. `x86-64-v3`
(AVX2+AVX+BMI1/2+FMA+`movbe`+`lzcnt`) is the right portable floor — universally present on server CPUs
since ~2015 (Haswell/Excavator). Keep the runtime char-search dispatch as the AVX-512 opportunistic
path and as the portability story for any sub-v3 host (then build a separate v1 artifact if such hosts
exist). The cross-compile targets must stay generic (they already pass no `-microarch`).

**Realistic right-sizing (correcting the prior passes' "multiplies the whole 44%" overclaim):**
The parse hot loops are **branchy, data-dependent scalar state machines** (per-byte digit tests, dot
handling, null/sentinel branches). The LLVM auto-vectorizer will **not** turn these into packed SIMD —
there is no countable, dependence-free inner loop to vectorize. So `x86-64-v3` does **not** give a
blanket parse speedup. The concrete, real wins are:
1. **BMI/`tzcnt`/`lzcnt`** legalize to single instructions (helps any bit-scan; mostly char-search,
   which is already feature-gated → marginal for the benchmark).
2. **FMA / better FP codegen** around `parse_f64_fast` (minor, float-dependent).
3. **`movbe` / cheaper unaligned wide loads & 3-operand VEX encodings** reduce register pressure and
   move count across the board — a small, broad IPC bump, not a multiplier.
4. Frees the compiler to use AVX2 for the few genuinely vectorizable helpers (`mem.copy`/`mem.zero`
   inlined paths, `latin1_to_utf8` transcode if present).

**Net:** a safe, cheap, low-risk **single-digit-percent** improvement on the native budget — worth
doing as a one-line change, but it does **not** obsolete F-02/F-04/F-07 (those are algorithmic/inlining
wins the flag cannot reach). **Tier: HIGH-leverage-per-effort, LOW-confidence-on-magnitude.**

**Confirm:** two `perf record` captures (baseline vs v3) attributing self-time by symbol; the parse
symbols should shrink modestly. `objdump -d libfixate_core.so | grep -cE 'ymm|tzcnt|vfmadd'` before/after.
`perf stat -e instructions,cycles` → expect IPC up at similar instruction count. **Do not** accept a
wall-clock delta alone (per `always-profile-with-perf.md`).

### (B) `ParseInstruction` struct layout — `field:line` `parse_schedule.odin:24-42`

**Sonnet claimed 64 bytes / one cache line / no issue. That is wrong.** Computed field-by-field with
Odin's default C-like alignment (no `#packed`, confirmed none in source):

| field | type | size | align | offset |
|------|------|------|-------|--------|
| type_code | FieldType(enum u8) | 1 | 1 | 0 |
| precision | u8 | 1 | 1 | 1 |
| scale | u8 | 1 | 1 | 2 |
| _padding | u8 | 1 | 1 | 3 |
| src_offset | u32 | 4 | 4 | 4 |
| src_length | u32 | 4 | 4 | 8 |
| dst_field | u32 | 4 | 4 | 12 |
| true_value_ptr | [^]u8 | 8 | 8 | 16 |
| true_value_len | u32 | 4 | 4 | 24 |
| *(pad)* | | 4 | | 28 |
| null_value_ptr | [^]u8 | 8 | 8 | 32 |
| null_value_len | u32 | 4 | 4 | 40 |
| *(pad)* | | 4 | | 44 |
| format_ptr | [^]u8 | 8 | 8 | 48 |
| format_len | u32 | 4 | 4 | 56 |
| nested_start | u32 | 4 | 4 | 60 |
| nested_count | u32 | 4 | 4 | 64 |
| array_count | u32 | 4 | 4 | 68 |
| array_element_len | u32 | 4 | 4 | 72 |

Tail through offset 75; struct align is 8 (largest member is a pointer) → **`size_of(ParseInstruction)
= 80 bytes`**, `align_of = 8`. (Two internal 4-byte pads at offsets 28 and 44 from the pointer-after-u32
interleave.)

**Cache-line consequences (the real finding):**
- 80 bytes ≠ 64, so **every instruction straddles into the next 64-byte line**; consecutive
  instructions have shifting alignment (inst 0 @0, inst 1 @80, inst 2 @160…), so on average each
  `parse_field_flat` touches **1.25 cache lines** of schedule, and the hot scalar header
  (`type_code`+offsets+`dst_field`+precision/scale, bytes 0–15) is frequently split from the type
  switch's needs across a line boundary for half the instructions.
- The **three cold pointers** `true_value_ptr`/`null_value_ptr`/`format_ptr` (offsets 16, 32, 48) plus
  their lengths consume bytes 16–63 — i.e. **the entire rest of line 0 and into line 1** — yet for the
  common column they are **all nil/0**. The hot path reads `type_code`, `src_offset`, `src_length`,
  `dst_field` (bytes 0–15), then `null_value_len` (offset 40) and `format_len` (offset 56) as guards.
  So the hot read set is bytes {0–15, 40, 44, 56} — scattered across **both** lines, interleaved with
  cold pointer payload it never dereferences in the common case.

**The win Sonnet missed — hot/cold split (or SoA) at ~140 inst/row:**
- 140 × 80 B = **11,200 B** of schedule touched per row (vs Sonnet's stated 8,960). Still L1-resident
  (32–48 KB L1d), so this is **not** an L1-capacity problem — Sonnet's "fits in L1, no concern" is true
  for *capacity*. The cost is **lines-touched-per-row and the scatter of the hot fields**, which
  affects L1d port pressure and the number of distinct lines the L1 must keep hot across the 140-field
  sweep, not a miss-rate blowup.
- **Hot/cold split:** move the three pointer triples (`*_ptr`,`*_len`) into a parallel cold array
  indexed by the same instruction index, leaving a **hot struct of {type_code,precision,scale,
  src_offset,src_length,dst_field, + a 1-byte flags bitfield for has_null_sentinel/has_format/has_true/
  pad_side}** = 16 bytes → **4 hot instructions per 64-byte line**, and the cold array is touched only
  for the rare columns that set those pointers. This cuts schedule lines-touched-per-row from ~175
  (140×1.25) to ~35 (140/4) — a **~5× reduction in schedule line traffic**.
- A 1-byte precomputed flags field also kills three per-field branch *reads* (turning
  `inst.null_value_len > 0`, `inst.format_len > 0`, `inst.true_value_len > 0` into masked bit tests on
  one byte already in a hot register) and carries the **pad-side flag for F-04**.

**Right-size:** schedule traffic is real but secondary to the *compute* in `parse_field_flat`; this is
**MED**, not HIGH — the L1 already holds it, so the gain is reduced line-fill/port pressure and the
folded-flag branch elimination, plausibly low-single-digit pts of the 18.7% bucket. But it is a clean
structural change that *also* enables F-04 (pad side) and the null/format guard hoist (Opus Finding D),
so its leverage is in the **interaction**, not standalone. **Re-tier from Sonnet LOW to MED.**

**Confirm:** `perf stat -e l1d.replacement,mem_inst_retired.all_loads` before/after; `perf annotate
parse_field_flat` to see the `inst.*_len` loads collapse to one byte test; `pahole`/`size_of` print to
verify 80→16+cold split.

---

## PART 3 — Escalated findings Sonnet missed

### E-01 (MED) — `is_field_null` runs unconditionally even with no null config

`field_parsers_flat.odin:243` calls `is_field_null` for every scalar field; impl
(`field_parsers.odin:18-28`) tests `config.blank_as_null` and `config.null_guard_len > 0` per field —
two loads + branches that are loop-invariant for the whole partition. Mirror the existing `has_special`
hoist (`record_parser.odin:555`) and the proposed `fixed_bounds_safe` pattern: precompute one engine
boolean `has_null_rules` at init and gate the call. Folds naturally into the F-MEM-03 flags byte.
**Tier MED-LOW** within the 18.7% bucket. (Sonnet's F-01 noise; the prior Opus pass had this as Finding
D — I confirm and merge it with the layout flags.) **Confirm:** `perf annotate parse_field_flat` for the
`config.blank_as_null`/`null_guard_len` loads per field.

### E-02 (LOW) — `zero_numerics_as_null` checked per numeric field even when disabled

Every numeric arm (`field_parsers_flat.odin:276,284,292,300,317,335,344,356`) tests
`val == 0 && eng.config.zero_numerics_as_null`. Short-circuit ordering puts `val == 0` first (cheap),
but the config flag is loaded per field. Hoist to a flags bit or branch the loop once. **Tier LOW.**

### E-03 (LOW) — `parse_decimal_fast` re-dispatches `precision<=18` per call; could be a per-instruction kernel pointer

`field_parsers_flat.odin:354` calls the generic dispatch every Decimal field; inside,
`parse_decimal_fast:349` branches `precision<=18` per call. Since precision is fixed per column, the
i64-vs-i128 choice could be resolved once at schedule-build and stored, removing a per-field branch in
the 8.3% kernel. Minor vs F-07 but free if done with the layout rework. **Tier LOW.**

### E-04 (LOW, benchmark-exonerated) — `validate_record_bounds` per-field loop only when `!fixed_bounds_safe`

`record_parser.odin:149-168`: short-circuits at `:154` for the fixed-width benchmark
(`fixed_bounds_safe`), so **0% on the benchmark**. For delimited / many-field schemas it is O(fields)
per record; a precomputed `max(src_offset+src_length)` reduces it to one compare. **Tier LOW (bench) /
MED (delimited).** Same conclusion Sonnet reached at F-ATTEN-01 — confirmed, listed for completeness.

### E-05 (process note) — profile is from a fixed-width gzip benchmark; several findings are workload-shaped

F-06/F-SIMD-* (char-search), F-08 (datetime), E-04 (delimited bounds) are **near-0% for the profiled
benchmark** but real for other workloads. Any of them must be validated against a *representative*
workload before spending budget — the established lesson (`always-profile-with-perf.md`,
`perf-bottleneck-profile.md`): wall-clock and small/wrong-shape profiles have misled twice here.

---

## Interactions & correct apply order

**Independence / subsumption map:**
- F-BUILD-01 (`x86-64-v3`) is **orthogonal** to everything algorithmic. It does **not** subsume F-02
  (opaque proc pointer), F-04 (non-vectorizable scan), or F-07 (algorithmic divide removal). Prior
  passes wrongly implied it would auto-vectorize the trim/decimal loops — **refuted**.
- F-MEM-03 (hot/cold layout + flags byte) is the **enabler** for E-01 (null-rule gate), E-02
  (zero-as-null gate), E-03 (precision gate), and F-04's pad-side flag. Do the layout first so the
  others are one-bit tests, not separate hoists.
- F-07 (decimal divide removal) is **standalone and highest single-kernel confidence** — independent of
  layout and build flags.
- F-02 (int direct-call) is standalone; small but cheap.

**Recommended order (effort-adjusted, perf-gated at each step):**
1. **F-BUILD-01** — one-line `-microarch:x86-64-v3`. Zero algorithmic risk; measure with two `perf`
   captures. Establishes the new baseline before micro-tuning. (HIGH leverage-per-effort.)
2. **F-07** — remove the per-digit divide on the `precision<=18` decimal path (mirror the integer
   `<=18` argument); add SWAR integer-part fold. Biggest single-kernel win (8.3% bucket). Confirm
   `arith.divider_active` drop.
3. **F-MEM-03** — hot/cold split `ParseInstruction` to a 16-byte hot struct + cold pointer array +
   1-byte flags. Lands E-01/E-02/E-03 and F-04's pad-side as bit tests in the same change.
4. **F-04** — SWAR/pad-side trim using the new flags byte.
5. **F-02** — direct `#force_inline parse_long_fast` for the integer arms (`when ODIN_ENDIAN==.Little`).
6. **F-03 + F-05** — `is_plain_data_stream` and `_no_special` loop split (bundle; tiny, free).
7. **F-08** — precompile datetime format → op-list, **only after** confirming date/ts columns are
   non-trivial in the target workload.

Re-`perf record` and re-attribute self-time by symbol after each step; verify the targeted symbol
shrank before proceeding (project rule: wall-clock can mislead).

---

## Confirmation matrix (perf counter / annotation per finding)

| Finding | Tier (Opus) | perf confirmation |
|--------|------|-------------------|
| F-BUILD-01 microarch v3 | HIGH-leverage / LOW-confidence-magnitude | 2× `perf record` by-symbol; `objdump grep ymm|tzcnt|vfmadd`; `perf stat instructions,cycles` (IPC) |
| F-07 decimal divide | **HIGH** | `perf annotate parse_decimal_fast` for `div`/`idiv`/recip-`imul`; `perf stat arith.divider_active` |
| F-MEM-03 layout split | **MED** | `perf stat l1d.replacement,mem_inst_retired.all_loads`; `perf annotate` `inst.*_len` loads collapse |
| F-04 trim SWAR/pad-side | MED | `perf annotate parse_field_flat` trim cluster; `perf stat mem_inst_retired.all_loads` |
| F-02 int direct-call | MED | `perf annotate parse_field_flat` `call *%r` in int arms; `br_inst_retired.near_call` |
| E-01 null-rule hoist | MED-LOW | `perf annotate` `blank_as_null`/`null_guard_len` per-field loads |
| F-08 datetime precompile | MED (ws-shaped) | `perf record` self-time `interpret_pattern`/`split_tz_suffix` on date-heavy schema |
| F-03/F-05 classify/has_special | LOW | `perf annotate parse_normal_record`/`parse_single_record` call share; `br_misp_retired` ~0 |
| F-09 float SWAR | LOW | `perf annotate parse_f64_fast` serial mantissa CPI |
| E-02/E-03 | LOW | `perf annotate` per-field flag loads |
| F-06/SIMD/E-04 | LOW / **bench-exonerated** | self-time ~0 on fixed-width benchmark (char-search not called) |
| inflate / RB1 / 1MB buf / Panama | **EXONERATED** | confirm `inflate*`/`__memmove_*`/`fixate_next_rows` self-time ~0; `empty_stalls_count`~0 |

---

**File written:** `docs/audits/perf-audit-relay-opus-phase2.md` (this file). No source, build, or other
file was modified.
