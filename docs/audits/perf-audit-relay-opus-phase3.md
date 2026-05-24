# Fixate ODIN Engine — Performance Audit Relay (Opus, Phase 3 — Consolidated Escalation)

**Date:** 2026-05-24
**Auditor:** Claude Opus 4.7 (1M context) — final consolidation pass
**Role:** Synthesize all prior passes (Haiku p1/p2, Sonnet, Opus, Sonnet-relay) against the
real source, resolve disagreements with file:line evidence, push deeper than any single pass,
and emit one prioritized roadmap. **READ-ONLY** — no source/build/benchmark/perf was run.

Inputs reconciled (all present and read):
`perf-audit-haiku.md`, `perf-audit-haiku-pass2.md`, `perf-audit-sonnet.md`,
`perf-audit-opus.md`, `perf-audit-relay-sonnet.md`.
(`perf-audit-relay-opus-phase2.md` was **not present** at read time.)

## Ground truth (anchor for every impact estimate)

From `perf-bottleneck-profile.md` (140-col fixed-width, gzip, `local[*]`), self-time split:

- **~48.5% `[JIT]`** — JVM/Spark plumbing (`foreach`/`count`, UnsafeRow consumption, Panama
  stubs). Largely fixed cost for the harness; not addressable in the ODIN layer.
- **~44.6% `libfixate_core.so` parse:** `parse_field_flat` 18.7%, `parse_normal_record` 14.2%,
  `parse_decimal_fast` 8.3%, `write_array_struct_element_flat` 2.8%.
- **`inflate*` ~0.6%** — negligible. Panama boundary ~0% (batched). memcpy ~0.3% (fixed in 1058f7).

**Arithmetic that governs every estimate:** parse is ~44% of the whole, so a native win is
~halved at total. A 2× parse win → +22% total; a 10% parse win → +4.4% total. The big-file
profile (12×1.2 GB) confirms the same shape (~50% parse / ~12% JVM / ~1% inflate) and is the
correct scale to confirm at — small-file profiles hid the memcpy-amplification bug. Per the
project rule, every estimate below is a hypothesis **to be confirmed with `perf`, not wall-clock.**

---

## PART 1 — RECONCILED FINDINGS TABLE

Verdict legend: **REAL** (act on it) · **REAL/COND** (real only for a data shape) ·
**EXONERATED** (profile says no) · **DISPUTED→adjudicated**.

| ID | Candidate | Raised by | Consensus verdict | Correct mechanism (file:line) | Right-sized impact vs 44% parse |
|----|-----------|-----------|-------------------|-------------------------------|--------------------------------|
| **R1** | Generic baseline x86-64 build target | Sonnet (F-BUILD-01), Opus (A), Sonnet-relay (S-01) | **REAL — top leverage** | `Makefile:11` has `-o:speed -no-bounds-check -disable-assert`, **no `-microarch`**. Only `@(enable_target_feature)` char-search procs get AVX2/512; the entire 44% (parse_field_flat, decimal, float, trim, transcode) is SSE2/no-BMI. | Multiplier across the whole 44%; class-of-codegen uplift. Unquantifiable until measured — but it is the only single change touching every parse symbol. |
| **R2** | Decimal per-digit hardware divide | Haiku p1/p2 (F3), Sonnet (F-07), Opus (F), Sonnet-relay (S-05) | **REAL/COND** (decimal-heavy) — **mechanism corrected below** | The dominant divide is in `accumulate_single_digit` **lines 169 & 177** (`(max_val - digit)/10` per integer-part AND within-scale digit), **not** primarily `decimal_apply_padding:234`. `parse_decimal_fast` = 8.3%. | i64 path can drop the guard entirely (precision≤18 ⇒ cannot overflow), mirroring the int `<=18` proof. ~1–2% of the 8.3% if reciprocal-folded; up to most of the per-digit cost if a real `idiv` is emitted. |
| **R3** | Indirect dispatch blocks int-path inlining | Sonnet (F-02), Opus (B), Sonnet-relay (S-02) | **REAL** (mixed) / **REAL/COND** (all-int) | `field_parsers_flat.odin:274,282,290,298,315,333` call `eng.dispatch.parse_long` (proc ptr from `engine.odin:136`, `main.odin:189`). Blocks inlining of the short SWAR `parse_long_fast` + fusion of the immediately-following bounds check. | Fraction of 18.7%. 1–3% mixed, 3–7% all-integer schema. The memory note explicitly accepts this cost — re-measure now that parse is the bottleneck. |
| **R4** | `trim_space_bytes` scalar two-pass per field | Sonnet (F-04), Opus (C), Sonnet-relay (S-04); Haiku brief | **REAL** | `integer_parser.odin:83-95`; called at `field_parsers_flat.odin:242` for **every** scalar field, and **again** at `parse_array_element_flat:50`. Trailing-space scan walks the full pad on right-justified fixed-width fields. | Real share of 18.7%. SWAR (load tail word, `tzcnt` on non-space mask) replaces the reverse scan. Partly self-resolves after R1. |
| **R5** | Datetime format re-interpreted per value | Haiku (F5), Sonnet (F-08), Opus (H), Sonnet-relay (H-05) | **REAL/COND** (date/ts-heavy) | `interpret_pattern` (`datetime.odin:153-358`) re-walks the format with nested run-count loops per value; `split_tz_suffix` (`:368`) does a fresh NUL scan per value (called at `:421,437`). Format is fixed per column. | Near-zero on the numeric benchmark; the whole `interpret_pattern`+`split_tz_suffix` cost on a timestamp-heavy schema. Precompile a token program at schedule build. |
| **R6** | `determine_record_type` per-record fn call | Sonnet (F-03), Opus (E), Sonnet-relay (S-06) | **REAL — small** | `record_parser.odin:39-60`, called unconditionally at `parse_single_record:696`. Non-inlined call + 2 config compares per record even when `record_type_col_idx<0 && skip_header==0`. | Fraction of 14.2%. ~0.2–0.5% of parse. Hoist an `is_plain_data_stream` flag. |
| **R7** | Branch hints on float/long fast paths | Haiku (F2/F9), Sonnet-relay (H-02) | **REAL — layout only** | `parse_f64_fast:48` (digit) & `:64` (envelope) lack `intrinsics.expect`; `parse_long_fast:145` (`num_digits<=18`) also lacks one. Contrast `parse_long_fast:164,173` which have them. | DISPUTED magnitude (see below). Layout/cold-block placement, not runtime prediction on homogeneous fixed-width. ~0.3–0.7% parse, 30-min effort. |
| **R8** | `has_special` branch inside field loop | Sonnet (F-05), Sonnet-relay (S-07) | **REAL — tiny / layout** | `record_parser.odin:555-566`: `has_special` hoisted per-record (good) but tested per-field (140×/row). Well-predicted; cost is decode bandwidth + it blocks a tighter inner loop. | <1% but free; enables better future autovectorization of the inner loop. |
| **R9** | Per-field null checks redundant | Haiku p1 (F1, "3 checks, 2–3%"), Haiku p2 ("1–1.5%") | **DISPUTED→adjudicated DOWN to LOW** | `field_parsers_flat.odin:236-259`: there are **two** checks, second gated by `!is_null && null_value_len>0` (short-circuit). `is_field_null` (`field_parsers.odin:18`) is two L1-cached config loads + predictable branches. | Haiku's "2–3%" is a 4–8× overestimate. Real cost ≈ two loop-invariant config loads/field. Fix is the `has_null_rules` hoist (R6-style), ~0.3–0.7%. Mark **LOW**. |
| **R10** | `ParseInstruction` hot/cold layout | Sonnet-relay (S-03, NEW) | **REAL — small, low-risk** | `parse_schedule.odin:24-42`: struct is **80 bytes** (see layout below). `dst_field` (hot) sits at offset 12, before the 3 cold pointer pairs; `null_value_len`/`format_len` (checked every field) live at 40/56 — a second/third cache line. | Reduces L1 footprint of the schedule sweep. Field-reorder (R10a) is ABI-free and trivial; SoA split (R10b) is heavier. |

### Disagreements adjudicated against source

- **R9 (null checks):** Haiku p1 said "three consecutive null checks … 2–3%". Source shows **two**
  (`:243` global `is_field_null`, `:256` per-column sentinel) with the second short-circuited by
  `!is_null && inst.null_value_len > 0`. Sonnet-relay's correction (LOW, root cause = two
  loop-invariant config loads, not redundant memcmp) is **correct**. Adopt the LOW rating and the
  `has_null_rules` hoist; merge with R6 into one "init-time hoist" change.
- **R2 (decimal divide):** Haiku p1 claimed `decimal_apply_padding` "loops unconditionally even at
  target scale" — **false** (it's a `while`, zero iterations when already at scale). Haiku p2/Sonnet
  re-pointed at the divide. **This pass corrects the location further:** the hot divide is in
  `accumulate_single_digit:169,177`, executed on every integer-part digit and every within-scale
  fractional digit — i.e. on the bulk of the field's bytes — whereas `decimal_apply_padding:234`
  only runs for the (usually few) trailing zero-pad iterations. The prior passes under-emphasized
  the accumulate-loop guard. The i64 fast path (`precision<=18`) can drop **all** of these guards.
- **R7 (branch hints):** Haiku rated HIGH (1–2%); Sonnet-relay rated LOW-MED (layout, ~0.3–0.7%).
  Adjudicate to **LOW-MED**: for homogeneous fixed-width columns the predictor saturates after a
  few rows, so the win is static block placement (cold `strconv` fallback moved out of line), not
  misprediction reduction. Still worth doing — it's a 30-minute, zero-risk change.
- **R3 (dispatch):** all passes agree it's real; the spread is impact (MED vs MED-HIGH). The memory
  note (`kernel-dispatch-table.md`) is the deciding context: the indirect call was a **deliberate,
  accepted** trade for uniform swappable kernels, with the int path called out as the casualty. So
  this is a *re-measure-the-accepted-tradeoff* item, not a defect. Keep dispatch for f64/decimal.

---

## PART 2 — NET-NEW FINDINGS (verified against source; not surfaced — or under-specified — by prior passes)

### N1 [HIGH-value, LOW-effort] — Decimal: kill the per-digit divide in `accumulate_single_digit`, not just in padding

**Where:** `decimal/decimal_parser.odin:169` and `:177` — `if state.accum > (max_val - T(digit_val)) / 10 do return false`, inside `accumulate_single_digit`, which is invoked once per digit from `decimal_accumulate_digits:208`.

Prior passes located the decimal divide at `decimal_apply_padding:234`. That guard runs only on the trailing zero-pad iterations (few). The **per-byte** guard is in `accumulate_single_digit`, on the hot path for the integer part (`:177`) and within-scale fractional digits (`:169`). This is the kernel that makes `parse_decimal_fast` 8.3%.

**The fix mirrors the integer fast path's own proof (`integer_parser.odin:145-160`):** for `precision <= 18` (the i64 monomorph, the default via `parse_decimal_fast:349`), the unscaled value is constrained to `< 10^precision <= 10^18 < 9.22e18 = MAX_I64`, AND the parser already enforces that with the final `state.accum >= limit` check at `:323`. So within the i64 path the per-digit `idiv` is **statically unnecessary** for the first ≤18 significant digits — exactly the argument that removed the integer guard for `num_digits<=18`. Concretely: pass a precomputed `unscaled_limit = 10^precision` into the i64 accumulate and drop the `(max_val-digit)/10` guard, relying on the existing final-limit check (the accumulator cannot wrap u63 before exceeding `10^precision` for precision≤18). Keep the precise guard only on the i128 path (`precision>=19`).

**Why net-new:** all prior passes proposed either hoisting `max_val/10` to a constant or special-casing `decimal_apply_padding`. None applied the "≤18 digits can't overflow" elimination to the *accumulate* loop, which is where the bytes actually are.

**Confirm with perf:** `perf annotate parse_decimal_generic` — look for `idiv`/`div` (or the `imulq $reciprocal; shr` form of `/10`) inside the digit loop; that line's sample share is the prize. `perf stat -e arith.divider_active` on a decimal-heavy schema quantifies divider occupancy before/after. Isolate by comparing `parse_decimal_fast` self-time on a decimal-heavy vs decimal-free schema.

### N2 [MED, MED-effort] — The trim/null prologue is duplicated across the row path AND the array-element path

**Where:** `parse_field_flat:242-256` (row path) **and** `parse_array_element_flat:50-59` (array element path). Both call `trim_space_bytes` + `is_field_null` + the per-column sentinel `mem.compare`.

Every trim/null optimization in the prior passes (R4 SWAR trim, R9 `has_null_rules` hoist) was scoped to `parse_field_flat` only. `parse_array_element_flat` carries the identical prologue and is on the hot path for any schema with arrays/structs (the profile shows `write_array_struct_element_flat` at 2.8%). **Any trim/null change must be applied to both, or arrays silently keep the slow path.** A shared `#force_inline trim_and_nullcheck(eng, record, inst) -> (trimmed, is_null)` helper would prevent the two from drifting (they already differ subtly: the row path guards `Struct/Array` and uses `fixed_bounds_safe`; the array path always does `start+length>len(record)`).

**Confirm with perf:** `perf annotate parse_array_element_flat` — confirm the same trim/`is_field_null` cluster appears; on array-heavy schemas its share rides with the 2.8% `write_array_struct_element_flat`.

### N3 [LOW-MED, LOW-effort] — `ParseInstruction` field reorder is a free L1 win; no `#assert(size_of)` guards the layout

**Where:** `blueprint/parse_schedule.odin:24-42`. Computed layout (Odin natural alignment):

```
0  type_code(1) 1 precision(1) 2 scale(1) 3 _padding(1)
4  src_offset(u32)  8 src_length(u32)  12 dst_field(u32)
16 true_value_ptr(ptr) 24 true_value_len(u32) [+4 pad]
32 null_value_ptr(ptr) 40 null_value_len(u32) [+4 pad]
48 format_ptr(ptr)     56 format_len(u32)
60 nested_start(u32) 64 nested_count(u32) 68 array_count(u32) 72 array_element_len(u32)
=> 76 bytes, padded to 80 (8-byte align)
```

Hot fields touched on the common scalar path: `type_code`(0), `src_offset`(4), `src_length`(8), `dst_field`(12) — then `null_value_len`(40) and `format_len`(56), which straddle the cold pointer pairs into the 2nd/3rd line. The cold `true_value_*` (Boolean-only) shares line 0 with the hot scalars.

**Reorder (ABI-free — this struct is engine-internal, never FFI-exposed):** move `null_value_len` and `format_len` up next to the scalars (e.g. after `dst_field`), pushing all three cold pointers to the tail. Then the hot read set fits in the first ~24 bytes → ~2.5 hot instructions per 64-byte line vs ~0.8 today. For 140 cols the hot working set drops from ~11 KB to ~3-4 KB. Also add `#assert(size_of(ParseInstruction) == 80)` (currently absent) so the layout is pinned against accidental regressions. This is strictly simpler and lower-risk than Sonnet-relay's SoA split (R10b); do the reorder first.

**Confirm with perf:** `perf stat -e L1-dcache-loads,L1-dcache-load-misses` on a 140-col schema before/after; expect L1 load-miss drop on the schedule sweep.

### N4 [LOW, INIT-effort] — Per-record `row_writer_init` re-zeros the null bitset every row; the slot base is recomputed per field

**Where:** `unsafe_row.odin:47-49` (per-row `mem.zero` of the bitset) and the typed writers (`:75,105,119,…`) recompute `slot_offset = null_bitset_size + field_idx*8` on every store.

The null-bitset invariant (memory note) already removed the per-field RMW — good. Residual: at 140 cols the per-row `mem.zero` is 24 bytes (3 stores) and the per-field `slot_offset` is a load+`imul`+add. Both are genuinely small and Opus-J already flagged them LOW. **Net-new angle:** these two are exactly the kind of scalar arithmetic that R1 (`-microarch:x86-64-v3`) lets LLVM fold/vectorize (the 24-byte zero becomes one masked store; the `*8` becomes an addressing-mode scale). So **do not hand-optimize these — let them ride R1** and re-check `perf annotate` on the write_* procs afterward. Listed so a later pass doesn't spend effort here pre-R1.

### N5 [build lever, verify-only] — Confirm Odin's whole-program TU model; do NOT add LTO

Sonnet (F-BUILD-02) correctly noted `odin build src` compiles the whole `src` tree as one LLVM module, so cross-file inlining is already available and **LTO is N/A** for the Odin code (zlib-ng is the only separate `.a`, and it's 0.6%). This is the key enabler for R3 and N1: once the int/decimal kernels are called directly (or the divide is dropped behind an inlinable boundary), LLVM *can* fuse them — the TU model is not the blocker, the indirect proc pointer is. No build change here beyond R1; flagged so the roadmap's "inlining" claims are grounded.

---

## PART 3 — PRIORITIZED ROADMAP (ROI = impact ÷ effort ÷ risk)

**Ordering rule (hard):** apply the build-target flag **first**, re-profile at realistic scale
(12×1.2 GB, 12-way per the big-file profile), and *only then* act on micro-opts — several scalar
findings (R4 trim, N4 writer arithmetic, parts of R2/N1) may partially self-resolve under
auto-vectorization, and acting before re-measuring risks optimizing code the compiler already fixed.
Each step is gated by a `perf` check confirming the targeted symbol shrank before moving on.

| # | Change | Findings | Effort | Risk | Why this rank | Confirm with (exact counter/annotation) |
|---|--------|----------|--------|------|---------------|------------------------------------------|
| **1** | `-microarch:x86-64-v3` on the x86-64 release build (`Makefile:11`); keep cross targets generic | R1 | XS (1 line) | Low (v3 = Haswell+ AVX2/BMI2/FMA, universal on datacenter CPUs since ~2015; runtime SIMD dispatch stays as the portability fallback) | Single change multiplying across the entire 44%; gates everything else | Two `perf record` captures (baseline vs v3) attributing self-time by symbol; `objdump -d \| grep -c ymm` (expect rise outside char_search); `perf stat -e fp_arith_inst_retired.256b_packed_single,instructions,cycles` (IPC up / fewer instrs) |
| **2** | Drop the per-digit `idiv` in `accumulate_single_digit` for the i64 path (rely on the existing `accum>=limit` check) | R2, **N1** | S | Low-Med (must keep i128 guard; covered by decimal Odin+Scala tests) | Biggest single-kernel win; targets the 8.3% `parse_decimal_fast` at its hottest byte loop | `perf annotate parse_decimal_generic` — `idiv`/`div` gone from the digit loop; `perf stat -e arith.divider_active` drops on decimal-heavy schema |
| **3** | Call `parse_long_fast` directly (`#force_inline`, `when ODIN_ENDIAN==.Little`) from the integer/date(int)/ts(int) arms; keep dispatch for f64/decimal | R3 | S-M | Med (must preserve big-endian fallback + non-x86 scalar path; re-verify all numeric tests) | Unblocks inlining + bounds-check fusion in the 18.7% `parse_field_flat`; large on integer-heavy schemas | `perf annotate parse_field_flat` — `call *%reg` gone from int arms, SWAR body inline; `perf stat -e br_inst_retired.near_call` drops ~1/int-field |
| **4** | Init-time hoists: `has_null_rules` gating `is_field_null`, and `is_plain_data_stream` gating `determine_record_type` | R6, R9 | S | Low | Two cheap branch-elimination hoists in the 18.7% + 14.2% symbols; mirrors the existing `has_special`/`fixed_bounds_safe` pattern | `perf annotate parse_field_flat` (config-flag loads gone) + `parse_normal_record` (`call determine_record_type` gone) |
| **5** | Branch hints: `parse_f64_fast:48,64`, `parse_long_fast:145` | R7 | XS (30 min) | None | Free static layout improvement; cold `strconv` fallback moved out of line | `objdump` around `parse_f64_fast` (cold block relocated); `perf stat -e branch-misses:u` |
| **6** | SWAR `trim_space_bytes` (tail word + `tzcnt` on non-space mask), applied to **both** `parse_field_flat` AND `parse_array_element_flat` via a shared inline helper | R4, **N2** | M | Med (correctness of leading/trailing bounds; trim is in the null/parse contract) | Real share of 18.7%; but re-measure after #1 — v3 may auto-vectorize the scalar scans | `perf annotate parse_field_flat`/`parse_array_element_flat` — trim loop cluster shrinks; `perf stat -e mem_inst_retired.all_loads` |
| **7** | `ParseInstruction` field reorder (cold pointers to tail) + `#assert(size_of==80)` | **N3**, R10 | S | Low (internal struct, no FFI) | Cheap L1 footprint win on the schedule sweep; do reorder before any SoA split | `perf stat -e L1-dcache-load-misses` before/after on 140-col schema |
| **8** | Precompile datetime format → token program at `build_parse_schedule`; resolve `split_tz_suffix` once | R5 | M (4-6h) | Med | Schema-gated: near-zero on numeric benchmark. Apply only if profile shows `interpret_pattern`/`split_tz_suffix` self-time on a date/ts-heavy schema | `perf record -g` from `parse_field_flat`; `perf annotate interpret_pattern` (nested run-count loops) |
| **9** | Split `parse_normal_fields` into `_special`/`_no_special` loops | R8 | S | Low | Tiny; mostly enables tighter inner-loop codegen. Defer behind the above | `perf stat -e branches:u`; inner-loop `objdump` |

**Interactions:**
- #1 → #6 and #1 → N4: v3 auto-vectorization may absorb part of the trim and writer-arithmetic
  cost; re-profile after #1 before sizing #6.
- #1 + #3 compound positively: direct call + v3 lets LLVM inline *and* vectorize the integer SWAR
  block for fixed-width int columns.
- #3 → R9/H-08 (per-type bounds fusion): the `val < -128 || val > 127` checks can only fold into a
  saturating compare once the parser is inlined — so #3 must precede any bounds-check micro-opt.
- #7 after #4/#3 stabilize the `parse_field_flat` access pattern (the reorder changes which line
  each field lives on; do it once the hot field set is settled).

## What to NOT chase (profile-exonerated — consensus across all passes + source-confirmed)

- **Decompression / `inflate`** — 0.6%. 30:1 gzip (pad spaces) decompresses ~free.
  Confirm it stays low: `perf record` self-time on `inflate*` and `__memmove_*` ≈ 0%.
- **1 MB `local_buf` decode buffer** — deliberately fixed; bigger is *slower* (inflate L2 spill,
  ~3.5%@1MB→5.5%@16MB). Do not "tune up." (`decode-buffer-fixed-1mb.md`.)
- **RB1 ring / semaphore / false sharing** — `RingBuffer1Header._pad1[48]`/`_pad2[56]` already put
  `write_ptr`/`read_ptr` on separate lines (`ring_buffer.odin:18-28`); parser parks (no busy-spin).
  Parse-bound, not stall-bound — confirm `empty_stalls_count`≈0 in `fixate_get_metrics` instead.
- **memcpy amplification** — fixed in 1058f77 (feed zlib the contiguous RB1 span, no temp copy);
  44%→0.3% at scale.
- **Panama boundary** — batched per-batch downcalls (`fixate_next_rows`, `main.odin:529+`); ~0%.
  The 48% JVM is Spark's UnsafeRow consumption, not the boundary.
- **AVX-512 char_search dispatch** — `char_search_select` (`char_search.odin:167`) correctly gates
  on `avx512f/bw/vl` and selects once into `eng.dispatch`. Not a finding.
- **Integer SWAR tail loop** — scalar tail (`integer_parser.odin:162-167`) has a `accum*10+digit`
  data dependency that prevents SIMD; already optimal. Already has its `expect` hint.
- **Unaligned SWAR loads** — ~1 cycle cross-line on Sandy Bridge+; not measurable.
- **Arena bump allocator, `pre_touch`, schedule build, filter copies** — all one-time init.
- **`row_writer_init` bitset zero** — 24 bytes/row; let R1 fold it (N4), don't hand-tune.
- **LTO** — N/A; `odin build src` is already one whole-program TU (N5).

---

## SUMMARY — what is net-new from this synthesis

1. **N1 (corrected mechanism + new fix):** the decimal divide that matters is the **per-digit guard
   in `accumulate_single_digit:169,177`**, not `decimal_apply_padding:234`; and the i64 path can
   eliminate it outright using the same "≤18 digits can't overflow / final-limit check already
   exists" proof the integer kernel uses. Prior passes only proposed constant-folding `max_val/10`.
2. **N2:** the trim/null prologue is **duplicated in `parse_array_element_flat:50-59`** — every
   prior trim/null fix was scoped to `parse_field_flat` only and would silently miss the array path
   (which rides the 2.8% `write_array_struct_element_flat`). Proposes a shared inline helper.
3. **N3:** computed `ParseInstruction` is **80 bytes** with cold pointers interleaved among hot
   scalars and **no `#assert(size_of)`**; a free, ABI-free field reorder beats the heavier SoA split
   and should precede it.
4. **N4/N5:** explicit *don't-pre-optimize-before-R1* guidance for the writer arithmetic and the
   bitset zero, and confirmation that **LTO is N/A** (whole-program TU) so the inlining wins hinge on
   R3's direct call, not a link flag.
5. **Adjudications:** R9 down-rated to LOW with source proof (two gated checks, not three); R2's
   location corrected; R7 settled at LOW-MED (layout, not prediction); R3 framed as re-measuring a
   *deliberately accepted* tradeoff per the dispatch-table memory note.

**Reconciled top-5 by ROI:** (1) `-microarch:x86-64-v3` build flag → (2) drop decimal per-digit
divide on the i64 path → (3) direct inlinable `parse_long_fast` for integer arms → (4) `has_null_rules`
+ `is_plain_data_stream` init hoists → (5) float/long branch hints. Each is perf-gated; re-profile at
realistic scale after #1 before the rest.

**Only `docs/audits/perf-audit-relay-opus-phase3.md` was written. No source modified, no
build/benchmark/perf run, nothing committed or pushed.**
