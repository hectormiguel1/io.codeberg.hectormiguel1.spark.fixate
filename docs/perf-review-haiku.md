# Fixate — Performance Review (Haiku 4.5)

> Independent review focusing on net-new optimization opportunities beyond the prior
> comprehensive analysis. This review surveys the codebase for incremental gains,
> architectural improvements, and edge cases in the native parser and FFI layers.
> Established high-impact items (#1 Decompression overlap, #2 Columnar output, #3 Splittable
> inputs, and #4 Branchless numeric parsing) from the prior review remain the top tier
> and are not re-proposed here.

---

## Executive summary

The Fixate engine has strong architectural foundations (batched FFI, SIMD delimiter search,
flat parse schedule, decimal fast-path, gated rdtsc profiling) and clear bottleneck
identification (parse-bound on full-schema, decompression-bound on aggregates). The prior
review's top recommendations (#1–#3) target the hard floors directly; this review focuses
on complementary micro-optimizations, correctness refinements, and secondary paths that
can yield medium ROI with modest effort.

**Key findings:**
- The **row-writer null bitset** zeroes on every row and clears per-field; for non-null
  schemas most of the clear work is redundant (init zeros the bit, write clears it again).
- **Integer parser** per-digit divide on overflow guard is a hot micro-op; width-aware
  hoisting avoids ~50% of the guard checks on fixed-width fields.
- **Trim-and-parse double-scan** in numeric paths — trim is called for every field, then
  numeric parsers re-scan leading whitespace (visible in `parse_decimal_fast`, `parse_long_fast`).
- **Wrap-around copy in decompression** (`rb1_temp_buf`) is a per-wrap memcpy that blocks inflate;
  dual-`inflate` call or streaming into wrapped segments can hide it.
- **Trivial downcall invariant** (`isTrivial` with no blocking) is correctly enforced but could
  benefit from explicit documentation and optional bounds check.
- **Memory alignment** — RB1 header struct has explicit padding but cache-line alignment not verified;
  pre-touch strides 4 KB but huge pages (2 MB) would reduce TLB misses.
- **Float/Double parsing** still uses general `strconv.parse_f64` for all exponent forms; a
  fixed-width fast lane is underutilized compared to the decimal module's technique.

---

## Prioritized suggestions (highest ROI first)

### 1. Redundant null-bit clear in row-writer typed writes

- **Layer:** native parse / memory
- **What:** `row_writer_init` zeroes the null bitset once per row (line 48 in `unsafe_row.odin`).
  Then every field write calls `row_writer_clear_null` unconditionally before storing the slot
  (lines 96, 112, 128, 143, 159, 175, 192 in `unsafe_row.odin`). For non-null fields the clear
  is a redundant read-modify-write: the bit is already zero from init. Optimization: drop the
  unconditional clear; only set bits on null (via `row_writer_write_null`). Rely on init-zero
  for the common path.
- **Why:** On wide schemas (140 columns) with predominantly non-null data, the per-field
  `word_ptr^ &= ~(u64(1) << bit_idx)` is a dependent load-modify-store on a hot bitset cache line.
  Eliminating it removes per-field overhead in the hottest parse loop.
- **Expected impact:** Med on full-schema with non-null data; Low on null-heavy schemas; zero on
  aggregate (one row per partition).
- **Effort:** S — audit all typed `write_*` procs in `unsafe_row.odin` and array/struct nested
  writers; ensure every writer path init-zeros its bitset exactly once. Preserve the zero-slot
  logic in `row_writer_write_null`.
- **Risk:** Med — subtle null-tracking bug if a writer re-uses a buffer without init or skips the
  zero. Must verify with existing unit tests for nested/reused buffers.

---

### 2. Hoist width-aware integer overflow checks in fixed-width mode

- **Layer:** native parse
- **What:** `parse_long_fast` (`integer_parser.odin`, line 60) checks per-digit overflow with
  `if accum > (limit - digit) / 10`. On fixed-width fields where the width W is known per column,
  a field of width W cannot overflow i64 if W <= 18 (signed i64 fits ~19 digits). When the engine
  is in fixed-width mode (`engine.config.record_length > 0`) and `inst.src_length <= 18`,
  pre-compute a "no_overflow" flag in the `ParseInstruction` (or in `build_parse_schedule`)
  and pass it to `parse_long_fast` or a specialized `parse_long_fast_unchecked`. This hoists
  the check from the per-digit loop to build time.
- **Why:** The divide-by-10 on every digit is a dependent hardware divide on the hot path (~19%
  of full-schema parse). On fixed-width with W <= 18 the check is statically unnecessary; removing
  it recovers several IPC cycles per field.
- **Expected impact:** Med-High on full-schema numeric-heavy reads; negligible on delimited or
  very-wide numeric fields; zero on aggregates with few numeric columns.
- **Effort:** M — extend `ParseInstruction` with a `no_overflow` flag, update
  `build_parse_schedule` to compute it, thread the flag through parse calls, and add a branchless
  unchecked variant of `parse_long_fast`.
- **Risk:** Low — the unchecked variant is only used when the width provably fits; keep the
  checked variant as the safe fallback and audited default.

---

### 3. Fuse trim + null-check for numeric fields (eliminate double-scan)

- **Layer:** native parse
- **What:** `parse_field_flat` calls `trim_space_bytes` (line 246), which scans leading and trailing
  whitespace in two loops. Then `is_field_null` checks length/guard (line 247). Then `parse_long_fast`
  or `parse_decimal_fast` skips leading whitespace again. For numeric fields, the trim is applied
  globally before type-dispatch, but numeric parsers tolerate surrounding whitespace, so the
  explicit trim is redundant work before numeric paths. Restructure: (a) for non-struct/array,
  call a fused `trim_and_check_null` that scans once, detects "all whitespace" → null, and
  returns the trimmed slice; (b) for numeric types, pass the trimmed slice directly to parsers
  that already skip leading whitespace (they become "skipLeading" variants that detect the end of
  numeric content without re-trimming). (c) String/Boolean types still need the trim.
- **Why:** The two-loop trim is invoked 140× per row; fusing it with null-check into one scan
  and skipping redundant numeric-parser whitespace loops removes measurable overhead from the
  ~19% `parse_field_flat` hot spot.
- **Expected impact:** Med on full-schema; Low-Med on numeric-pruned scans (fewer columns to trim).
- **Effort:** M — reorganize `parse_field_flat`, create `trim_and_check_null`, update numeric
  parsers to accept untrimmed input (only skipping leading whitespace, detecting "all-space" as null
  in the same scan).
- **Risk:** Low-Med — must preserve exact null/blank-as-null semantics, especially the interaction
  with `zero_numerics_as_null` and per-column null sentinels.

---

### 4. Split wrap-around inflate into two calls instead of one memcpy

- **Layer:** decompression / memory
- **What:** In `io_thread_setup_stream_inputs` (`parser/io_thread.odin`, lines 36–45), when the
  unread data wraps the ring buffer (read_idx + unread > capacity), the code copies both halves
  contiguously into `rb1_temp_buf`, then inflates from that temp buffer. This staging copy can
  be avoided: instead of one `inflate` call on the contiguous temp, call `inflate` twice — once
  on the first part (up to wrap) and again on the second part. zlib inflate is resumable across
  `avail_in` boundaries (it maintains state in the stream); the two calls accumulate `consumed`
  and `produced` correctly. This turns a memcpy + inflate into inflate-twice, trading memory
  bandwidth for CPU.
- **Why:** On decompression-bound workloads the memcpy bandwidth competes with inflate for L2/L3;
  eliminating the wrap-around copy frees bandwidth and latency for the inflate kernel.
- **Expected impact:** Med on agg/few-column with wrapped ring-buffer fills (roughly every `rb1_size`
  of unread data); Low on full-schema (parse still dominates).
- **Effort:** M — modify `io_thread_setup_stream_inputs` to set up the stream for the first part,
  call inflate, accumulate consumed/produced, then set up for the second part and call inflate again.
  Must correctly handle Z_BUF_ERROR and Z_STREAM_END on either half, and update the caller to
  handle dual-call bookkeeping.
- **Risk:** Med — inflate state transitions and error handling across two calls; zlib must reset
  correctly between calls. Needs careful testing on wrapped scenarios.

---

### 5. Cache-line align RB1 header to prevent false sharing

- **Layer:** memory / threading
- **What:** The `RingBuffer1Header` struct (lines 5–14 in `ring_buffer.odin`) has explicit
  padding (`_pad1`, `_pad2`), but the size is not enforced to align to a cache line (64 bytes
  on most x86). The header is accessed frequently by both producer (Scala background thread,
  writing `write_ptr`) and consumer (Odin executor thread, reading both `write_ptr` and `read_ptr`).
  If the struct is not cache-aligned, the two pointers may share a cache line and cause false
  sharing between cores. Action: assert or static-check that the struct size is a multiple of 64,
  or add a `@(align = 64)` attribute in the declaration.
- **Why:** False sharing on the write_ptr and read_ptr fields causes coherency traffic between
  cores even when one core writes and the other only reads different fields. Cache-line alignment
  separates them onto different lines so each core works on its own cacheline.
- **Expected impact:** Low-Med on concurrent workloads; negligible on single-core or highly
  contended cases where coherency traffic is already high. Primarily a latency smoothing win.
- **Effort:** S — add alignment directive or struct layout assertion; verify the result.
- **Risk:** Low — pure layout refinement; no logic change.

---

### 6. Optimize pre-touch stride for huge pages (if enabled)

- **Layer:** memory
- **What:** `pre_touch_arena` (`engine/engine.odin`) faults every 4 KB page with `p[i] = p[i]`
  read-modify-write. When the system is configured with transparent huge pages (2 MB), a single
  huge page is mapped on the first access; pre-touching at 4 KB granularity still works but
  misses the opportunity to fault 2 MB at once. If the arena size is known to be huge-page-backed,
  stride by 2 MB instead of 4 KB to reduce pre-touch loop iterations by ~500×. Action: add an
  optional config flag `pre_touch_huge_pages` (boolean) and conditionally stride in
  `pre_touch_arena`.
- **Why:** The pre-touch loop serializes the CPU pipeline (read-modify-write data dependency);
  fewer iterations hide the latency faster. On large arenas (100+ MB) the pre-touch time can be
  measurable.
- **Expected impact:** Low on typical workloads; Med on very-large arenas (500+ MB) or when
  pre-touch is enabled and huge pages are active.
- **Effort:** S — add a stride parameter, branch in the pre-touch loop, and document the
  prerequisite (system huge-page configuration).
- **Risk:** Low-Med — if huge pages are not actually enabled and the stride is 2 MB, only the
  first 2 MB of the arena is faulted and the rest remain on-demand (logical error but not a crash).
  Must verify assumption before enabling.

---

### 7. Explicit trivial downcall invariant documentation and bounds check

- **Layer:** FFI boundary / threading
- **What:** `fixate_next_rows` in `main.odin` is bound with `Linker.Option.isTrivial()`, which
  suppresses safepoint checks. The call is correctly designed to never block (returns -2 on stall,
  doesn't call `fixate_wait_for_data`), but this invariant is implicit. Action: (a) add a prominent
  comment on the `fixate_next_rows` declaration stating that it must never block or run
  unboundedly; (b) optionally add a debug assertion that `MAX_BATCH_SIZE` iterations do not exceed
  a budgeted wall-clock time (e.g., 100 µs); (c) document in the Scala side (`FixatePartitionReader`)
  that the trivial downcall never crosses a safepoint and why.
- **Why:** Trivial downcalls that accidentally block or run long are a subtle source of GC pauses
  and latency cliffs. Documenting the invariant prevents future regressions.
- **Expected impact:** Low on throughput; Med-High on tail latency (p99, GC safepoint-induced
  cliffs). Primarily a correctness and robustness guard.
- **Effort:** S — comments and documentation; optional debug assertion.
- **Risk:** Low.

---

### 8. Per-column encoding pre-bake into parse schedule

- **Layer:** native parse
- **What:** In `parse_field_flat`, the encoding (e.g., Latin-1 vs. UTF-8) is read from
  `eng.config.encoding` inside the string-write path (line 269). The encoding is loop-invariant
  and known at `build_parse_schedule` time. Pre-compute which columns are Latin-1 and bake a
  "needs_transcoding" flag into the `ParseInstruction` so the hot loop doesn't reach through the
  config pointer. Similarly, `zero_numerics_as_null` and `blank_as_null` are per-engine config
  constants that could be pre-resolved.
- **Why:** Reducing pointer indirections and dependent loads in the hot loop improves branch
  predictability and register allocation. The ~19% `parse_field_flat` cost can shed a few
  percentage points via better ILP.
- **Expected impact:** Low-Med on full-schema; negligible on aggregates.
- **Effort:** S-M — extend `ParseInstruction` with per-field resolved flags and update the
  dispatch logic.
- **Risk:** Low — purely a data-layout refactor; semantics unchanged.

---

### 9. Branchless Date/Timestamp i64 conversion (remove signed-extend branch)

- **Layer:** native parse
- **What:** Date and Timestamp are parsed as i64 via `parse_long_fast`, then passed to
  `write_numeric_value`. On lines 288 and 306 in `field_parsers_flat.odin`, they're treated the
  same as Int/Long, meaning the value is already i64. However, the write goes through the generic
  `write_numeric_value` which branches on type code to select the slot write (e.g., `row_writer_write_int`
  for Int vs. `row_writer_write_long` for Long). For Date/Timestamp, the branch can be folded away
  since both are i64; this avoids a branch in the hot path.
- **Why:** Small but clean IPC win on branches in the field-write path.
- **Expected impact:** Low on full-schema; negligible on other workloads.
- **Effort:** S — specialized `write_date_timestamp_value` that skips the type-dispatch branch.
- **Risk:** Low — localized change.

---

### 10. Lazy arena pre-allocation for trailer lines (allocate on first use)

- **Layer:** memory
- **What:** In `init_trailer_pool` (`main.odin`, lines 89–98), if `skip_trailer_lines > 0`,
  the engine pre-allocates T × 65 KB buffers in the arena even if the file has no trailer lines.
  This wastes arena space and pre-touch time. Optimization: allocate the trailer pool lazily
  on the first trailer-line encounter, or at least check whether trailers are actually present
  in the file before allocating.
- **Why:** Reduces arena footprint and pre-touch overhead for configs with trailer buffers that
  are never used.
- **Expected impact:** Low; zero if trailer lines are always configured and used.
- **Effort:** S — restructure trailer pool allocation to be on-demand.
- **Risk:** Low — adds a null-check in the trailer-line handling path.

---

### 11. Aggregate fast-path: skip trim for COUNT(*)

- **Layer:** native parse
- **What:** In `agg_update_record` (`aggregate/aggregate.odin`, lines 38–61), `CountStar` is
  already short-circuited (line 44–45) and doesn't read the record. Good. But for `CountCol`,
  `Sum`, `Min`, `Max`, the code still calls `trim_space_bytes` (line 54). For `CountCol`, the
  value is never parsed, so the trim is unnecessary. Optimization: skip trim for `CountCol`
  and only check null status.
- **Why:** Aggregate mode bypasses most record validation; removing redundant work per record
  tightens the loop.
- **Expected impact:** Low on Phase 5 (COUNT only); negligible elsewhere.
- **Effort:** S — special-case `CountCol` in `agg_update_record`.
- **Risk:** Low.

---

### 12. Unroll SIMD delimiter search small-case (< 16 bytes)

- **Layer:** native parse
- **What:** `char_search_simd128` and `char_search_avx2` both have scalar fallback loops
  for the tail (lines 26–29, 50–53 in `char_search.odin`). For fields smaller than the SIMD
  width (< 16 bytes for SSE, < 32 for AVX2), the loop never enters the SIMD path and runs
  pure scalar, paying the function call overhead. Optimization: add a small inline check
  for n < 16 and dispatch to scalar directly without the loop setup.
- **Why:** Small-field delimiter searches are common in delimited mode; reducing call/loop
  overhead is a micro-opt but clean.
- **Expected impact:** Low on most workloads; slight win on schemas with many short fields.
- **Effort:** S — fast-path branch in the dispatch.
- **Risk:** Low.

---

### 13. Bounds-check hoisting in nested struct/array parsing

- **Layer:** native parse
- **What:** In `write_nested_struct_flat` (lines 11–37 in `field_parsers_flat.odin`), each
  nested field calls `parse_field_flat` which bounds-checks the record window. If the parent
  struct is already bounds-checked (the parent offset + size is within record), the nested
  fields are statically safe. Optimization: when the parent bounds-check succeeds, set a
  flag on the writer or context to skip redundant nested bounds-checks.
- **Why:** Wide schemas with nested structs can see repeated redundant bounds checks; hoisting
  one per struct saves nested-field iterations.
- **Expected impact:** Low-Med on struct-heavy schemas; negligible on flat schemas.
- **Effort:** M — add context or writer flag to signal "bounds already checked"; thread it through
  nested calls.
- **Risk:** Med — must ensure the hoisting is safe (parent bounds check guarantees child safety);
  tricky to audit.

---

### 14. Verify zlib-ng build configuration and chunk sizing

- **Layer:** decompression
- **What:** The Makefile likely builds zlib-ng with `-DZLIB_COMPAT=ON` and default release flags,
  but the actual build may not enable platform-specific optimizations (`-DWITH_OPTIM=ON`, native
  arch features). Additionally, the chunk size handed to inflate (currently `unread`, bounded by
  `rb1_size` of 1 MB) may be sub-optimal if the batch size is tunable. Action: (a) verify the
  zlib-ng build configuration and ensure SIMD/CRC features are enabled for the target arch
  (auto-dispatch does happen, but explicit `-O3` and arch flags help); (b) document or
  experiment with chunk size tuning — larger chunks (e.g., 2–4 MB) may improve inflate
  throughput if memory bandwidth permits; (c) consider exposing `rb1_size` and `local_buf`
  size as tuning parameters (they already exist, but ensure they're documented).
- **Why:** zlib inflate is the 34% floor for agg workloads; even a 10% win on inflate throughput
  directly moves the floor and is high-ROI.
- **Expected impact:** Low-Med on agg/few-column (directly on the floor); zero on full-schema.
- **Effort:** S-M — build verification, documentation, optional parameter tuning.
- **Risk:** Low — mostly investigation and configuration.

---

### 15. String encoding fast-path: detect ASCII-only and skip transcoding

- **Layer:** native parse / memory
- **What:** `latin1_to_utf8_size` and `latin1_to_utf8_copy` (`unsafe_row.odin`) are scalar byte
  loops for Latin-1 strings. When the data is actually ASCII (high bit clear for all bytes), the
  1:1 copy is valid but the byte-by-byte loop is slow. Optimization: add a SIMD pre-pass to
  detect if a 16/32-byte block is pure ASCII (all bytes < 128); if so, bulk-copy the block 1:1
  and skip the per-byte expansion. Only fall back to the per-byte loop for blocks with high bytes.
- **Why:** For Latin-1 schemas that are predominantly ASCII text (common in real-world data), the
  redundant-per-byte loop is pure overhead; SIMD ASCII detection and bulk-copy can process
  gigabytes of ASCII-only blocks in bulk.
- **Expected impact:** Med on Latin-1 string-heavy full-schema; zero for UTF-8/ASCII (already
  single-copy).
- **Effort:** M — SIMD ASCII block detection using movemask, dual-lane copy with fallback.
- **Risk:** Low-Med — boundary handling for blocks straddling ASCII/high-byte.

---

## Measurement and rollout guidance

1. **Prioritize by layer:**
   - Native parse micro-opts (#1–#3, #8, #9, #11, #12): batch and measure together on Phase 1
     (full-schema parse) to understand IPC impact.
   - Decompression (#4, #14): measure on Phases 2, 5, 6 (aggregate/few-column).
   - Memory/alignment (#5, #6, #10, #15): measure on all phases; may have latency benefits not
     visible in throughput.

2. **Incremental validation:**
   - Land #1 (null-bitset clear) and #2 (width-aware overflow) first; they're self-contained and
     low-risk.
   - For #4 (wrap-around inflate), benchmark wrapped vs. non-wrapped scenarios to confirm the
     memcpy is actually a bottleneck.
   - #7 (trivial invariant documentation) costs nothing and hardens the design; do it early.

3. **Synergies with prior recommendations:**
   - If #1 (decompression overlap, prior review) lands, inflate moves off the trivial downcall,
     making the bounds check in #7 safer.
   - If #2 (columnar output) lands, the per-row parse cost becomes less relevant and micro-opts
     like #1, #3, #9 become lower-ROI on full-schema (re-profile before investing).

4. **Avoid premature optimization:**
   - Suggestions #12 (char_search unroll) and #11 (CountCol trim) are micro-opts; land them only
     if profiling confirms they matter.

---

## Summary

This review complements the prior comprehensive analysis by focusing on incremental native-layer
refinements, memory-layout micro-optimizations, and correctness/robustness improvements. The
highest-ROI items (#1 null-bitset clear, #2 width-aware overflow check, #3 trim+null fusion)
are medium-effort/med-high-impact micro-opts that can coexist with the prior review's structural
recommendations (#1–#3 decompression/columnar/splittable). Measurement and careful validation
are critical; the native parse path is already highly tuned, so gains are in the 5–15% range per
item rather than the 30–50% structural wins.
