# Fixate — Consolidated Performance Roadmap

> Single ranked backlog synthesized from four independent reviews:
> `perf-optimization-suggestions.md` (macro/structural), `perf-review-opus.md`
> (hot-loop micro-architecture + FFI return path), `perf-review-sonnet.md`
> (threading + parse micro-opts), and `perf-review-haiku.md` (incremental
> native + correctness refinements). Where multiple reviewers independently
> reached the same finding it is called out as **consensus** — those are the
> highest-confidence wins.
>
> **Established profile (anchors every "impact" claim below):**
> - **Full-schema scan (Phase 1) is PARSE-bound** — `parse_field_flat` ~19%,
>   `parse_normal_record` ~14%, `parse_decimal_fast` ~8%; inflate ~0.6%.
> - **Aggregate / few-column scans (Phases 2/5/6) are DECOMPRESSION-bound** —
>   inflate ~34%.
> - **~48% of full-scan wall time is the JVM / Spark / UnsafeRow / Panama layer.**
>
> A parse-bound win is invisible on agg workloads and vice-versa — always
> re-profile against the right phase after landing an item.

---

## How to read the ranking

ROI = expected impact ÷ effort, adjusted up for **consensus** (multiple
reviewers) and down for **risk**. Effort: **S** ≈ hours, **M** ≈ a day or two,
**L** ≈ multi-day structural. Tiers below are ordered; within a tier, do the
lower-risk item first.

---

## Tier 0 — Do now (high ROI, low risk, S effort)

### 1. Drop per-field `row_writer_clear_null` — rely on init-zero ★ consensus (4/4)
- **Layer:** native parse / memory · **Impact:** M–H on full-schema · **Effort:** S · **Risk:** Med
- `row_writer_init` already `mem.zero`s the null bitset once per row, yet all 10
  typed `row_writer_write_*` procs (+ array/nested struct writers) then issue a
  load/AND/store to re-clear an already-zero bit. At 110 cols × millions of rows
  this is a per-field RMW on a hot cache line that also serializes adjacent
  same-word writes. Remove the clear everywhere; only `row_writer_write_null`
  sets bits. **Invariant:** every writer (top-level, nested struct, array) must
  init-zero its bitset exactly once — guard with an `#assert`/comment and the
  existing reused-buffer unit tests. Flagged by macro #13, opus #5, sonnet #2,
  haiku #1.

### 2. Replace JVM producer busy-spin with the existing space semaphore ★ (sonnet #1)
- **Layer:** threading / FFI · **Impact:** H on RB1-full workloads · **Effort:** S · **Risk:** Low
- `FixateBackgroundReader.handleRb1Full` spin-polls with
  `LockSupport.parkNanos(100_000)` while the ring is full, burning a core and
  adding a 100 µs latency floor. The native `fixate_wait_for_space` (blocks on
  `rb1_space_sem`, already posted by the consumer after every inflate chunk) is
  bound in `NativeLibLoader` but unused. Swap the spin loop for a single
  `fixate_wait_for_space.invoke(...)`, wrapping it in `nanoTime()` to keep the
  stall metric. It is a blocking non-trivial downcall (safepoint-friendly);
  re-check `destroyRequested` after wake. Also a prerequisite for the
  decompression-overlap structural item (#15).

### 3. Tune the zlib-ng build codegen ★ consensus (3/4)
- **Layer:** decompression / build · **Impact:** M on agg/few-column · **Effort:** S · **Risk:** Low
- The Makefile builds zlib-ng with stock `-DZLIB_COMPAT=ON
  -DCMAKE_BUILD_TYPE=Release` only. The compiled-in top SIMD tier (AVX2 /
  VPCLMULQDQ inflate + CRC) is bounded by build flags even though zlib-ng
  auto-dispatches at runtime. Add `-DWITH_OPTIM=ON` (confirm default) and a
  build-profile-gated `-DCMAKE_C_FLAGS="-march=native -O3"` for the benchmark/
  cluster target. Directly lowers the ~34% inflate floor for free on a fixed
  micro-arch. Flagged by macro #12, opus #7a, sonnet note, haiku #14.
  **Also fix the link fragility** (opus cross-cutting): `zlib_decompress.odin`
  declares `foreign import zlib "system:z"` while the Makefile links the static
  zlib-ng `libz.a` — pin the intent with a comment/assertion so a future
  link-order change can't silently fall back to system zlib.

### 4. Pre-resolve config booleans into the parse instruction / engine ★ consensus (4/4)
- **Layer:** native parse · **Impact:** Low–M on full-schema · **Effort:** S–M · **Risk:** Low
- The inner loop dereferences `eng.config.{encoding, zero_numerics_as_null,
  blank_as_null, null_guard_len}` per field — all loop-invariant for the whole
  scan. Bake them into a per-engine "hot flags" word and/or a per-field `flags:
  u8` on `ParseInstruction` at `build_parse_schedule` time (extend the existing
  `has_special` hoist). Removes dependent pointer-chain loads, improving ILP in
  the ~19% `parse_field_flat`. Pure data-layout refactor, semantics unchanged.
  Flagged by macro #14, opus #8, sonnet #4, haiku #8.

### 5. Bulk-read batch ptr/size arrays into JVM primitive arrays per batch (opus #4)
- **Layer:** FFI boundary / Spark · **Impact:** M on full-schema / high-row-count · **Effort:** S · **Risk:** Low
- `FixatePartitionReader.next()` does two off-heap `MemorySegment.get` per row
  (`rowPtrsSegment`, `rowSizesSegment`) carrying Panama scope/bounds machinery.
  Since `fixate_next_rows` already returns the whole batch, `MemorySegment.copy`
  both arrays into reused on-heap `long[]`/`int[]` once per batch and index the
  plain arrays in the per-row path. The cheap, ship-now down-payment on the ~48%
  JVM layer that does **not** require the full columnar rewrite and stacks with
  it later.

---

## Tier 1 — High value, modest effort (M)

### 6. Width-aware integer overflow hoist (kill the per-digit divide) ★ consensus (3/4)
- **Layer:** native parse · **Impact:** M–H on numeric-heavy full-schema · **Effort:** M (S for divide-only) · **Risk:** Low–Med
- `parse_long_fast` guards every digit with `accum > (limit - digit) / 10` — a
  hardware divide in the innermost loop. For a fixed-width column of width ≤ 18
  i64 overflow is impossible, so the guard is statically removable. Precompute a
  `no_overflow`/width flag on `ParseInstruction` at schedule-build time and use a
  `parse_long_fast_unchecked` lane; keep the checked version as fallback for
  malformed/wide fields. (sonnet #9 generalizes this to skipping
  `check_numeric_bounds` for provably-in-range Int/Date width ≤ 9, and
  Long/Timestamp which return true unconditionally — fold that in.) Optional
  SWAR "8 digits at once" is the riskier upper half; ship the divide-elimination
  first. Flagged by macro #4, opus #9, sonnet #9, haiku #2.

### 7. Fuse trim + null-check; skip redundant numeric whitespace scans ★ consensus (3/4)
- **Layer:** native parse · **Impact:** M on full-schema · **Effort:** S–M · **Risk:** Low–Med
- Each field is scanned 2–3×: `trim_space_bytes` (leading+trailing), then
  `is_field_null` (length + optional guard `mem.compare`), then numeric parsers
  re-skip whitespace internally (`parse_decimal_generic` re-scans trailing ws at
  `decimal_parser.odin:192`). Fold into one pass: `trim_and_check_null` returns
  the trimmed slice + `is_empty`, feed pre-trimmed slices to numeric parsers and
  delete their internal whitespace handling for those call sites (keep the
  tolerant version for filter call sites that pass raw bytes). Must preserve
  exact blank-as-null / `null_guard` / `zero_numerics_as_null` semantics. Flagged
  by macro #5, opus #6, haiku #3.

### 8. Eliminate `local_buf` head-compaction memcpy (logical ring) ★ consensus (2/4)
- **Layer:** memory / native parse · **Impact:** M on all (esp. agg/bandwidth) · **Effort:** M (S for amortized variant) · **Risk:** Med
- `io_thread_ensure_buffer_space` `mem.copy`s the unconsumed decompressed tail
  back to offset 0 on essentially every refill — copying up to ~`local_buf`
  worth of bytes repeatedly, competing with inflate for memory bandwidth on the
  same core. Either make `local_buf` a true wrap-aware ring (fixed-width records
  stage into a small `max_record_length` buffer on wrap; delimited needs the
  SIMD scan to handle a wrapped delimiter), **or** the low-risk amortized variant
  first: only compact when free tail < one decomp chunk *and* head waste exceeds
  a threshold. Grows in importance as `local_buf` is tuned up. opus #3, sonnet #3.

### 9. Per-type specialized parse passes (group flat schedule by `type_code`) — KEYSTONE (opus #1)
- **Layer:** native parse · **Impact:** H on full-schema · **Effort:** M · **Risk:** Low–Med
- `parse_field_flat` re-enters a 9-arm `#partial switch inst.type_code` per field
  per row even though each column's type is schedule-fixed. Emit type-bucketed
  instruction runs from `build_parse_schedule` and run one monomorphic, inlined
  loop per type (`parse_int_run`, `parse_string_run`, …) — branch-free per
  element, `eng.config` flags hot in registers, regular strides for the
  prefetcher. Output order is by `dst_field` so out-of-source-order processing is
  safe; keep struct/array/special-index fields in a "mixed" fallback bucket.
  **This is the enabling refactor** for items 6, 10, the SWAR int lane, SIMD
  parsers, and columnar output — land it, then re-profile before investing
  further down-list.

### 10. Software-prefetch the next record in the wide-row loop (opus #2)
- **Layer:** native parse / memory · **Impact:** M on full-schema / wide pruned · **Effort:** S · **Risk:** Low
- The parse loop is a dependent-load chain (slice → trim → parse) with little
  compute to hide latency; record boundaries and fresh `batch_row_buffer` slots
  are cold. Add `intrinsics.prefetch_read_data` on
  `local_buf[local_read_offset + record_length]` (and optionally the next output
  slot), bounds-guarded against `local_write_offset`. Pairs naturally with #9
  (regular strides make the look-ahead distance easy to tune). Hint-only: worst
  case neutral.

### 11. Precompute `agg_update_record` dispatch out of the per-record loop ★ consensus (2/4)
- **Layer:** native / aggregate · **Impact:** M on Phase 6 SUM · **Effort:** S · **Risk:** Low
- `agg_update_record` re-derives `AggOp`, `FieldType`, `agg_is_integral/float`
  and re-branches per agg per record. Resolve once in `fixate_set_aggregates`
  into a per-agg tag (`{integral-sum, float-sum, decimal-sum, count, …}`) plus a
  "null machinery can fire?" flag, and dispatch once on the tag. Also skip
  `trim_space_bytes` for `CountCol` (value never parsed) and keep `CountStar`'s
  existing short-circuit. opus #11, haiku #11 (+ macro #9).

---

## Tier 2 — Targeted / situational wins

### 12. Latin-1 → UTF-8: fuse size+copy and add an ASCII-block SIMD fast path ★ consensus (3/4)
- **Layer:** native parse / memory · **Impact:** M on Latin-1 string-heavy; **zero** on UTF-8/ASCII · **Effort:** M · **Risk:** Low–Med
- For `encoding == Latin1`, `row_writer_write_string` scans twice
  (`latin1_to_utf8_size` then `..._copy`). Fuse into one pass into a worst-case
  `2*len` region (the 8-byte var-section padding tolerates it), and add a movemask
  ASCII-block test: pure-ASCII blocks `mem.copy` 1:1, only high-byte blocks take
  the 2-byte path. macro #8, opus #12, haiku #15.

### 13. Wrap-around inflate: two `inflate` calls instead of a staging memcpy (haiku #4)
- **Layer:** decompression / memory · **Impact:** M on agg with wrapped RB1 fills · **Effort:** M · **Risk:** Med
- When unread compressed data wraps RB1, `io_thread_setup_stream_inputs` copies
  both halves into `rb1_temp_buf` before inflating. inflate is resumable across
  `avail_in` boundaries, so call it twice (pre-wrap, then post-wrap) and skip the
  copy — trading bandwidth for CPU on the decompression-bound path. Careful
  Z_BUF_ERROR / Z_STREAM_END handling across the two halves; test wrapped cases.

### 14. Parse-schedule reorder: fixed-width scalars first, variable-width last (sonnet #8)
- **Layer:** native parse · **Impact:** Low–M on string-heavy schemas · **Effort:** M · **Risk:** Med
- Alternating string (`current_var_offset` updates) and fixed-width writes create
  write-after-write hazards. A stable partition (scalars first, String/large
  Decimal last) widens the independent-write window for the OOO engine and matches
  UnsafeRow's null-bitset→fixed→variable layout. `dst_field` mapping is preserved;
  filters use `src_offset` so are unaffected. Largely subsumed by #9 if that lands.

### 15. Skip no-op inflate / reset work on single-member gzip EOF drain (sonnet #5)
- **Layer:** decompression · **Impact:** Low (accumulates over many files) · **Effort:** S · **Risk:** Low
- Short-circuit `io_thread_decompress_chunk` when `dec.stream_end` and no input
  remains, avoiding `avail_in=0` inflate calls and redundant `inflateReset` in the
  drain path. Matters at high file counts (24-file benchmark).

### 16. Cache-line-align the RB1 header (haiku #5)
- **Layer:** memory / threading · **Impact:** Low–M on concurrent workloads · **Effort:** S · **Risk:** Low
- `RingBuffer1Header` pads `write_ptr`/`read_ptr` but doesn't enforce 64-byte
  alignment of the struct itself, so stall counters can share `read_ptr`'s line.
  Add `@(align = 64)` / assert size % 64 == 0 to kill false sharing between the
  producer (writes `write_ptr`) and consumer (reads both).

### 17. JVM IO-loop cleanups: amortize `asSlice`, batch `fixate_notify_pushed` (sonnet #7, #11)
- **Layer:** FFI / JVM · **Impact:** Low–M on high-bandwidth pipelines · **Effort:** S · **Risk:** Low
- Hoist `rb1Addr.asSlice(...)` to a constructor `val` (recomputed per `read()`
  today), and move `fixate_notify_pushed` out of the partial-write `while` loop
  (one semaphore post per `read()` is sufficient). Removes per-IO-chunk object
  churn and redundant FFI round-trips.

### 18. Filter trivially-empty files in partition planning (sonnet #12)
- **Layer:** Spark · **Impact:** Low (Med in many-small-file dirs) · **Effort:** S · **Risk:** Low
- Skip creating a partition for ~empty inputs (`getLen < ~20` bytes) in
  `FixateBatch` to avoid full native init + thread spawn + teardown for zero rows.

### 19. Misc native micro-opts (land only if profiling confirms)
- Branchless Date/Timestamp i64 write (haiku #9, S); huge-page pre-touch stride
  (haiku #6, S); lazy trailer-pool allocation (haiku #10, S); SIMD delimiter
  small-case unroll (haiku #12, S); nested-struct bounds-check hoist (haiku #13,
  M/Med-risk); `is_field_null` no-guard variant via function pointer (sonnet #10,
  S–M); float/double fixed-width fast lane vs `strconv.parse_f64` (macro #11, M);
  VarHandle ordering on stall counters (sonnet #6 — telemetry correctness, not
  throughput).

---

## Tier 3 — Structural (L effort, biggest ceilings)

These are the hard-floor movers from the macro review; high impact but multi-day
and architecturally invasive. Sequence them after Tier 0/1 has cleaned up the
cheap wins and re-profiled.

### 20. Overlap decompression with parsing (inflate on the background thread) (macro #1)
- **Impact:** H on agg/few-column (attacks the ~34% floor) · **Effort:** L
- Move inflate off the consumer's trivial downcall onto the producer thread so
  decompression and parse run concurrently. **Depends on item 2** (the producer
  needs the space semaphore as its clean blocking mechanism when the decompressed
  output buffer is full).

### 21. Columnar / vectorized output (`ColumnarBatch`) (macro #2)
- **Impact:** H — attacks the ~48% JVM/UnsafeRow/Panama layer · **Effort:** L
- Dual output path: emit Spark `ColumnarBatch` columns instead of per-row
  UnsafeRow, eliminating per-row materialization overhead. Item 9 (type-bucketed
  runs) is the natural producer of column vectors; item 5 is the cheap interim
  step. Keep the UnsafeRow path as the correctness reference.

### 22. Make large inputs splittable (macro #3)
- **Impact:** H — recruits more cores against the inflate floor · **Effort:** L
- Per-split byte-range seeking in partition planning so a single large gzip can be
  processed by multiple tasks (subject to gzip's non-seekability — needs a
  block/index strategy or pre-split inputs).

---

## Rollout guidance

1. **Ship Tier 0 as one batch and re-benchmark** — items 1–5 are independent,
   low-risk, and collectively dent both the parse-bound (1, 4) and
   decompression-bound (3) and JVM (5) costs. Item 2 also unblocks #20.
2. **Land #9 (keystone) before the parse micro-opts that depend on it** (6, 10,
   SIMD). Re-profile after — it changes the shape of the hot loop.
3. **Validate each native change against `make test` AND `mvn test`** (every
   change ships with both-side unit tests), with special attention to the
   reused-buffer / nested-writer tests for item 1.
4. **Optimize in-bottleneck only:** parse items (1, 4, 6, 7, 9, 10, 14) prove out
   on Phase 1; decompression items (3, 8, 11, 13, 15, 20) on Phases 2/5/6. A win
   in the wrong phase will read as noise.
