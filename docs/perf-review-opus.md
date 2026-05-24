# Fixate — Performance Review (Opus)

> Independent, net-new optimization review. This is one of three parallel reviews;
> it deliberately takes a different angle from `docs/perf-optimization-suggestions.md`
> (the earlier review) and from the "already implemented" list. Where this document
> touches a theme the earlier review raised (columnar, splittability, decompression
> overlap), it is only to add a *concrete, different* mechanism — those broad ideas are
> assumed already on the roadmap and are not re-argued here.
>
> Angle of this review: **micro-architecture of the parse hot loop** (branch prediction,
> dispatch, memory-level parallelism), the **FFI/return-path chatter** between Scala and
> native that the earlier review under-weighted, and **build-time codegen of zlib-ng**.
> Findings are tied to the established profile: full-schema = PARSE-bound
> (`parse_field_flat` ~19%, `parse_normal_record` ~14%, `parse_decimal_fast` ~8%);
> aggregate/few-column = DECOMPRESSION-bound (inflate ~34%); ~48% of full-scan wall time
> is the JVM/Spark/UnsafeRow/Panama layer.

---

## Executive summary

The earlier review correctly identifies the two structural levers (overlap inflate with
parse; go columnar) and a list of native micro-opts. This review goes a level deeper on
the *shape of the inner loop* and the *return path*, which together account for the bulk
of the parse-bound (~33% combined `parse_field_flat`+`parse_normal_record`) and JVM-layer
(~48%) costs that are not yet attacked at the instruction level.

Three observations drive the top picks:

1. **The per-field `#partial switch inst.type_code` in `parse_field_flat` is a
   data-dependent indirect branch executed once per field per row** (140 × millions). The
   type pattern is *identical for every row* (it is fixed by the schema), so the branch is
   theoretically 100% predictable — but the way it is written (one giant switch re-entered
   per field, interleaved with `eng.config.*` loads and the null/trim preamble) defeats
   that. Restructuring into **per-type specialized passes** turns it into straight-line,
   branch-free-per-element code with predictable loops.

2. **The Scala `next()` path does two off-heap `MemorySegment.get` calls per row**
   (`rowPtrsSegment`, `rowSizesSegment`) plus a `pointTo` and bookkeeping — i.e. the ~48%
   JVM layer is paying per-row Panama scope/bounds machinery even though the data is
   already batched. A **single bulk copy of the ptr/size arrays into JVM `long[]`/`int[]`
   per batch** removes that per-row Panama crossing without the full columnar rewrite.

3. **zlib-ng is the ~34% decompression floor, and the build does not tune its codegen.**
   The Makefile builds zlib-ng with stock `Release` flags (no native arch march, and the
   gzip path pays a per-stream CRC32 over the *decompressed* output). On a benchmark box
   pinned to one micro-arch this is free throughput left on the table.

### Top 3 by ROI

1. **Per-type specialized parse passes (group the flat schedule by `type_code`)** —
   attacks the parse-bound ~33% directly, S–M effort, low risk, and it is the enabling
   refactor for SIMD/columnar later. (Suggestion 1.)
2. **Bulk-read the batch ptr/size arrays into JVM primitive arrays once per batch** —
   cheap (S), low-risk dent in the ~48% JVM layer that does not require the columnar
   rewrite and ships immediately. (Suggestion 4.)
3. **Tune the zlib-ng build (native arch codegen) and use raw-inflate window bits when the
   format is known** — directly lowers the ~34% decompression floor for the agg/few-column
   workloads, S effort. (Suggestion 7.)

---

## Suggestions (highest ROI first)

### 1. Per-type specialized parse passes (group the flat schedule by `type_code`)

- **Layer:** native parse
- **What:** Today `parse_normal_fields` loops `top_level_count` times and, for each field,
  calls `parse_field_flat`, which re-enters a 9-arm `#partial switch inst.type_code`
  (`writer/field_parsers_flat.odin:267`). The type of each column is fixed at schedule-build
  time, so this switch resolves to the same arm for the same column on every row, yet it is
  re-evaluated per field per row and is interleaved with the null/trim preamble and
  `eng.config.*` loads, so the compiler cannot hoist or specialize it.
  Restructure `build_parse_schedule` to additionally emit **type-bucketed instruction
  runs** (e.g. contiguous sub-slices, or parallel arrays, of "all Int fields", "all String
  fields", "all Decimal fields", …). Then `parse_normal_fields` runs one tight loop per
  type that calls a monomorphic, inlined parser (`parse_int_run`, `parse_string_run`, …)
  with no per-element type branch. Within each typed run the body is straight-line:
  slice → trim → null-check → typed-write, all known-shape.
- **Why:** `parse_field_flat` is ~19% and `parse_normal_record` ~14%. The per-field
  indirect/switch dispatch and the loop body's branch density are the dominant micro-cost
  on a parse-bound workload. Monomorphic typed loops (a) eliminate the per-element switch,
  (b) shrink the loop body so the front-end issues it from the µop cache, (c) keep
  `eng.config` flags hot in registers across a whole run, and (d) are the natural unit for
  later SIMD (parse N fixed-width ints at once) and for columnar output (one run = one
  output column vector). It also reorders memory access into per-type streaming, improving
  prefetcher behavior.
- **Expected impact:** **H** on full-schema (Phase 1) and numeric/string-pruned scans;
  **M** on SUM aggregate (the same bucketing helps `agg_update_record`). Low on
  COUNT(*)/decompression-bound-only phases.
- **Effort:** **M** — schedule builder change plus splitting `parse_field_flat`'s switch
  arms into standalone run-parsers; struct/array fields stay on the existing recursive path
  (they are rare and order-sensitive, so keep them as a fallback "mixed" bucket that
  preserves field order).
- **Risk:** **Low–Med** — output field *order* in the UnsafeRow is by `dst_field` index, not
  by iteration order, so processing fields out of source order is safe (writes target
  `dst_field` slots directly). The one correctness watch-item is preserving the
  corrupt/header/trailer special-index skip semantics; gate buckets to exclude those
  indices (the `has_special` hoist already proves these are rare).

---

### 2. Software-prefetch the next record (and next field window) in the wide-row loop

- **Layer:** native parse / memory
- **What:** In fixed-width mode the consumer walks `local_buf` sequentially: each record is
  `record_length` bytes and `parse_normal_fields` touches 140 disjoint field windows within
  it. Add a software prefetch of the *next* record's first cache line at the top of
  `parse_next_record_fixed` (`prefetch_read_data` on
  `local_buf[local_read_offset + record_length]`), and optionally prefetch the destination
  `batch_row_buffer` slot for the row after the current one. Odin exposes
  `intrinsics.prefetch_read_data` / `prefetch_write_data`.
- **Why:** The parse loop is latency-sensitive: it is a chain of dependent loads
  (slice → trim scan → parse) with little per-field compute to hide memory latency. Records
  are large enough (140 cols) that the hardware prefetcher is effective *within* a record
  but the boundary between records, and the write into a fresh `batch_row_buffer` region,
  are cold. A one-record-ahead prefetch overlaps the next record's fetch with the current
  record's compute. This is complementary to suggestion 1 (typed runs make access strides
  regular, which makes prefetch distance easy to tune).
- **Expected impact:** **M** on full-schema and wide column-pruned scans (memory-latency
  bound portions); **Low** on agg (decompression-bound) and on tiny records.
- **Effort:** **S** — a couple of intrinsic calls with a tuned look-ahead distance.
- **Risk:** **Low** — prefetch is a hint; worst case is neutral. Must bounds-guard the
  prefetch address against `local_write_offset` so it never faults past the buffer (prefetch
  of an unmapped address is still safe on x86 but keep it in-bounds for portability).

---

### 3. Replace the `local_buf` head-compaction memcpy with a wrap-around ring read

- **Layer:** memory / native parse
- **What:** `io_thread_ensure_buffer_space` (`parser/io_thread.odin:150`) moves the
  unconsumed tail of `local_buf` back to offset 0 with `mem.copy` every time it needs more
  decompression headroom (`read_offset^ > 0`). On fixed-width streams with a 1 MB
  `local_buf` this compaction recurs continuously and copies up to ~`record_length` bytes
  each refill — pure memory-bandwidth overhead on the same core that is decompressing and
  parsing. Make `local_buf` a true ring (decompress can already be split across the wrap, as
  the RB1 wrap handling demonstrates), or — simpler — only compact when the free tail is
  smaller than one decompression chunk *and* the head waste exceeds a threshold (amortize
  the copy instead of doing it every refill).
- **Why:** On agg/few-column workloads (decompression-bound) every byte of memcpy bandwidth
  competes with inflate on the same core; on full-schema it competes with the parse loads.
  This is a different copy from the RB1 wrap-around copy the earlier review flagged (item 6b);
  it is the *decompressed-side* staging copy and recurs far more often.
- **Expected impact:** **M** on agg/few-column (bandwidth), **Low–M** on full-schema.
- **Effort:** **M** — ring semantics for the consumer slicing in `parse_next_record_*`
  (a record may wrap), or **S** if implemented as amortized/threshold compaction.
- **Risk:** **Med** for the full ring (record-straddles-wrap handling in both fixed and
  delimited modes); **Low** for the amortized-compaction variant.

---

### 4. Bulk-read the batch ptr/size arrays into JVM primitive arrays per batch

- **Layer:** FFI boundary / Spark integration
- **What:** `FixatePartitionReader.next()` (`:346`) does, per row:
  `rowPtrsSegment.get(JAVA_LONG, batchIdx*8)` and `rowSizesSegment.get(JAVA_INT, batchIdx*4)`.
  Each `MemorySegment.get` carries Panama scope/liveness and bounds checks that the JIT does
  not always fully elide. Since `fixate_next_rows` already returns the whole batch, copy both
  off-heap arrays into reused on-heap `long[] rowAddrs` / `int[] rowSizes` *once per batch*
  (`MemorySegment.copy` into `MemorySegment.ofArray(...)`), then index the plain Java arrays
  in the per-row hot path. Plain array loads are JIT-friendly (no scope check, hoistable
  bounds).
- **Why:** ~48% of full-schema wall time is the JVM/Panama/row-materialization layer, and a
  large share of that is the per-row crossing. This is the *cheap* down-payment on that 48%
  that does not require the full `ColumnarBatch` rewrite (the earlier review's item 2). It
  ships in isolation, keeps the battle-tested UnsafeRow path, and stacks with columnar later.
- **Expected impact:** **M** on full-schema and any high-row-count scan (Phases 1/2);
  negligible on aggregate (one row/partition).
- **Effort:** **S** — two reused arrays + one `MemorySegment.copy` per batch; `batchSize`
  bounds the copy length.
- **Risk:** **Low** — pure read-side; arrays are reused (no per-batch allocation).

---

### 5. Fold the null-bit clear into the value write (drop the read-modify-write per field)

- **Layer:** native parse / memory
- **What:** This sharpens the earlier review's item 13 with a concrete, lower-risk variant.
  Every typed writer (`row_writer_write_int/long/double/...` in `writer/unsafe_row.odin`)
  calls `row_writer_clear_null` first — a load/AND/store of the bitset word — even though
  `row_writer_init` already `mem.zero`d the whole bitset for this row. For the
  overwhelmingly-common non-null field the clear is a redundant RMW on a shared cache line
  that also creates a false write-dependency between adjacent fields in the same 64-field
  word. **Drop `row_writer_clear_null` from the typed writers entirely** and rely on the
  init-zero; only `row_writer_write_null` ever *sets* a bit. Because a field is written by
  exactly one path per row (null OR value, never both), the invariant holds without the
  clear. (The earlier review proposed the same direction but flagged stale-bit risk for
  re-used sub-region writers; this version additionally specifies the guard: nested
  struct/array writers each call `row_writer_init` on their own sub-buffer, which already
  zeros their bitset, so the invariant is preserved per sub-row.)
- **Why:** Across 140 fields × millions of rows the redundant bitset RMW is a measurable
  slice of `parse_field_flat`, and removing it also removes a write-after-write hazard that
  serializes consecutive same-word field writes — improving ILP in the inner loop.
- **Expected impact:** **M** on full-schema (wide, mostly-non-null rows); **Low** on
  null-heavy data.
- **Effort:** **S** — delete the clear calls; audit that every writer's bitset region is
  init-zeroed exactly once.
- **Risk:** **Med** — a missed init-zero leaves a stale null bit; cover with the existing
  re-used-buffer unit tests before shipping.

---

### 6. Eliminate the redundant whitespace scans: one trim that also decides null

- **Layer:** native parse
- **What:** For each non-struct field `parse_field_flat` calls `trim_space_bytes` (two scans
  — leading and trailing) and then `is_field_null` (a length check plus optional `mem.compare`
  against the null guard), and then the numeric parsers tolerate/skip whitespace again
  internally (`parse_long_fast` skips a sign; `parse_decimal_generic` calls
  `decimal_skip_whitespace` and re-scans trailing whitespace at `decimal_parser.odin:192`).
  That is the field bytes scanned 2–3 times. Fold it: have `trim_space_bytes` return the
  trimmed slice *and* an `is_empty` flag in one pass; feed the already-trimmed slice to
  numeric parsers that then need *no* internal whitespace handling (the trailing-whitespace
  re-scan loop in `parse_decimal_generic` becomes dead and can be removed for the
  pre-trimmed call site). "All-whitespace ⇒ null" falls out of the same single pass.
- **Why:** Trim is invoked once per field per row across 140 columns; the decimal path in
  particular pays a redundant trailing-whitespace scan on top of the explicit trim. On a
  parse-bound workload these scans are a direct, removable fraction of the ~19% +8%
  (`parse_field_flat` + `parse_decimal_fast`).
- **Expected impact:** **M** on full-schema and decimal/numeric-heavy scans; **Low–M** on
  Phase 6 SUM.
- **Effort:** **S–M** — change `trim_space_bytes` signature (or add a sibling) and drop the
  now-redundant internal whitespace handling in the numeric fast paths *for the pre-trimmed
  call sites only* (keep the tolerant version for any caller that passes raw bytes, e.g.
  filters).
- **Risk:** **Low–Med** — must preserve exact null/blank-as-null/`null_guard` semantics and
  the per-column null-sentinel `mem.compare`.

---

### 7. Tune the zlib-ng build codegen and use raw-inflate window bits when possible

- **Layer:** decompression / build
- **What:** Two concrete build/decode changes against the ~34% inflate floor.
  (a) **Build codegen:** the Makefile builds zlib-ng with `-DZLIB_COMPAT=ON
  -DCMAKE_BUILD_TYPE=Release` only (`fixate-core/Makefile:25`). For a benchmark/cluster
  pinned to a known micro-arch, build with native instruction selection
  (`-DWITH_NATIVE_INSTRUCTIONS=ON`, or pass `-DCMAKE_C_FLAGS="-march=native -O3"`), and
  confirm the optimized dispatch (`-DWITH_OPTIM=ON`, default) and the SIMD CRC/inflate
  chunk paths are actually compiled in for x86-64. zlib-ng auto-dispatches at runtime, but
  the *compiled-in* highest tier is bounded by the build flags.
  (b) **Window bits:** `decompressor_init` is called with `47` (gzip/zlib auto-detect +
  CRC/Adler verification). gzip forces a CRC32 over the full *decompressed* stream on every
  member. If the input format is known (the data source controls it), expose a config to use
  raw inflate (`windowBits = -15`) for headerless/raw-deflate inputs, skipping the per-stream
  trailer/checksum verification. For genuine gzip this is not safe to skip, but raw-deflate
  shedding the checksum is a real win for a trusted pipeline.
- **Why:** Inflate is the hard floor for agg/few-column. (a) raises the inflate kernel
  throughput by a constant factor for free on a fixed target; (b) removes the CRC32 pass over
  the decompressed bytes, which on highly-compressible fixed-width data is a non-trivial slice
  of inflate time because the decompressed volume is large relative to compute.
- **Expected impact:** **M** on agg/few-column (directly on the ~34% floor); **Low** on
  full-schema (inflate ~0.6% there).
- **Effort:** **S** for (a) (build flags); **M** for (b) (a config flag + format contract,
  and it only applies to non-gzip inputs).
- **Risk:** **Low** for (a) (verify the binary still runs on the deployment target — native
  arch reduces portability, so gate behind a build profile). **Med** for (b) — skipping CRC
  on actual gzip would silently mask corruption; restrict strictly to raw-deflate inputs.

---

### 8. Hoist `eng.config` flags into a packed per-engine "hot flags" word

- **Layer:** native parse
- **What:** Inside the per-field loop the code dereferences `eng.config.zero_numerics_as_null`,
  `eng.config.encoding`, and (via `is_field_null`) `eng.config.blank_as_null` /
  `null_guard_len` — all loop-invariant for the whole scan but reached through the `eng`
  pointer each field. Cache them in a small struct of plain locals at the top of
  `parse_normal_fields` (or bake into the typed-run parsers from suggestion 1) so the inner
  body branches on registers, not on dependent loads through `eng.config`. The `has_special`
  hoist in `parse_normal_fields` already demonstrates the pattern; extend it to the
  encoding/zero-null/null-guard decisions.
- **Why:** Dependent loads through `eng.config` per field add latency on the hottest loop and
  can spill the loop body off the register file. Pre-hoisted flags improve ILP and branch
  predictability in the ~19% `parse_field_flat`.
- **Expected impact:** **Low–M** on full-schema; **Low** elsewhere.
- **Effort:** **S** — local caching; pairs naturally with suggestion 1.
- **Risk:** **Low** — data-layout refactor, semantics unchanged.

---

### 9. Branchless fixed-width integer parse for known-width numeric columns

- **Layer:** native parse
- **What:** `parse_long_fast` (`writer/integer_parser.odin`) accumulates one digit at a time
  with a per-digit overflow guard `accum > (limit - digit) / 10` — a hardware *divide* in the
  innermost loop. For a fixed-width column the width is a compile-time-per-column constant
  (`inst.src_length`): any field of width ≤ 18 *cannot* overflow i64, so the per-digit divide
  is statically unnecessary. Add a width-specialized fast lane that (a) drops the overflow
  guard entirely for width ≤ 18, and (b) uses the SWAR "parse 8 digits in parallel" trick for
  the common all-digit case, falling back to `parse_long_fast` on any non-digit. Plumb the
  width into the typed-run parser from suggestion 1.
- **Why:** Integer fields are common in fixed-width data; the per-digit divide is the hottest
  micro-op in the numeric path and is provably removable when width ≤ 18. This is a
  different, more surgical statement than the earlier review's broad item 4: the *divide
  elimination via static width* is the high-confidence, low-risk half and can ship without
  the riskier SWAR lane.
- **Expected impact:** **M–H** on numeric-heavy full-schema and numeric-pruned scans;
  **M** on Phase 6 SUM.
- **Effort:** **M** (S if only the divide-elimination half ships).
- **Risk:** **Med** — sign/padding/malformed handling; keep `parse_long_fast` as the fallback
  whenever the field is not the clean fixed-width all-digit shape.

---

### 10. Decouple inflate batch size from `local_buf` to cut per-call semaphore traffic

- **Layer:** decompression / threading
- **What:** `io_thread_inflate_and_post_progress` does, after *every* `inflate` call, an
  atomic `read_ptr` store and a `sema_post(&rb1_space_sem)` (`parser/io_thread.odin:88-91`).
  With a 1 MB `local_buf` and frequent compaction (suggestion 3), inflate is called in
  smallish chunks, so the producer is woken often and the atomics churn. Two levers:
  (a) batch the space-sem posts (post once per N inflate calls or once the freed space
  crosses a threshold), and (b) make the `local_buf` and the inflate output chunk larger
  (the earlier review's item 12 raises buffer sizes; the *new* point here is amortizing the
  cross-thread signaling, not just the buffer size). The producer's `parkNanos(100µs)` busy-
  wait in `handleRb1Full` means an over-eager post does not even help latency — fewer, larger
  posts reduce wakeups and atomic contention on the shared RB1 header line.
- **Why:** On decompression-bound workloads the inflate thread and the producer share the
  RB1 header cache line; every `read_ptr` store + sem post is a coherence event. Amortizing
  them reduces cross-core traffic that steals cycles from inflate.
- **Expected impact:** **Low–M** on agg/few-column; **Low** on full-schema.
- **Effort:** **S–M** — threshold logic around the post; pairs with suggestion 3.
- **Risk:** **Med** — must not under-post and stall the producer indefinitely; keep a "post
  on EOF / on full-buffer" backstop.

---

### 11. Specialize `agg_update_record` dispatch out of the per-record loop

- **Layer:** native parse / aggregate
- **What:** `agg_update_record` (`aggregate/aggregate.odin:36`) loops over `agg_count` and,
  per record per agg, re-derives `AggOp(def.op)`, `bp.FieldType(def.type_code)`,
  `agg_is_integral`/`agg_is_float`, then branches into the op switch. For a SUM over 7 numeric
  columns (Phase 6) that is 7 × (two enum casts + two predicate calls + a switch) per record.
  Precompute, once in `fixate_set_aggregates`, a resolved per-agg descriptor: a function
  pointer (or a small tag) selecting `{integral-sum, float-sum, decimal-sum, count, …}` and a
  precomputed "null machinery can fire?" flag (`null_guard_len == 0 && !blank_as_null` ⇒ skip
  `is_field_null` entirely). The per-record loop then dispatches once on the resolved tag with
  no re-derivation.
- **Why:** Phase 6 is decompression-bound, but the agg parse still runs on the same core and
  competes with inflate; tightening it lets more of the core go to inflate (and, if inflate is
  ever moved off-thread, this becomes the new floor). Also folds in the earlier review's item
  9 (skip null machinery when the guard can't fire) with a concrete precompute site.
- **Expected impact:** **M** on Phase 6 SUM; **Low** on COUNT(*) (already short-circuited).
- **Effort:** **S** — localized to `aggregate.odin` + `fixate_set_aggregates`.
- **Risk:** **Low** — preserve null semantics where the guard is active.

---

### 12. Latin-1 → UTF-8: fuse size+copy and ASCII-block fast path

- **Layer:** native parse / memory
- **What:** For `encoding == Latin1`, `row_writer_write_string` calls `latin1_to_utf8_size`
  (full scan) then `latin1_to_utf8_copy` (full scan again), both scalar per-byte
  (`writer/unsafe_row.odin:209,225`). Fuse into a single pass that writes into a
  worst-case-sized region (`2*len`, which the 8-byte var-section padding already tolerates)
  and records the actual length, and add a SIMD ASCII-block test (movemask of high bits over
  16/32 bytes): if a block is pure ASCII, `mem.copy` it 1:1 and skip the per-byte expansion;
  only fall to the 2-byte path for blocks containing high bytes. Most real Latin-1 text is
  predominantly ASCII, so the fast lane dominates.
- **Why:** Two full scans per Latin-1 string field is pure overhead on string-heavy schemas;
  UTF-8/ASCII already takes the single-`mem.copy` path so this is purely additive for the
  Latin-1 case. (Same theme as the earlier review's item 8; included for completeness with the
  fuse-the-size-pass emphasis.)
- **Expected impact:** **M** on Latin-1 string-heavy full-schema scans; **zero** for
  UTF-8/ASCII.
- **Effort:** **M.**
- **Risk:** **Low–Med** — block boundary straddling ASCII/high-byte; keep scalar tail.

---

## Cross-cutting notes

- **Suggestion 1 is the keystone.** Per-type runs are the refactor that makes suggestions
  2 (prefetch stride), 9 (width-specialized int parse), and the earlier review's columnar
  output and SIMD parsers natural rather than bolted-on. Land it first, then re-profile.
- **The cheap JVM-layer win (suggestion 4) is independent of columnar.** It can ship today
  and stacks with the eventual `ColumnarBatch` path; do not block it on that larger effort.
- **Measure per workload class.** Parse-bound wins (1, 2, 5, 6, 8, 9) are largely invisible
  on agg/few-column (decompression-bound), and decompression wins (3, 7, 10, 11) are
  invisible on full-schema. The benchmark phase map: Phase 1 = parse-bound; Phases 2/5/6 =
  decompression-bound.
- **A note on the build:** `fixate-core/src/zlib/zlib_decompress.odin` declares
  `foreign import zlib "system:z"` while the Makefile links the static
  `zlib-ng/build/libz.a`. The explicit static lib on the link line wins, so symbols resolve
  to zlib-ng — but this coupling is fragile (a future link-order change could silently pick
  up the system zlib and lose the zlib-ng throughput). Worth a build-time assertion or a
  comment pinning the intent; relevant to suggestion 7.
- **Keep the row/UnsafeRow path as the correctness reference** for the typed-run and
  branchless-parse changes; gate them behind the existing test suite with the current path
  as fallback for nested/array schemas and malformed inputs.
