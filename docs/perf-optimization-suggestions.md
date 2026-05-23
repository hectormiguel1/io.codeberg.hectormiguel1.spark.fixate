# Fixate — Performance Optimization Suggestions

> Net-new, prioritized suggestions across the native (Odin), FFI, memory, threading,
> and Spark-integration layers. Each item ties back to the established profiling findings.
> Suggestions already implemented this session (SIMD delimiter scan, flat parse schedule,
> decimal i64 fast-path, release `-no-bounds-check`, hoisted special-index/bounds checks,
> batched `isTrivial` FFI, native aggregate pushdown, lock-free FS-bytes counter) are
> treated as done and are **not** re-proposed here.

---

## Executive summary

Two workload classes dominate the benchmark and each has a different floor:

- **Full-schema parse (Phase 1, 140 cols)** — CPU-bound in the native parser
  (`parse_field_flat` ~19%, `parse_normal_record` ~14%, `parse_decimal_fast` ~8%),
  with ~48% of wall time in the JVM/Spark/UnsafeRow/Panama layer. zlib inflate is
  negligible (~0.6%) here. Wins come from (a) cutting per-field native work and
  (b) cutting the JVM row-materialization overhead via columnar/vectorized reads.

- **Aggregate / few-column (Phases 2, 5, 6)** — DECOMPRESSION-BOUND. zlib inflate
  is ~34% and is a hard floor because gzip is not splittable and the executor thread
  decompresses + parses serially while the background thread only does raw IO.
  The single biggest structural win is to **move decompression off the executor
  thread** (overlap inflate with parse) and/or **make input splittable** so multiple
  cores attack one logical file.

The highest-ROI items, in order, are therefore: (1) overlap decompression with
parsing on the otherwise-idle background thread; (2) emit Spark `ColumnarBatch`
output to collapse the ~48% row-at-a-time JVM overhead on full-schema scans;
(3) make large inputs splittable (block-gzip / concat-member aware, or bgzip)
to recruit more cores against the decompression floor.

The remaining items are incremental native-parse and memory-path refinements that
chip at the CPU-bound full-schema cost and reduce copies.

---

## Prioritized suggestions (highest ROI first)

### 1. Overlap decompression with parsing (move inflate to the background thread)

- **Layer:** threading / decompression
- **What:** Today the background thread (`FixateBackgroundReader.runReaderLoop`) only
  copies *compressed* bytes into RB1; the Spark task thread does inflate **and** parse
  serially inside `fixate_next_rows` → `io_thread_decompress_chunk` (`parser/io_thread.odin`).
  The decompressor is idle-attached to the consumer. Restructure into a two-stage
  pipeline: the background thread runs zlib-ng inflate and writes *decompressed* bytes
  into a ring buffer; the executor thread only parses + serializes UnsafeRows. This
  turns serial `inflate;parse` into overlapped `inflate || parse` across two cores.
  The README already recommends `spark.task.cpus = 2`, so the second core is available
  but currently underused (background thread is mostly blocked on IO).
- **Why:** For aggregate/few-column workloads inflate is ~34% and is the floor;
  parse is small. Overlapping them hides almost the entire parse cost behind inflate
  (or vice-versa), so wall time approaches `max(inflate, parse)` instead of their sum.
  For full-schema, parse dominates and inflate (~0.6%) hides for free.
- **Expected impact:** High on agg/few-column (Phases 2/5/6, potentially approaching
  the inflate floor); Med-Low on full-schema (parse still dominates).
- **Effort:** L — the inflate state (`engine.dec`, `local_buf`, `local_read/write_offset`)
  moves to the producer side; need a decompressed ring buffer and careful handoff of
  the `stream_end`/reset logic in `io_thread_inflate_and_post_progress`. Must preserve
  the existing back-pressure semaphores.
- **Risk:** Med — concurrency correctness around the new decompressed ring buffer and
  EOF/stall handling; the `-2` stall protocol in `fixate_next_rows` must be re-derived
  from the decompressed buffer's emptiness rather than RB1's.

---

### 2. Columnar / vectorized output (`ColumnarBatch`) to cut the ~48% JVM overhead

- **Layer:** Spark integration / FFI boundary
- **What:** `FixatePartitionReaderFactory` returns a row-oriented
  `PartitionReader[InternalRow]`; `FixatePartitionReader.next()`/`get()` hand Spark one
  `UnsafeRow` at a time via `reusableRow.pointTo`. Implement
  `PartitionReaderFactory.supportColumnarReads` + a `PartitionReader[ColumnarBatch]`
  that exposes the batch as column vectors. The native engine would write column-major
  buffers (one contiguous buffer per projected column) instead of UnsafeRow bytes, and
  the Scala side wraps each as an off-heap `ColumnVector` (Arrow/`OffHeapColumnVector`).
  Whole-stage codegen then consumes a `ColumnarBatch` per call instead of iterating rows.
- **Why:** ~48% of full-schema wall time is the JVM/Spark layer — per-row `foreach`
  iteration, `pointTo`, and UnsafeRow materialization. Columnar amortizes that across
  thousands of rows per batch and lets Catalyst run vectorized operators. This is the
  only lever that meaningfully attacks the 48% (the harness row-iteration itself is
  otherwise "largely fixed").
- **Expected impact:** High on full-schema (Phase 1) and on column-pruned scans
  (Phase 2) where many rows flow; Low on aggregate (one row/partition already).
- **Effort:** L — dual output path in the writer (`writer/unsafe_row.odin` row layout vs.
  a new column-major writer), new Scala columnar reader, and column-vector lifetime
  management against the Panama arena. Variable-width (String/Decimal>18/Struct/Array)
  columns need offset+data vectors.
- **Risk:** Med-High — UnsafeRow path is battle-tested; columnar adds a parallel
  serialization format and Spark column-vector null/variable-width semantics to match.
  Keep the row path as a fallback for nested/array-heavy schemas.

---

### 3. Make large inputs splittable to recruit more cores against the inflate floor

- **Layer:** threading / decompression / Spark integration
- **What:** `FixateBatch.planInputPartitions` maps exactly one `InputPartition` per file,
  so a single gzip file is decompressed+parsed by one core (gzip is not splittable).
  Add splittable-input support: (a) detect and split on concatenated gzip members
  (multi-member `.gz` are decodable independently — zlib-ng already resets per member
  in `io_thread_inflate_and_post_progress` via `stream_end`), and/or (b) support
  block-compressed formats (bgzip / `.bgz`, or raw uncompressed fixed-width) where byte
  ranges map to record boundaries. Plan one partition per block/member range.
- **Why:** Agg/few-column workloads are decompression-bound and the harness "caps
  parallelism at one partition per gzip file." More partitions = more cores inflating
  in parallel = the per-file decompression floor is divided across cores. This is the
  scale-out complement to suggestion #1's scale-up.
- **Expected impact:** High on agg/few-column at cluster scale (more usable cores);
  Med on full-schema (also parallelizes parse). Zero benefit for single small files.
- **Effort:** L — partition planning, per-split byte-range seeking in
  `FixateBackgroundReader` (`fs.open` + `seek`), and record-boundary alignment for the
  fixed-width case (trivial: `record_length` aligns ranges; delimited needs a
  scan-to-next-delimiter on split start).
- **Risk:** Med — correctness at split seams (a record straddling two splits must be
  owned by exactly one). Fixed-width with `record_length` is low-risk; delimited and
  multi-member gzip need careful seam handling.

---

### 4. Branchless / batched fixed-width field slicing and integer parsing

- **Layer:** native parse
- **What:** In fixed-width mode with `fixed_bounds_safe == true`, `parse_field_flat`
  (`writer/field_parsers_flat.odin`) still re-slices `record[start:start+length]` and
  calls `trim_space_bytes` per field, and `parse_long_fast` (`writer/integer_parser.odin`)
  accumulates one digit at a time with a per-digit overflow guard. Two refinements:
  (a) SWAR/SIMD whitespace trim — process 8 bytes at a time to find first/last
  non-space instead of the scalar byte loops in `trim_space_bytes`; (b) branchless
  fixed-width integer parse for known-width numeric fields (the width is `inst.src_length`,
  a compile-once constant per column) using the classic SWAR "parse 8 digits in parallel"
  trick, skipping the per-digit `if accum > (limit-digit)/10` divide. The overflow guard
  can be hoisted: a field of width W cannot overflow i64 if W <= 18.
- **Why:** Full-schema parse is CPU-bound; `parse_field_flat` (~19%) and the integer/
  trim work inside it are the single largest native cost. The per-digit hardware divide
  in the overflow check and the scalar trim loops are the hottest micro-ops. Width is
  known per column, so most overflow checks are statically unnecessary.
- **Expected impact:** Med-High on full-schema and numeric-heavy column-pruned scans;
  Med on SUM aggregate (Phase 6 parses 7 numeric cols per record).
- **Effort:** M — SWAR integer parse + trim are well-trodden but need careful handling
  of signs, leading/trailing spaces, and the `parse_ok=false` fallback to `is_field_null`.
- **Risk:** Med — numeric correctness across sign, padding, and malformed inputs; keep
  `parse_long_fast` as the fallback when the fast lane rejects.

---

### 5. Combine trim + null-check + slice into a single pass; skip trim for numerics

- **Layer:** native parse
- **What:** For every non-struct field, `parse_field_flat` calls `trim_space_bytes`
  (two scans) then `is_field_null` (length check + optional `mem.compare` against the
  null guard), then the type parser re-scans leading whitespace again
  (`parse_long_fast` skips a `-`/`+` only; `parse_decimal_fast`/`decimal_skip_whitespace`
  re-skips whitespace; `strconv.parse_f64` re-parses the whole slice). Numeric parsers
  already tolerate surrounding whitespace, so the explicit `trim_space_bytes` before
  numeric parsing is redundant double work. Restructure: trim once, and for numeric
  types feed the untrimmed (or single-trimmed) slice directly to a parser that detects
  "all whitespace" → null in the same scan it uses to parse.
- **Why:** Trim is invoked once per field per row across 140 columns; eliminating the
  redundant whitespace scans removes a measurable slice of the ~19% `parse_field_flat`
  cost. The current code scans the field bytes 2–3 times.
- **Expected impact:** Med on full-schema; Low-Med on numeric-pruned scans.
- **Effort:** S-M — reorganize `parse_field_flat`/`parse_array_element_flat` so the
  null determination is folded into the numeric fast path; string/boolean still need
  the trim.
- **Risk:** Low-Med — must preserve exact null/blank-as-null/`null_guard` semantics and
  the `zero_numerics_as_null` interaction.

---

### 6. Reduce the compressed→row copy chain (eliminate redundant memcpys)

- **Layer:** memory
- **What:** The current data path is FS → JVM `tempBuffer` → RB1 (`MemorySegment.copy`)
  → (wrap-around) `rb1_temp_buf` → zlib `local_buf` → `row_buffer`/`batch_row_buffer` →
  UnsafeRow. Two avoidable copies: (a) the JVM-heap `tempBuffer` in
  `FixateBackgroundReader.runReaderLoop` — read directly into an off-heap segment
  (`ByteBuffer`/`MemorySegment`-backed read) and copy once into RB1, or read straight
  into RB1's free region when contiguous; (b) the `rb1_temp_buf` wrap-around staging
  copy in `io_thread_setup_stream_inputs` — call `inflate` twice (once per wrapped
  segment) instead of copying both halves into a contiguous temp buffer, since zlib
  inflate is resumable across `avail_in` boundaries.
- **Why:** On agg/few-column workloads the copy bandwidth competes with inflate for
  memory bandwidth on the same core; trimming copies frees bandwidth and L2/L3 for the
  inflate floor. The wrap-around copy is `rb1_size`-bounded and happens every wrap.
- **Expected impact:** Med on agg/few-column (bandwidth-sensitive); Low on full-schema.
- **Effort:** M — (a) touches the Scala IO loop and Hadoop read API (use
  `ByteBuffer`-based positioned reads where the FS supports it); (b) splits one inflate
  call into two in `io_thread.odin`.
- **Risk:** Med — (b) must correctly accumulate `consumed`/`produced` across the two
  inflate calls and handle `Z_BUF_ERROR`/`Z_STREAM_END` on either half.

---

### 7. Verify GC-safepoint behavior of the long-running `isTrivial` downcall

- **Layer:** FFI boundary / threading
- **What:** `fixate_next_rows` is bound with `Linker.Option.isTrivial()`
  (`NativeLibLoader.scala`), which suppresses the JNI/Panama thread-state transition so
  the JVM treats the call as not crossing a safepoint. But this call can run *long*: it
  loops up to `MAX_BATCH_SIZE` rows and, on the consumer-side decompression model, can
  invoke zlib inflate. A long trivial downcall stalls any pending stop-the-world
  safepoint for its full duration (every other thread waits). Action: (a) confirm batch
  fill time stays bounded (it currently does, since it `break`s at one batch and returns
  `-2` on stall before blocking — good); (b) ensure the engine **never blocks**
  (semaphore wait) inside the trivial call — today `fixate_next_rows` returns `-2`
  rather than calling `fixate_wait_for_data`, which is correct and must be preserved;
  (c) if suggestion #1 moves inflate off this thread, the trivial call becomes pure
  parse and is safely short. Document this invariant so a future change doesn't
  accidentally block inside the trivial downcall.
- **Why:** Trivial downcalls that block or run unboundedly are a known source of
  safepoint-induced GC pauses and latency cliffs that won't show in throughput averages
  but will spike p99. The current `-2`-before-block design is correct; the risk is
  regression.
- **Expected impact:** Low on average throughput; Med on tail latency / multi-core
  executors sharing safepoints. Primarily a correctness/robustness guard.
- **Effort:** S — audit + a comment/invariant; optionally add a max-iterations cap and
  a debug assertion that the engine never blocks while `is_batching`.
- **Risk:** Low.

---

### 8. SIMD-accelerate Latin-1 → UTF-8 transcoding and the size pre-pass

- **Layer:** native parse / memory
- **What:** `latin1_to_utf8_size` and `latin1_to_utf8_copy` (`writer/unsafe_row.odin`)
  are scalar byte loops, and the size pass scans the string twice (size then copy).
  When `encoding != ISO-8859-1` (the common UTF-8/ASCII case) strings are a single
  `mem.copy` already — good. For Latin-1: SIMD-detect whether a 16/32-byte block is
  pure-ASCII (`movemask` of the high bit); if so, bulk-copy the block 1:1 and skip the
  per-byte branch; only fall to the 2-byte expansion path for blocks containing
  high bytes. Also fuse size+copy by writing into a worst-case-sized region and
  recording the actual length (the var-len section is 8-byte padded anyway).
- **Why:** For Latin-1 string-heavy schemas the double scan + per-byte branch is pure
  overhead; most real Latin-1 text is predominantly ASCII, so the fast block-copy lane
  hits often.
- **Expected impact:** Med on Latin-1 string-heavy full-schema scans; zero for
  UTF-8/ASCII (already single-copy).
- **Effort:** M — SIMD ASCII detection + dual-lane copy, plus the fuse to avoid the
  size pre-pass.
- **Risk:** Low-Med — boundary handling for blocks straddling ASCII/high-byte; keep
  scalar fallback for the tail.

---

### 9. Aggregate fast path: skip trim/null work for COUNT(*) and integral SUM

- **Layer:** native parse
- **What:** `agg_update_record` (`aggregate/aggregate.odin`) already short-circuits
  `CountStar`. For SUM/MIN/MAX/COUNT(col) it slices, trims (`trim_space_bytes`), runs
  `is_field_null`, then parses. Two refinements: (a) precompute per-agg whether the
  null guard is even active (`null_guard_len == 0` && `!blank_as_null`) and skip the
  null machinery entirely when it can never fire; (b) for integral SUM, use the
  branchless fixed-width integer parse from suggestion #4 directly on the field window.
  Since aggregate mode bypasses filters/limit/corrupt handling, the per-record path is
  already lean — these remove the remaining per-field scans.
- **Why:** Phase 6 (SUM over 7 numeric cols) is decompression-bound but the parse work
  it does still competes for the same core; trimming it tightens the loop so more of
  the core goes to inflate (or, with #1, hides fully).
- **Expected impact:** Med on Phase 6; Low on Phase 5 (COUNT(*) already trivial).
- **Effort:** S — localized to `aggregate.odin`.
- **Risk:** Low — preserve null semantics where the guard *is* active.

---

### 10. Arena: huge pages and NUMA-local placement (beyond pre-touch)

- **Layer:** memory
- **What:** `pre_touch_arena` (`engine/engine.odin`) already faults every 4 KB page,
  which removes page-fault latency. Two further levers: (a) request 2 MB transparent/
  explicit huge pages for the arena (the JVM allocates it via Panama `Arena.allocate`;
  on Linux a `madvise(MADV_HUGEPAGE)` on the arena region, or `-XX:+UseTransparentHugePages`
  / `-XX:+UseLargePages` for the off-heap mapping) — fewer TLB misses across the 4 MB
  batch buffer + RB1 + temp buffers that are walked every batch; (b) pin the executor
  thread and background thread to the same NUMA node and allocate the arena there, so
  RB1 producer/consumer traffic stays node-local. The pre-touch loop reads-then-writes
  (`p[i] = p[i]`); on huge pages, stride by 2 MB instead of 4 KB.
- **Why:** The hot path streams through several MB of buffers per batch (RB1,
  `local_buf`, `batch_row_buffer`); TLB pressure and cross-NUMA RB1 traffic add latency
  that pre-touch doesn't address. Bandwidth-bound agg workloads benefit most from
  node-local placement.
- **Expected impact:** Low-Med, workload- and hardware-dependent (bigger on NUMA boxes
  and large `rb1_size`); negligible on small single-socket runs.
- **Effort:** M — huge-page request is a few lines but environment-sensitive; NUMA
  pinning needs thread-affinity control on the JVM side.
- **Risk:** Med — huge-page allocation can fail/fragment; must fall back gracefully.
  NUMA pinning interacts with Spark's own thread scheduling.

---

### 11. Float/Double parsing fast path (replace `strconv.parse_f64`)

- **Layer:** native parse
- **What:** `parse_field_flat` and `parse_array_element_flat` parse Float/Double via
  `strconv.parse_f64(string(trimmed))`, a general-purpose parser. For fixed-width
  numeric fields a specialized integer-mantissa + power-of-10 scaling parser (à la
  the existing decimal `POWERS_OF_10` table) is typically several times faster for
  the common "digits[.digits]" form, falling back to `strconv.parse_f64` only for
  scientific notation / NaN / Inf.
- **Why:** When schemas use Double/Float heavily this is a per-field cost on the hot
  path comparable to the decimal path. The decimal module already demonstrates the
  precomputed-powers technique to reuse.
- **Expected impact:** Med on float/double-heavy full-schema scans; Low otherwise.
- **Effort:** M — correct rounding to nearest f64 for the fast lane is the tricky part;
  conservatively restrict the fast lane to inputs short enough to be exactly
  representable and defer the rest to `strconv`.
- **Risk:** Med — floating-point rounding correctness; a too-aggressive fast lane can
  produce off-by-1-ULP results. Gate strictly and fall back.

---

### 12. Reuse decompressor across gzip members without full reset; tune zlib-ng

- **Layer:** decompression
- **What:** On multi-member gzip, `io_thread_inflate_and_post_progress` calls
  `decompressor_reset` (`inflateReset`) at each `stream_end`. Confirm zlib-ng is built
  with its fastest configuration: the Makefile builds zlib-ng with `-DZLIB_COMPAT=ON`
  and default release flags — verify the optimized (SIMD/CRC) code paths are enabled
  for the target arch (zlib-ng auto-dispatches, but `-DWITH_OPTIM=ON` / native arch
  flags matter) and that the chunk size handed to inflate (currently the full `unread`
  window, bounded by `rb1_size`) is large enough to amortize per-call overhead. Also
  consider raising the default `rb1_size` (1 MB) and `local_buf` (1 MB) for
  decompression-bound workloads so inflate runs in larger batches.
- **Why:** zlib inflate is the ~34% floor for agg/few-column; any constant-factor win
  in inflate throughput moves the floor directly. Larger inflate batches reduce
  per-call and semaphore-post overhead in `io_thread_inflate_and_post_progress`.
- **Expected impact:** Med on agg/few-column (directly on the floor); Low on full-schema.
- **Effort:** S-M — mostly build-flag verification + a default-size bump (configurable
  via existing `rb1_size` option); `local_buf` size is currently hard-coded at 1 MB in
  `init_buffers_and_dec`.
- **Risk:** Low — larger buffers cost arena memory (already budgeted in
  `fixate_get_required_memory_size`); verify the sizing math stays consistent.

---

### 13. Avoid re-zeroing the null bitset and re-deriving offsets per row

- **Layer:** native parse / memory
- **What:** `row_writer_init` (`writer/unsafe_row.odin`) `mem.zero`s the null bitset on
  every row, and `parse_field_flat` writes a value then implicitly leaves the null bit
  cleared via `row_writer_clear_null` inside each typed write — meaning each field both
  zeros (init) and clears (write). For fully-populated (non-null) wide rows this is
  redundant. Optimization: since most fixed-width fields are non-null, default the
  bitset to all-zero once and only *set* bits for nulls (drop the per-write
  `row_writer_clear_null` for the common non-null case by relying on the init zero).
  The typed writers currently call `row_writer_clear_null` unconditionally before
  writing the slot — that clear is a redundant load/and/store when the bit is already 0
  from init.
- **Why:** Across 140 columns × millions of rows, the redundant clear-null
  (read-modify-write of the bitset word) per field is a measurable fraction of
  `parse_field_flat`. The init `mem.zero` already guarantees the bit is 0.
- **Expected impact:** Med on full-schema (wide rows, mostly non-null); Low on
  null-heavy data.
- **Effort:** S — drop the unconditional `row_writer_clear_null` in the typed `write_*`
  procs and rely on the init zero; only `row_writer_write_null` sets bits. Verify nested
  struct/array writers (which reuse a sub-region) also init-zero their bitset.
- **Risk:** Med — must guarantee every writer path init-zeros its bitset region exactly
  once; a missed zero leaves a stale null bit. Needs the existing unit tests to cover
  re-used buffers.

---

### 14. Pre-resolve config booleans into the flat instruction to shrink the inner loop

- **Layer:** native parse
- **What:** Inside `parse_field_flat` the inner switch reads
  `eng.config.zero_numerics_as_null`, `eng.config.encoding`, and (per field)
  `is_field_null` consults `eng.config.blank_as_null`/`null_guard_len`. These are
  loop-invariant across the whole scan. Bake the resolved behavior into the
  `ParseInstruction` (or into a small per-engine "flags" struct kept in a register-hot
  local) at `build_parse_schedule` time so the hot loop branches on a local, not on
  fields reached through the `eng.config` pointer each iteration. Similarly, the
  `has_special` hoist in `parse_normal_fields` is good — extend the same idea to push
  the encoding/zero-null decisions out of the per-field path.
- **Why:** Reaching through `eng.config` per field per column defeats some of the
  register allocation and adds dependent loads on the hottest loop; pre-resolved flags
  improve branch predictability and ILP in the ~19% `parse_field_flat`.
- **Expected impact:** Low-Med on full-schema; Low elsewhere.
- **Effort:** S-M — extend `ParseInstruction`/engine flags and `build_parse_schedule`.
- **Risk:** Low — purely a data-layout refactor; semantics unchanged.

---

## Cross-cutting notes

- **Measure each change against both workload classes.** A win on full-schema parse
  (e.g. #4, #13) may be invisible on agg workloads (decompression-bound), and vice
  versa. The benchmark phases map cleanly: Phase 1 = parse-bound, Phases 2/5/6 =
  decompression-bound.
- **#1 and #2 are partly substitutes for #4–#14.** If decompression is overlapped (#1)
  and output goes columnar (#2), several micro-parse optimizations stop being
  bottleneck-relevant for their target workloads. Prefer landing #1/#2/#3 first, then
  re-profile before investing in the native micro-opts.
- **Keep the row-oriented UnsafeRow path as the correctness reference.** Columnar (#2)
  and SWAR parsers (#4, #11) should ship behind the existing tests with the current
  path as fallback for nested/array schemas and malformed inputs.
</content>
</invoke>
