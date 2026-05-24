# Fixate — Performance Review (Claude Sonnet 4.6)

> Net-new, prioritized optimization analysis. Items already implemented (SIMD delimiter
> search, flat parse schedule, decimal i64 fast-path, `-no-bounds-check`, rdtsc profiling,
> batched FFI, aggregate pushdown, filter/limit/column pushdown, zlib-ng arena routing) are
> treated as done and are **not** re-proposed. The earlier review (`perf-optimization-suggestions.md`)
> covers a strong set of macro ideas; this document focuses on distinct angles and provides
> additional depth on mechanisms the earlier pass noted but did not fully detail.

---

## Executive summary

Three structural observations shape this review's priorities:

1. **The RB1 producer spins in a `LockSupport.parkNanos(100_000)` poll loop** when the ring
   buffer is full (`FixateBackgroundReader.handleRb1Full`). On decompression-bound workloads
   where the background thread outruns the consumer, this means 100 µs of stall per overflow
   event instead of a true semaphore block. Conversely, the space semaphore (`rb1_space_sem`)
   already exists in the native layer and is posted by the consumer after every inflate chunk —
   the JVM side simply does not use it. Wiring the producer to block on `fixate_wait_for_space`
   rather than busy-spin eliminates both the unnecessary CPU burn and the 100 µs latency
   floor when the buffer is actually full.

2. **Every call to `row_writer_clear_null` in a typed write proc is a redundant RMW on a
   null bitset that `row_writer_init` has already zeroed.** There are exactly 10 typed
   `row_writer_write_*` procs in `unsafe_row.odin`, each calling `row_writer_clear_null`
   unconditionally. In the common non-null case this is a load + AND + store on a cache-hot
   cache line for every field of every row — at 110 columns per row and millions of rows per
   file, this is a measurable fraction of the ~19% `parse_field_flat` cost. The init already
   zeroes the region; the clear is pure overhead when the null bit was never set.

3. **The `local_buf` compaction (`io_thread_ensure_buffer_space`) does a `mem.copy` of
   unprocessed decompressed bytes back to offset 0 on every call after the read pointer
   advances.** Since the parse loop calls `io_thread_decompress_chunk` (and therefore
   `io_thread_ensure_buffer_space`) on every iteration when data is present, and reads
   advance by one record at a time (`local_read_offset += record_len` or `delim_pos + 1`),
   this compaction fires hundreds of times per inflate batch — copying the remaining
   partially-consumed window back to the front of a 1 MB buffer. Switching `local_buf` to
   a virtual-ring view with wrap-aware record extraction would eliminate all of these copies.

These three items are distinct from, and complementary to, the high-ROI items in the
earlier review. They are ordered by impact-to-effort ratio.

---

## Top 3 by ROI

| Rank | Item | Expected Impact | Effort |
|------|------|----------------|--------|
| 1 | Replace producer busy-spin with `fixate_wait_for_space` semaphore | H on RB1-full workloads | S |
| 2 | Eliminate redundant `row_writer_clear_null` in typed write procs | M-H on full-schema (110 col) | S |
| 3 | Eliminate `local_buf` compaction via a logical-ring decompressed buffer | M on all workloads | M |

---

## Prioritized suggestions

---

### 1. Replace the JVM producer busy-spin with the existing space semaphore

- **Layer:** threading / FFI boundary
- **What:** `FixateBackgroundReader.handleRb1Full` (lines 126-143) spin-polls ring-buffer
  space with `LockSupport.parkNanos(100_000)` — 100 microsecond sleeps in a `while (space == 0)`
  loop. The native layer already exposes `fixate_wait_for_space` (bound in `NativeLibLoader`,
  line 174-179), which blocks on `sync.sema_wait(&engine_inst.rb1_space_sem)`. The consumer
  posts `rb1_space_sem` after every `io_thread_inflate_and_post_progress` call that consumes
  bytes (`sync.sema_post(&engine.rb1_space_sem)`). Change `handleRb1Full` to call
  `NativeLibLoader.fixate_wait_for_space.invoke(engineHandle)` instead of the sleep loop.
  The consumer already posts the semaphore at the right time (after each inflate chunk
  consumes input bytes and advances `read_ptr`); the producer just needs to wait on it.
- **Why:** When the ring buffer fills — which happens whenever decompression outpaces IO
  or the consumer is slower than the producer — the current implementation wastes a full
  CPU core burning through `parkNanos(100_000)` intervals. The space semaphore was
  purpose-built for this case and is already correctly posted from the native side.
  Additionally, 100 µs of wasted latency per full-buffer event creates a stall that shows
  up in `rb1_full_stalls_time_ns` and directly slows the IO pipeline on small files where
  the buffer fills quickly.
- **Expected impact:** High on workloads where RB1 fills frequently (small `rb1_size`
  configs, fast network FS, decompression-bound aggregates); Med on large `rb1_size` runs
  where overflows are rare. Eliminates unnecessary CPU use on the producer thread.
- **Effort:** S — a one-line change in `handleRb1Full`: replace the `while`/`parkNanos`
  body with a single `NativeLibLoader.fixate_wait_for_space.invoke(engineHandle)` call.
  The stall metrics instrumentation in the existing loop should be preserved by wrapping the
  invoke with `System.nanoTime()` before/after.
- **Risk:** Low. The semaphore contract is already established and correct. One caveat:
  `fixate_wait_for_space` is a blocking non-trivial downcall (unlike `fixate_next_rows`),
  so it correctly participates in JVM safepoints. Verify the `destroyRequested` flag check
  still exits the outer loop after the semaphore wakes.

---

### 2. Drop `row_writer_clear_null` from every typed write proc (rely on init zero)

- **Layer:** native parse / memory
- **What:** `row_writer_init` (`unsafe_row.odin`, line 47-49) calls `mem.zero` on the null
  bitset region at the start of every row. All 10 typed write procs (`row_writer_write_long`,
  `row_writer_write_int`, `row_writer_write_double`, etc.) then call `row_writer_clear_null`
  before writing the slot — which performs a load, AND, and store on the bitset word to
  clear a bit that is already 0. This is redundant in the common non-null path. The only
  proc that sets null bits is `row_writer_write_null`. Fix: remove the `row_writer_clear_null`
  call from every typed `row_writer_write_*` proc in `unsafe_row.odin`. The init zero
  already guarantees the bits are 0. Only `row_writer_write_null` needs to set them (which
  it does, via `word_ptr^ |= ...`). Apply the same change to `UnsafeArrayWriter` typed
  writes in `unsafe_array.odin`.

  The same redundancy exists for nested struct/array writers: `row_writer_clear_null` in
  `write_nested_struct_flat` and `write_array_struct_element_flat` (field_parsers_flat.odin
  lines 33, 168) is also redundant if the nested writer's bitset was zeroed by its own init.
- **Why:** With 110 columns per row, every row serialization calls `row_writer_clear_null`
  110 times in the non-null case. Each call is a read-modify-write (load u64, AND with mask,
  store u64). The bitset lives in the row buffer which is cache-hot, but the AND+store
  pipeline still serializes the write to the slot below it. At millions of rows per second
  this is a measurable portion of the ~19% `parse_field_flat` cost — specifically the
  portion attributed to the `write_*` subfunctions.
- **Expected impact:** Med-High on full-schema (110 columns, mostly non-null data); Low on
  null-heavy data (where the null-set path dominates anyway). The gain is proportional to
  the fraction of non-null fields, which in fixed-width data with well-formed records is
  typically near 100%.
- **Effort:** S — mechanical removal of `row_writer_clear_null` calls from typed writers.
  The existing unit tests in `main_test.odin` serve as regression guards.
- **Risk:** Low-Med. The correctness invariant is: every writer must zero its bitset exactly
  once before any typed write. This is guaranteed by `row_writer_init` for the top-level
  writer and by `write_nested_array_init` (which calls `mem.zero` on lines 142 in
  `writer_helpers.odin`) for arrays. Nested struct writers init via `row_writer_init` for
  sub-structs. One risky case: if any code path reuses a row buffer without re-calling
  `row_writer_init` (e.g., a hypothetical future pooled-row optimization), a stale null bit
  from a previous row would persist. The fix should be accompanied by a `#assert` or
  comment documenting the invariant.

---

### 3. Eliminate repeated `local_buf` compaction with a logical-ring decompressed buffer

- **Layer:** native parse / memory
- **What:** `io_thread_ensure_buffer_space` (`parser/io_thread.odin`, lines 150-171)
  copies the unprocessed tail of the decompressed buffer back to offset 0 every time
  `local_read_offset > 0`. This fires on every iteration of the main loop where a record
  was consumed: after each `parse_next_record_fixed` (advances `local_read_offset` by
  `record_length`) or `parse_next_record_delimited` (advances by `delim_pos + 1`), the
  next `fixate_next_row_loop_step` calls `io_thread_ensure_buffer_space` and copies the
  remaining bytes. For a 1 MB `local_buf` holding thousands of records, each compaction
  moves proportionally large amounts of data.

  Replacement: maintain `local_buf` as a true circular structure with `local_read_offset`
  and `local_write_offset` as monotonically increasing counters modulo buffer capacity.
  Fixed-width records are always contiguous within `record_length` bytes; the record slice
  is `local_buf[read_idx : read_idx + record_length]` where `read_idx = local_read_offset %
  capacity`. If `read_idx + record_length > capacity` (wrap case), copy the record into a
  small stack-allocated staging buffer (at most `max_record_length` bytes, already known
  from the blueprint) before handing it to `parse_single_record`. For the delimited case,
  the SIMD delimiter search already handles a single contiguous scan; wrap detection is an
  additional branch. The existing `rb1_temp_buf` pattern (used for the compressed ring
  buffer) can be replicated here.
- **Why:** The compaction `mem.copy` is on the hot parse path and is proportional to the
  unread data remaining in `local_buf`. For a 1 MB buffer processing 1151-byte records, a
  typical inflate produces ~300 KB of decompressed data. After each record is consumed,
  `ensure_buffer_space` copies ~299 KB back. Over the full file this adds up to significant
  wasted memory bandwidth. For decompression-bound workloads, this is extra pressure on the
  core's memory subsystem at the same time inflate is already saturating it.
- **Expected impact:** Med on all workloads — the compaction is proportional to the inflate
  batch size and fires unconditionally. Larger `rb1_size` / `local_buf` settings (as
  suggested in the earlier review) amplify the cost, so this fix becomes more important
  as those knobs are tuned up.
- **Effort:** M — the circular buffer bookkeeping is straightforward but requires modifying
  `io_thread_ensure_buffer_space`, `parse_next_record_fixed`, `parse_next_record_delimited`,
  and the EOF handler `io_thread_handle_eof`. The wrap-around staging copy for fixed-width
  is small. Delimited mode is slightly trickier: the SIMD scan must correctly handle a
  delimiter that falls in the wrapped portion.
- **Risk:** Med — circular buffer arithmetic is a common source of off-by-one errors.
  The existing tests cover parse correctness; add tests with buffer sizes that force the
  wrap-around case.

---

### 4. Avoid re-slicing and re-branching on `fixed_bounds_safe` inside the type-switch

- **Layer:** native parse
- **What:** `parse_field_flat` (field_parsers_flat.odin, lines 228-346) has a two-phase
  structure: first a bounds/null check that produces `trimmed` and `is_null`, then a
  `#partial switch inst.type_code` that re-reads `inst.src_offset`/`inst.src_length` as
  `start`/`length` (but only to check, since the slice was already computed). More
  importantly, the null check involves three branches: `!eng.fixed_bounds_safe &&
  start+length > len(record)`, `is_field_null(eng, trimmed)`, and `inst.null_value_len > 0
  && mem.compare(...)`. In the hot path for a schema with `fixed_bounds_safe == true`,
  `blank_as_null == false`, and `null_guard_len == 0`, all three branches are cold-path.
  Yet the compiler must still emit and predict all three because they are runtime-evaluated.

  Improvement: hoist the three null-detection branches into a single combined path
  controlled by a per-engine flags byte (`has_null_checks: bool`) computed at init from
  `(config.blank_as_null || config.null_guard_len > 0)`. When `!fixed_bounds_safe &&
  !has_null_checks && inst.null_value_len == 0` are all known at row-start, the entire null
  detection block collapses to a compile-eliminated dead branch. The `has_null_checks` flag
  can live inline in `EngineInstance`; the per-field `inst.null_value_len` check stays
  since it is per-instruction.

  Similarly, `eng.config.zero_numerics_as_null` is tested once per numeric field per row
  (110 times in the full-schema case). Baking this into a per-field flag in
  `ParseInstruction` (e.g., a precomputed `flags: u8` bitmask at schedule-build time)
  would allow a single `if inst.flags & ZERO_AS_NULL != 0` check without loading
  `eng.config` through the pointer on each field.
- **Why:** At 110 columns per row the hot inner loop body of `parse_field_flat` is called
  110 million times per million rows. The branch predictor does well for uniform data, but
  the pointer chain `eng -> config -> field` adds dependent loads that can miss even in L1
  when the config is not resident. Pre-resolved flags eliminate the chain.
- **Expected impact:** Low-Med on full-schema; the gain is primarily in IPC improvement and
  branch prediction accuracy at high column counts. In the common "all non-null, no zero
  check" config, multiple branches per field collapse.
- **Effort:** S-M — add `has_null_checks: bool` to `EngineInstance`, set it in
  `init_buffers_and_dec`, and restructure the `parse_field_flat` null block. For per-field
  zero-null flags: extend `ParseInstruction` with a `flags` byte, set it in
  `populate_field_instructions`.
- **Risk:** Low — semantics are unchanged; the optimization is only a data-layout refactor.

---

### 5. Eliminate double-decompression-reset on non-multi-member gzip by tracking stream state lazily

- **Layer:** decompression
- **What:** `io_thread_inflate_and_post_progress` (io_thread.odin, lines 72-109) resets the
  zlib stream at the *start* of the next call after `stream_end` is set: it checks
  `if dec.stream_end { zb.decompressor_reset(dec) }` before every inflate call. For
  single-member gzip files (the common case), `Z_STREAM_END` is returned exactly once
  at EOF, and the reset happens one time during the drain phase. This is not harmful, but
  `inflateReset` re-initializes internal state and may incur a small overhead.

  More substantively: for the single-member case, after `Z_STREAM_END` is returned the
  stream has no more bytes to produce. The subsequent inflate calls in the EOF drain path
  (`handle_eof_and_skip_lines`, `io_thread_handle_eof`) will drive inflate with `avail_in=0`
  after reset, producing nothing. These no-op inflate calls can be avoided by tracking
  `dec.stream_end` and short-circuiting `io_thread_decompress_chunk` when the stream is
  ended and no more input exists.

  Separately, `decompressor_reset` calls `inflateReset` which preserves the allocated window
  but re-initializes the Huffman tables. For files where the gzip stream ends before all
  records are parsed (truncated writes or trailing newlines), extra reset+inflate cycles
  waste time.
- **Why:** On agg/few-column workloads where the inflate floor is ~34%, any unnecessary work
  in the inflate call path is a direct reduction of throughput. Short-circuiting the
  `stream_end` drain removes calls to `inflate` with zero input in the EOF phase.
- **Expected impact:** Low — the impact is limited to the EOF drain phase (milliseconds per
  file). However, at high file counts (e.g., 24-file flat benchmark) this accumulates.
- **Effort:** S — add a `if dec.stream_end && rb.rb1_unread_data(engine.rb1_header) == 0`
  early return in `io_thread_decompress_chunk`.
- **Risk:** Low — the stream_end/reset protocol already works; this adds a short-circuit
  that only fires when the stream is known complete and no new input could arrive.

---

### 6. Replace `handleRb1Full` spin-poll count/time instrumentation with atomic add

- **Layer:** threading / JVM side
- **What:** `FixateBackgroundReader.handleRb1Full` (lines 127-131) reads the full-stalls
  count and time values from the `rb1Addr` memory segment using plain (non-atomic)
  `MemorySegment.get/set`. However, the native side also reads these values from the same
  struct fields (`rb1_header.full_stalls_count`, `rb1_header.full_stalls_time_ns`) in
  `fixate_get_metrics`. On multi-core, the JVM reader thread and the native metrics reader
  can race without ordering guarantees. The ring buffer header uses cache-line padding (the
  `_pad1` / `_pad2` arrays in `RingBuffer1Header`) to separate `write_ptr` and `read_ptr`,
  which is correct, but the stall counters share a 64-byte cache line with `read_ptr`
  (offsets 64+ in the struct) and are written by the JVM producer thread while being read
  by the Scala metric logger. Use `VarHandle` with appropriate memory ordering for the
  counter updates, mirroring the `writePtrHandle`/`readPtrHandle` pattern already used in
  `pushChunksToRingBuffer`.
- **Why:** This is a correctness/reliability finding rather than a throughput win. Incorrect
  stall counter reads will corrupt telemetry but not affect parse throughput. However, on
  weakly-ordered architectures or future JVM/CPU combinations, the unsynchronized writes
  could cause missed or torn stall updates that degrade the debugging signal.
- **Expected impact:** Negligible throughput effect; Med correctness / telemetry accuracy.
- **Effort:** S — create `VarHandle` entries for the stall count/time fields in `Layouts`
  and use them in `handleRb1Full`.
- **Risk:** Low — this tightens memory ordering without changing logic.

---

### 7. Batch the `fixate_notify_pushed` downcall: call once per `read()` not per partial write

- **Layer:** FFI boundary / threading
- **What:** `FixateBackgroundReader.pushChunksToRingBuffer` (lines 172-193) calls
  `NativeLibLoader.fixate_notify_pushed.invoke(engineHandle)` inside the `while (bytesWritten < bytesRead)`
  loop — once for every partial write when ring buffer space is insufficient to write all
  `bytesRead` bytes at once. In the common case where there is enough space, the loop body
  runs once and the notify is correct. But when the buffer is partially full, multiple small
  writes each trigger a separate downcall (a full Panama FFI round-trip including thread
  state transition). Since `fixate_notify_pushed` just posts a semaphore (`sync.sema_post`),
  one post per `read()` call is sufficient: the consumer will wake once and drain as much
  as it can. Move the `fixate_notify_pushed` call to after the inner `while` loop exits.
- **Why:** Extra FFI transitions add latency and invalidate the JVM's JIT-compiled inline
  cache state. Each downcall is cheaper than a JNI call but not free; on high-throughput
  pipelines a spurious extra notify per IO chunk is wasted work.
- **Expected impact:** Low-Med — primarily affects high-bandwidth pipelines where the ring
  buffer fills and the inner loop iterates more than once per `read()`. Zero effect in the
  common single-iteration case.
- **Effort:** S — move one line out of the inner loop.
- **Risk:** Low — semaphore post is idempotent from the consumer's perspective; posting
  once per `read()` delivers the same wakeup guarantee.

---

### 8. Parse-schedule reorder: put string and decimal columns last to improve ILP

- **Layer:** native parse
- **What:** The flat `ParseSchedule` is built by `build_parse_schedule` in column-definition
  order. For a schema with mixed types (strings, ints, decimals), the parse loop alternates
  between variable-width operations (string `mem.copy` + `current_var_offset` update) and
  fixed-width operations (integer/decimal stores to the fixed section). This alternation
  prevents the CPU from running adjacent fixed-width writes in parallel because each write
  to `current_var_offset` is a dependency for the next string. Reorder the parse schedule
  so all fixed-width scalar types (Int, Long, Short, Byte, Double, Float, Boolean, Date,
  Timestamp, small Decimal) execute first, then all variable-width types (String, large
  Decimal) last. Since each field writes to a pre-computed `null_bitset_size + field_idx *
  8` slot (no dependency between fixed-width slots), the CPU can overlap many of them.
- **Why:** The current order generates write-after-write hazards between string
  `current_var_offset` updates and the next field's null/slot write in the string path.
  Grouping scalars together maximizes the window of independent writes visible to the
  out-of-order execution engine. This matches the access pattern of `UnsafeRow`'s own
  design (null bitset, then fixed section, then variable section).
- **Expected impact:** Low-Med on string-heavy schemas; Low on pure-numeric schemas. The
  benchmark schema has 10 strings, 10 ints, 10 longs, 10 decimals, etc. — mixed enough
  for grouping to help.
- **Effort:** M — requires a reordering pass in `build_parse_schedule` that preserves the
  `dst_field` mapping (each instruction's `dst_field` must still point to the original
  schema column index, which it does). The reorder is purely of the instruction evaluation
  order, not of the output slot. A stable partition (`fixed-width first, variable-width
  last`) is sufficient.
- **Risk:** Med — the reorder must not change semantic order for schema-level dependencies
  (e.g., filter evaluation uses `src_offset` not `dst_field` order, so filters are
  unaffected). String and struct `current_var_offset` updates must remain internally
  ordered within the variable-width group.

---

### 9. Pre-compute per-column `check_numeric_bounds` at schedule build time

- **Layer:** native parse
- **What:** `parse_field_flat` calls `check_numeric_bounds(val, inst.type_code)` for every
  Int/Short/Byte field (Long and Timestamp always return `true` from `check_numeric_bounds`).
  The function is a `#partial switch` on `inst.type_code` followed by a comparison. For
  `Long` and `Timestamp`, the current code in `check_numeric_bounds` returns `true`
  unconditionally — the call is pure overhead. For `Int`/`Date`, the bounds are `[-2^31,
  2^31-1]`, which for fixed-width fields of width ≤ 10 are *always* satisfied because
  `parse_long_fast` can produce at most 10-digit values within int32 range. For fields of
  known width ≤ 9 (schema-driven), the bounds check is statically unnecessary.

  Add a `skip_bounds_check: bool` field to `ParseInstruction`, set to `true` at
  `build_parse_schedule` time when `(type_code == .Long || type_code == .Timestamp) ||
  (type_code == .Int && src_length <= 9) || ...`. The hot loop then checks a single bool
  instead of calling the function.
- **Why:** The `check_numeric_bounds` call adds an indirect switch + compare on every
  integer field. Eliminating it for the statically-provable cases removes a function call
  and two comparisons from the inner loop for the majority of integer columns.
- **Expected impact:** Low-Med — marginal improvement per integer field, amplified at 110
  columns / millions of rows. Greatest benefit on schemas with many Long/int columns where
  the bounds check is always vacuous.
- **Effort:** S — add the field to `ParseInstruction` (already has padding space) and set
  it in `populate_field_instructions`.
- **Risk:** Low — the skip only applies when bounds are provably unnecessary; the fallback
  `check_numeric_bounds` path is preserved.

---

### 10. Hoist `is_field_null` null-guard `mem.compare` out of the per-field path for all-null-guard-absent schemas

- **Layer:** native parse
- **What:** `is_field_null` (`writer/field_parsers.odin`, lines 20-31) tests two conditions:
  `blank_as_null && len(trimmed) == 0`, and then (if `null_guard_len > 0`) a `mem.compare`
  against the null guard slice. The `null_guard_len > 0` check is loop-invariant — it is
  the same value for every field of every row. Yet the compiler cannot hoist it out of the
  procedure because `is_field_null` is called through a procedure call interface and the
  compiler sees it as a black box.

  Restructure `parse_field_flat` to inline the `is_field_null` logic (or use `#force_inline`)
  and hoist the `null_guard_len` branch above the field loop. This can be done by extracting
  two variants of `parse_field_flat`: `parse_field_flat_no_guard` (for the common case with
  `null_guard_len == 0`) and the current version as a fallback. The dispatch can be a single
  function pointer set at init time, similar to how `char_search_fn` is selected in
  `init_buffers_and_dec`.
- **Why:** For schemas without a null guard (the majority of deployments), every call to
  `is_field_null` performs a redundant load of `eng.config.null_guard_len` and a branch
  that is always not-taken. Across 110 columns × millions of rows this is ~110M predictable
  branches per million rows — misprediction is near-zero but the load is still there.
  Replacing with a compile-selected variant removes the load entirely.
- **Expected impact:** Low — branches are well-predicted; the gain is from removing
  pointer-chain loads. More significant if a future JIT-style optimization needs the code
  to be cold-path removable.
- **Effort:** S-M — add `parse_field_fn` pointer to `EngineInstance`, two variants of
  `parse_field_flat`, selected at `init_buffers_and_dec` time.
- **Risk:** Low — the two variants share all logic except the null-guard branch; a test
  that exercises both paths is sufficient.

---

### 11. Amortize `MemorySegment.asSlice` and `rb1DataSegment` recomputation in the IO loop

- **Layer:** FFI boundary / JVM side
- **What:** `FixateBackgroundReader.pushChunksToRingBuffer` (line 174) calls
  `rb1Addr.asSlice(rb1HeaderSize, rb1Capacity)` on every call to `pushChunksToRingBuffer`,
  which is itself called on every successful `stream.read()`. `MemorySegment.asSlice`
  creates a new `MemorySegment` view object with bounds checking, allocating a JVM object
  on the heap each time. Since `rb1HeaderSize` and `rb1Capacity` are constants for the
  lifetime of the reader, this segment can be computed once in the constructor and stored as
  `private val rb1DataSegment: MemorySegment`. The same applies to the `rb1HeaderSize` value
  which is computed via `Layouts.RingBuffer1HeaderLayout.byteSize()` on every call.
- **Why:** Each `stream.read()` call creates a short-lived `MemorySegment` object. At 4 MB
  IO buffer size, a 10 GB file requires ~2500 reads, so this is negligible in absolute
  terms. However, for small IO buffer sizes or frequent reads, GC pressure can accumulate.
  The fix also simplifies the hot IO path by pre-computing constants.
- **Expected impact:** Low on throughput; marginal GC pressure reduction. Primary benefit
  is code clarity.
- **Effort:** S — move `val rb1DataSegment` to a `private val` in the class constructor.
- **Risk:** Low.

---

### 12. Add `fixate_next_rows` return-code fast path for empty-file / immediate-EOF detection

- **Layer:** FFI boundary / JVM side
- **What:** When a file is empty or contains only headers that are skipped, `fixate_next_rows`
  returns 0 (EOF) on the first call. The `next()` loop in `FixatePartitionReader` handles
  this correctly (line 335: `return false`). However, `updateFileSystemBytesRead()` is
  called once per batch refill on line 327 — and for empty files this results in a metrics
  update call that reads and resets an atomic counter that is likely 0 or trivially small.
  More importantly, on the first call the Spark task still incurs: the full initialization
  path, the first `fixate_next_rows` downcall, and then the close path. For a directory
  of many small files where some are empty, this overhead accumulates.

  Add a native `fixate_is_eof` (or check `eof_signaled` via a simple `fixate_get_metrics`
  variant) that can be polled in Scala before entering the main loop. Alternatively, detect
  `file_size == 0` in `FixateBatch.planInputPartitions` and skip creating a partition for
  zero-length files. This avoids the entire native initialization for trivially-empty inputs.
- **Why:** Zero-length files trigger full native engine initialization, background thread
  spawn, and cleanup — for no rows emitted. At scale with many small files this is wasted
  work.
- **Expected impact:** Low in normal workloads; Med in pathological multi-small-file
  directories.
- **Effort:** S — add `if (status.getLen == 0) filter it out` in `resolveFileStatuses` in
  `FixateBatch.scala`.
- **Risk:** Low — gzip files are never truly 0-length (they have a header), so the check
  can use a small threshold (e.g., < 20 bytes) to catch empty-looking compressed files.

---

## Cross-cutting notes

**Priority ordering differs from the earlier review by design.** Items 1-3 above are
complementary to that review's top 3 (overlap decompress/parse, columnar output, splittable
input). In particular:

- **Item 1 (semaphore)** is a prerequisite for the earlier review's suggestion 1 (move
  inflate to background thread) — if inflate moves to the producer side, the producer needs
  a clean blocking mechanism when the decompressed output buffer is full, which is exactly
  what the space semaphore provides.

- **Items 2 and 4** are parse-level micro-opts that become more impactful after the larger
  macro changes reduce the decompression floor. If inflate is overlapped (earlier review #1)
  and the 48% JVM overhead is cut via columnar output (earlier review #2), the remaining
  parse work shrinks and these micro-opts represent larger fractions of what is left.

- **Item 3 (circular decompressed buffer)** removes a structural inefficiency that grows
  proportionally with `local_buf` size. The earlier review suggests increasing `local_buf`
  beyond 1 MB for decompression-bound workloads; without this fix, a larger `local_buf`
  increases the compaction copy cost proportionally.

**Do not optimize out-of-bottleneck.** The profiling data shows full-schema is parse-bound
and aggregate/few-column is decompression-bound. Items 5, 9, 10, 12 target the
decompression and EOF paths and will have limited throughput effect on parse-bound workloads.
Profile after landing items 1-3 before investing in 8-12.

**Build flags:** The Makefile uses `cmake -DCMAKE_BUILD_TYPE=Release` for zlib-ng but does
not pass `-DWITH_OPTIM=ON` or a native-arch target flag. zlib-ng auto-dispatches SIMD at
runtime, but building with `-DCMAKE_C_FLAGS="-march=native"` and confirming AVX2/VPCLMULQDQ
paths are compiled in could yield a small inflate speedup on supported CPUs.
