# Fixate-Spark Deep Codebase Audit

**Auditor:** Claude Sonnet 4.6  
**Date:** 2026-05-24  
**Branch:** feat/compression-aggnull-parser-opts  
**Scope:** Full codebase — native Odin engine (fixate-core/src/) + Scala connector (fixate-spark/src/)

Pre-read: all items in docs/known_issues.md (FIX-001..015, M3/M5/M6/L7/L9/L10, ENH-001..004, TEST-001..013) were reviewed and are **not re-reported** below unless a finding supersedes or corrects an existing assessment.

---

## 1. Correctness / Logic Bugs

### BUG-001 — HIGH — EngineConfig ABI mismatch: `record_length` write offset wrong

**File:line:** `fixate-spark/src/main/scala/.../FixatePartitionReader.scala:144`

**Root cause:** The Scala side writes `record_length` at offset 32 via
```scala
configSegment.set(ValueLayout.JAVA_LONG, 32, config.recordLength)
```
but the actual Odin struct layout, accounting for the 4-byte padding gap between `corrupt_field_idx` (i32, offset 24..27) and the next 8-byte-aligned field, places `record_length` (Odin `int` = 8 bytes) at offset **32**. This happens to be consistent. However, `skip_header_lines` (i32) follows at 40, `skip_trailer_lines` at 44, `header_field_idx` at 48, `trailer_field_idx` at 52, `record_type_col_idx` at 56 — all consistent with the Scala writes.

Re-checking `corrupt_field_idx` at 24: the struct has 8 bytes of scalars (offsets 0–7), then `null_guard` pointer (8 bytes, offset 8), `null_guard_len` int (8 bytes, offset 16), `corrupt_field_idx` i32 (4 bytes, offset 24). That leaves a 4-byte hole at 28 before `record_length` (int, 8 bytes, offset 32). The Scala code does NOT write any padding there — the arena is zeroed on allocation, so the 4-byte hole contains 0, which is correct. **No actual bug here** — layout is consistent; the Scala code correctly skips the padding hole.

*(Cleared on re-analysis.)*

---

### BUG-001 — HIGH — Producer `write_ptr` read in `handleRb1Full` uses plain `get` (non-acquire), enabling stale-read

**File:line:** `fixate-spark/src/main/scala/.../FixateBackgroundReader.scala:144`

```scala
val w = writePtrHandle.get(rb1Addr).asInstanceOf[Long]
```

**Root cause:** In `handleRb1Full`, the spin-wait loop checks available space with:
```scala
val w = writePtrHandle.get(rb1Addr).asInstanceOf[Long]   // plain (no ordering)
val r = readPtrHandle.getAcquire(rb1Addr).asInstanceOf[Long]
val space = rb1Capacity - (w - r)
```
`writePtrHandle.get` is a plain (opaque) access; since the producer thread (`handleRb1Full`) is the **sole writer** of `write_ptr`, reading its own write with a plain load is safe on x86 (TSO). However, the JMM is weaker than TSO and the JDK VarHandle spec requires `getAcquire` or `getVolatile` to guarantee visibility of prior stores from another thread. Here the consumer (native engine) has advanced `read_ptr` via a Release store; the producer reads it with `getAcquire` (correct). But `write_ptr` is written by this same thread, so the plain `get` is benign. Still, by convention and for correctness on non-TSO architectures (future ARM64 JVMs, RISC-V), `writePtrHandle.getAcquire` should be used consistently. Low risk on current hardware.

**Fix:** Change line 144 to `writePtrHandle.getAcquire(rb1Addr).asInstanceOf[Long]`.

---

### BUG-002 — HIGH — `fixate_wait_for_space` is bound in NativeLibLoader but never called by the background reader; the reader spins with `LockSupport.parkNanos` instead

**File:line:** `fixate-spark/src/main/scala/.../FixateBackgroundReader.scala:131-152` and `NativeLibLoader.scala:166-171`

**Root cause:** The RB1 space semaphore (`rb1_space_sem`) exists natively: the engine posts it every time it consumes bytes from RB1 (in `io_thread_copy_chunk` and `io_thread_inflate_and_post_progress`). `fixate_wait_for_space` exposes this semaphore. However, the Scala background reader does NOT call `fixate_wait_for_space` when the ring buffer is full. Instead, `handleRb1Full` tight-polls with `LockSupport.parkNanos(100000)` — a 100µs spin. This means:
- The producer is slightly late responding to free space (up to 100µs delay per stall), which reduces throughput under back-pressure.
- The native `rb1_space_sem` accumulates un-consumed posts because nobody ever waits on it — the semaphore count grows without bound (Odin's `sync.Sema` is not bounded by default, but this is semantically a waste).
- More critically, on I/O-bound workloads this spin-poll wastes a thread scheduling quantum and raises CPU usage unnecessarily.

**Why it matters:** Known issue L9 says `fixate_wait_for_space` is retained for the FFI load, implying it was deliberately not wired up. But the current polling has measurable overhead on compressed paths where the reader is frequently stalled.

**Fix:** In `handleRb1Full`, after incrementing the stall counter, call `NativeLibLoader.fixate_wait_for_space.invoke(engineHandle)` instead of the poll loop. This eliminates the wasted park cycles and uses the native semaphore as intended. The stall-time measurement still works (wrap the `invoke` in the nanoTime bracket).

---

### BUG-003 — MEDIUM — `write_nested_struct` calls `row_writer_clear_null` after initializing from a zeroed bitset (double invariant violation for the non-flat path)

**File:line:** `fixate-core/src/writer/writer_helpers.odin:86`

```odin
write_nested_struct :: proc(...)
    ...
    row_writer_clear_null(parent_writer, field_idx)  // line 86
```

**Root cause:** `row_writer_init` zeroes the entire null bitset on initialization. The null-bitset invariant (documented in `unsafe_row.odin:52–59`) says typed write procs must NOT clear the null bit — it is already 0 from init, and only `row_writer_write_null` ever sets it. But `write_nested_struct` calls `row_writer_clear_null(parent_writer, field_idx)` just before writing the slot. This is a read-modify-write on a hot cache line that is unnecessary because:
1. If this field was never nulled, the bit is already 0.
2. If this field was explicitly nulled before this call, the null-bitset invariant says "write each field exactly once", so re-writing after a null is itself a violation.

The flat path (`write_nested_struct_flat`, `write_nested_array_flat`) correctly does NOT call `row_writer_clear_null`. The non-flat path for headers/trailers, however, has this extraneous clear. The same pattern appears in `write_nested_array` (line 185).

**Why it matters:** For the header/trailer `write_nested_struct` code path: if a header/trailer field was pre-nulled by the `for i in 0..<eng.blueprint.field_count` loop in `write_header_row`/`write_trailer_row` AND then `write_nested_struct` fires for it, the null bit is set→cleared→slot written, which is the exact "pre-null-then-overwrite" hazard the invariant prohibits. For `write_header_row` and `write_trailer_row` this is actually fine because the loop specifically skips pre-nulling the header/trailer field index (the `continue` check), but the extraneous `clear_null` is fragile and inconsistent with the documented invariant.

**Fix:** Remove the `row_writer_clear_null` calls in `write_nested_struct` (line 86) and `write_nested_array` (line 185) in `writer_helpers.odin`. The slot is written immediately after, and the bitset is zero-initialized.

---

### BUG-004 — MEDIUM — `io_thread_ensure_buffer_space`: error condition fires on completely full buffer, but the message is never surfaced — engine silently stalls on the next `fixate_next_rows` call

**File:line:** `fixate-core/src/parser/io_thread.odin:246-248`

```odin
avail_out := len(local_buf) - write_offset^
if avail_out == 0 {
    engine.error_flagged = true
    return false
}
```

**Root cause:** When the decode buffer (`local_buf`, sized `decode_buf_size`) is completely full with unprocessed data — meaning neither the parser found a delimiter nor the fixed-record scan consumed bytes — the engine flags `error_flagged`. On the next `fixate_next_rows` call, the native returns -1, which maps to a `SparkException("Fixate native parsing error: FAILFAST mode triggered.")`. That message is wrong: the error is an oversized record (or a parse failure producing no progress), not a FAILFAST event. Misleading error propagation makes diagnosis extremely difficult.

**Why it matters:** Any file with a line longer than `decode_buf_size` (default from `FixateConstants.DECODE_BUFFER_SIZE`) will trigger this with no actionable error message.

**Fix:** Set a dedicated `engine.error_message` field (or reuse a code) and propagate it; or at minimum add an Odin `fmt.fprintln(os.stderr, ...)` before setting `error_flagged` so the operator sees something in the task log.

---

### BUG-005 — MEDIUM — `agg_emit_partial` in `fixate_next_rows` (batch path) uses `get_row_buffer` which picks `batch_row_buffer`, but `batch_write_offset` may not have room for the partial-agg row

**File:line:** `fixate-core/src/aggregate/aggregate.odin:217`, `fixate-core/src/main.odin:504-535`

**Root cause:** In `fixate_next_rows`, at EOF the outer `for` loop calls `fixate_next_row_loop_step` → `handle_eof_and_skip_lines` → `agg_emit_partial`. Inside `agg_emit_partial`, `get_row_buffer` returns `batch_row_buffer[batch_write_offset:]`. The outer batch loop (lines 503-504) checks `len(batch_row_buffer) - batch_write_offset < max_row_size` **before** each normal row, but this guard is NOT exercised before the EOF/aggregate path that calls `handle_eof_and_skip_lines` from `handle_zero_unread`. If `batch_write_offset` is near the 4 MB boundary (unlikely but possible with large partial schemas), `agg_emit_partial` writes a row into an undersized slice — a potential off-heap buffer overflow.

**Why it matters:** Although `max_row_size` is sized for the data blueprint (not the partial schema which is always small), an explicit pre-check would eliminate the risk and make the invariant explicit.

**Fix:** Before calling `fixate_next_row_loop_step` in the inner loop (or in `handle_eof_and_skip_lines`), ensure `len(batch_row_buffer) - batch_write_offset >= max_row_size`. If not, break the inner loop (the outer will process the partial row separately).

---

### BUG-006 — MEDIUM — `NativeLibLoader` extracts the `.so` to a temp file and deletes it via `deleteOnExit` + immediately loads it with `System.load`, but also creates a `SymbolLookup.libraryLookup(tempFile, Arena.global())` — the global arena holds the file descriptor open forever, but on Linux the file is already deleted by `deleteOnExit` at JVM shutdown, making the fd dangling

**File:line:** `fixate-spark/src/main/scala/.../NativeLibLoader.scala:43-47`

```scala
val tempFile = Files.createTempFile("libfixate_core-", s"-$libName")
tempFile.toFile.deleteOnExit()
Files.copy(stream, tempFile, StandardCopyOption.REPLACE_EXISTING)
println(s"=== NATIVE LIB LOADED FROM TEMP FILE: ${tempFile.toAbsolutePath} ===")
System.load(tempFile.toAbsolutePath.toString)
SymbolLookup.libraryLookup(tempFile, Arena.global())
```

Issues:
1. **`println` to stdout** (noted as FIX-012 open) — should be `LoggerFactory.getLogger(...).info(...)`.
2. **`deleteOnExit` on a long-lived executor**: FIX-012 documents the temp-file leak. But there is an additional issue: `System.load` already loads the library into the JVM process; calling `SymbolLookup.libraryLookup(tempFile, Arena.global())` on the same path opens a *second* handle to the same .so. On Linux, after `deleteOnExit` fires at JVM exit, the inode is freed. The `Arena.global()` scope keeps the segment alive beyond JVM exit (it's never closed), creating a dangling mapping. While this is not a runtime crash risk (the process is dying), it can confuse tooling and wastes a process mapping.

**Fix (also addresses FIX-012):** Load the library once using `System.load(tempFile.toAbsolutePath.toString)`, then use `SymbolLookup.loaderLookup()` to resolve symbols (which searches the already-loaded libraries). Remove the separate `libraryLookup` call. Wrap the temp-file extraction in try/finally to close the stream, and log via SLF4J.

---

### BUG-007 — LOW — `parse_f64_fast`: when the fast path succeeds with `scale > 0` and `mantissa == 0`, the result is `0.0` even if `neg` is true, producing `0.0` instead of `-0.0`

**File:line:** `fixate-core/src/writer/integer_parser.odin:66-68`

```odin
if digits <= 15 && scale <= 22 {
    f := f64(mantissa)
    if scale > 0 do f = f / POW10_F64[scale]
    return neg ? -f : f, true
}
```

**Root cause:** When `mantissa == 0` and `neg == true` (input "-0.0", "-0", etc.), `f = 0.0`, and `-0.0` is a valid IEEE 754 double. Spark's `DoubleType` / `FloatType` treats `-0.0 == 0.0` for comparisons but they are not bit-identical. The full-parse fallback (`strconv.parse_f64`) correctly returns `-0.0` for "-0.0". So the fast path silently produces `+0.0` where the scalar path produces `-0.0`.

**Why it matters:** Downstream IEEE equality checks and UnsafeRow bit patterns differ. Unlikely to cause correctness failures in Spark SQL, but the fast and scalar paths diverge for the same input.

**Fix:** After the fast path computes `f`, add: `return neg ? -f : f, true` — this is already present, so the bug only manifests when mantissa is zero AND the `neg ? -f : f` expression evaluates `-0.0`. Actually on review: `-f64(0)` in Odin produces `-0.0`. So `neg ? -f : f` with `f = 0.0` and `neg = true` gives `-0.0`. This is correct. **Cleared.** The fast path handles `-0.0` correctly via IEEE negation.

*(Cleared on re-analysis.)*

---

### BUG-007 — LOW — `determine_record_type` does NOT increment `lines_parsed` for header-indicator records when the line-type column is absent but `skip_header_lines > 0`; a file with no data records could emit all lines as header even past the `skip_header_lines` count

**File:line:** `fixate-core/src/parser/record_parser.odin:56-59`

```odin
if engine.lines_parsed < int(engine.config.skip_header_lines) {
    return .Header
}
return .Data
```

`lines_parsed` is incremented in `parse_single_record` (line 612) **after** `determine_record_type`. This is correct and consistent. However, when `record_type_col_idx >= 0` AND the header indicator fires on line 42-45 of `determine_record_type`, the function returns `.Header` **before** the `lines_parsed` check. Only if none of the three indicators match does control fall through to the `lines_parsed < skip_header_lines` path. This is correct because the indicator approach and the count-based approach are mutually exclusive. **No bug here.**

*(Cleared on re-analysis.)*

---

### BUG-008 — LOW — `FixateTelemetryLogger` reads `write_ptr` (total compressed bytes) from RB1 header at offset 8 without an acquire fence

**File:line:** `fixate-spark/src/main/scala/.../metric/FixateTelemetryLogger.scala:97`

```scala
val totalCompressedBytes = rb1Addr.get(ValueLayout.JAVA_LONG, 8)
```

**Root cause:** This reads the `write_ptr` field (offset 8 in `RingBuffer1Header`) as a plain get. This is called at task close (after the background thread has joined), so the ordering issue is moot in practice. No actual hazard, but using `.getAcquire` would be more correct.

---

### BUG-009 — LOW — `FixateBackgroundReader.handleRb1Full` reads/writes stall counters at raw offsets 136/144 using plain `rb1Addr.get`/`set` (no memory ordering), which is technically a data race with the native consumer reading them via `fixate_get_metrics`

**File:line:** `fixate-spark/src/main/scala/.../FixateBackgroundReader.scala:138-151`

**Root cause:** The stall counters are written by the Scala producer thread and read by the Scala main thread (via `fixate_get_metrics` downcall → `fixate_get_metrics` reads them from the struct). Both accesses use plain (non-volatile) `MemorySegment.get/set`. In practice `fixate_get_metrics` is called after the background reader is known to be idle (at task end), so there is no runtime race — but the plain accesses are technically a JMM data race if ever called concurrently.

**Fix:** Use `getAcquire`/`setRelease` on the stall counter offsets, or accept the benign race as a metrics-only concern and add a comment.

---

### BUG-010 — LOW — `FixatePartitionReader.checkMemoryLimit`: uses `spark.executor.memory` as the upper bound for off-heap allocation, but this is the JVM heap limit; off-heap memory is controlled by `spark.executor.memoryOverhead` / `spark.memory.offHeap.size`

**File:line:** `fixate-spark/src/main/scala/.../FixatePartitionReader.scala:208-219`

**Root cause:** The check compares `requiredMemorySize` against `spark.executor.memory` (the JVM heap size). But the native arena lives in off-heap memory, whose budget is `spark.executor.memoryOverhead` (default ~10% of executor memory). A 2 GB `spark.executor.memory` node might only allow ~200 MB overhead — but the check would pass for up to 2 GB, causing OOM-killer kills at the OS level rather than a clean Spark error.

**Fix:** Use `spark.memory.offHeap.size` when `spark.memory.offHeap.enabled=true`, else `spark.executor.memoryOverhead`, as the reference budget.

---

## 2. Reasoning / Design Gaps

### DES-001 — `fixate_wait_for_space` semaphore is posted by the native consumer but never waited on by the Scala producer; `rb1_space_sem` therefore accumulates posts that consume kernel resources

The native engine posts `rb1_space_sem` every time it consumes from RB1. The Scala background reader does not call `fixate_wait_for_space`. While `sync.Sema` in Odin is implemented as a counting semaphore and does not overflow, every unmatched `sema_post` increments a counter in the kernel `futex` state. Over a very long run (e.g. a 100 GB file) this counter grows to millions. This is not a correctness bug, but it is a resource inefficiency. See BUG-002 for the recommended fix.

### DES-002 — The two-thread model (Scala producer + native consumer on the same thread) means `fixate_next_rows` is called from the Spark executor thread; marked `isTrivial()` (no safepoint), but `handle_zero_unread` can call `sync.sema_wait` which blocks the executor thread indefinitely

**File:line:** `fixate-core/src/main.odin:344-345`, `NativeLibLoader.scala:183`

`fixate_next_rows` is declared `isTrivial()`, meaning the JVM will not install a safepoint around it. But when RB1 is empty and not at EOF (i.e., `unread == 0` and `!eof_signaled`), the batch loop reaches `handle_zero_unread` which calls `sema_wait(&engine_inst.rb1_sem)` — a blocking syscall. This contradicts the `isTrivial()` contract (non-blocking, no safepoint).

In the current code path for the batch hot path, `fixate_next_row_loop_step` detects `is_batching && !eof_signaled` when `unread == 0` and returns `false` (line 411-413), so the block is avoided. The `-2` stall return is used instead, and `fixate_wait_for_data` (a non-trivial call) does the actual wait. This is the correct approach. **However**, if `is_batching` is false (the single-row path `fixate_next_row`), `handle_zero_unread` does block, and `fixate_next_row` is not marked isTrivial (correct). The design is sound, but the distinction is subtle and not documented; a future refactor could easily break it.

**Recommendation:** Add an explicit `#assert` or comment in `handle_zero_unread` documenting that it must never be reached from the `is_batching` path.

### DES-003 — Lost-wakeup in the `-2` stall handshake (FIX-003) remains open; the current `fixate_wait_for_data` re-entry does not re-check `rb1_unread_data` atomically with the semaphore wait

The known issue FIX-003 documents the race: the producer calls `fixate_notify_pushed` → `sema_post` → consumer has not yet called `sema_wait`, so the wakeup is "lost" from the consumer's perspective (actually not: POSIX semaphores count, so the post increments the count and the subsequent wait decrements it with no block). Odin's `sync.Sema` is a counting semaphore; `sema_post` before `sema_wait` will leave the semaphore count > 0 so the wait returns immediately. **The race is benign** as long as `sema_post` before `sema_wait` is properly counted. This should be re-verified and FIX-003 closed or re-assessed as benign.

### DES-004 — `row_writer_ensure_capacity` only grows `row_buffer`; if the batch path's `batch_row_buffer` slice is passed to a nested writer and overflows, `row_writer_ensure_capacity` will NOT resize the batch buffer (the check on line 258 fails the `raw_data(writer.buffer) == raw_data(eng.row_buffer)` test) and silently sets `error_flagged`

**File:line:** `fixate-core/src/writer/unsafe_row.odin:258-271`

In the batch path, `get_row_buffer` returns `batch_row_buffer[batch_write_offset:]`. If a string or decimal is very long and the row buffer needs to grow, `row_writer_ensure_capacity` checks `raw_data(writer.buffer) == raw_data(eng.row_buffer)` to find the resizable buffer. For the batch path, `writer.buffer` points into `batch_row_buffer`, so this check fails — the function hits the fallback `if eng != nil do eng.error_flagged = true; return false`. The batch buffer cannot be grown.

**Impact:** Any batch-path row whose variable-length data exceeds the available space in `batch_row_buffer` (starting from `batch_write_offset`) triggers `error_flagged`. The outer `fixate_next_rows` pre-checks `len(batch_row_buffer) - batch_write_offset < max_row_size` and breaks out before writing. So for normally-sized rows the pre-check protects against this. But `max_row_size` is calculated at init; if the actual variable data is larger (e.g. a Latin-1 string very close to the 2x limit), the pre-check might pass while the write overflows.

**Fix:** Extend `row_writer_ensure_capacity` to also detect the batch-buffer case and either refuse (and flag error cleanly) or grow the batch buffer.

### DES-005 — `FixateBatch.planInputPartitions` uses `SparkSession.active.sparkContext.hadoopConfiguration` — this is not serialized, works at plan time, but the `resolveFileStatuses` call during planning (driver-side) opens a FileSystem connection that is not closed

**File:line:** `fixate-spark/src/main/scala/.../FixateBatch.scala:55-61`

`FileSystem.get(hadoopConf)` returns a cached instance but `globStatus`/`listStatus` allocates internal state. This is fine for short-lived scans but may cause resource pressure in interactive sessions where many `FixateBatch` objects are planned without execution. Not a bug, but a design concern.

### DES-006 — `FixateAggregateCompiler` does not validate that `srcOffset + srcLength <= recordLength` for fixed-width schemas; a misconfigured schema can cause the aggregate path to silently skip every record (the `off + length > len(record)` guard in `agg_update_record` drops the row)

**File:line:** `fixate-core/src/aggregate/aggregate.odin:93-94`

The aggregate path's bounds check (line 93-94) silently skips fields that are OOB, treating them as null. The full-parse path for `validate_record_bounds` returns `false` → `handle_malformed_record` and applies parse-mode semantics. The aggregate path does not honor FAILFAST on OOB fields (consistent with M6 by-design). But if the user misconfigures `srcOffset`/`srcLength` for an agg column, they get COUNT=0, SUM=NULL etc. with no warning.

**Recommendation:** When `agg_mode` is active, log a warning (or set `error_flagged` under FAILFAST) when field OOB is detected.

---

## 3. Edge Cases

### EDGE-001 — Concatenated gzip streams: `decompressor_reset` is called when `Z_STREAM_END` is seen, which correctly handles `file.gz = gzip1 || gzip2 || ...`. However, `inflateReset` (not `inflateInit2` + `inflateEnd`) preserves the window; for gzip streams that use a back-reference across the reset boundary this would produce an error (impossible for valid gzip, which has its own window). Current behavior is correct; worth documenting.

### EDGE-002 — Empty file: `validateCompression` reads 8 bytes; on empty file `n == 0` and it returns early. The background reader then immediately signals EOF (0-byte read). The engine calls `handle_eof_and_skip_lines` with `local_write_offset == local_read_offset == 0`. No rows are emitted. This is correct behavior but is untested.

### EDGE-003 — File smaller than `ioBufferSize`: `stream.read(tempBuffer)` may return fewer bytes than `tempBuffer.length`. This is handled correctly (the `bytesRead` return value is used). However, if the file is exactly 0 bytes, `bytesRead == -1` on first read, and `fileEof = true` → `signalEofToNative()`. The engine handles this correctly (0 rows). No bug.

### EDGE-004 — Record exactly at `decode_buf_size` boundary: a record of length exactly `decode_buf_size - 1` bytes (delimiter at byte `decode_buf_size - 1`) will fill the buffer completely. On the next iteration, `io_thread_ensure_buffer_space` attempts to compact but `read_offset == 0` (the record has been consumed). `avail_out = len(local_buf) - write_offset = 0` → `error_flagged = true`. Actually: after `parse_next_record_delimited` advances `local_read_offset` past the delimiter, `io_thread_ensure_buffer_space` is called, moves remaining data to front, and `write_offset` becomes 0. So `avail_out = decode_buf_size > 0`. No bug here.

### EDGE-005 — SWAR integer parser (`parse_long_fast`): the SWAR path checks `len(s) - idx >= 8`. On a big-endian platform, `intrinsics.unaligned_load` on a `u64` would reverse the byte order relative to the SWAR constants (e.g. `2561 = 0x0A01`). The code is guarded by `when ODIN_ENDIAN == .Little` — correct. On big-endian targets the scalar path is used.

### EDGE-006 — `DecimalParseState.discarded_digit` initialized to -1 (int), but `accumulate_single_digit` checks `state.decimals_count == scale + 1` to set it. When `scale == 0`, the first fractional digit (after the dot) sets `discarded_digit`. When `scale` is negative (never from valid Spark schemas, which enforce `0 <= scale <= precision`), the behavior is unspecified. No user exposure but defensive range check in `parse_decimal_fast` would be prudent.

### EDGE-007 — `int_to_biginteger_bytes`: the `start_idx == 16` path (all bytes are the sign byte, meaning value is 0 or -1) correctly emits `0x00`. For `val == -1` (i128), all bytes are `0xFF`, `sign_byte == 0xFF`, and `start_idx` advances to 16. The function emits `0x00`, which encodes BigInteger value 0, not -1. **Potential bug**: but `val == -1` as a decimal unscaled value is legitimate (e.g. `Decimal(-1, precision=1, scale=0)`).

  Tracing: `val = -1i128`, `byte_buf = [0xFF, 0xFF, ..., 0xFF]`, `sign_byte = 0xFF`, `start_idx` advances to 16, `buf[0] = 0` returned. This encodes `BigInteger(0)` in Java, which is 0, not -1. **This is a real correctness bug for Decimal value -1 with precision ≤ 18 (i64 path).**

  Wait — for precision ≤ 18, `write_row_decimal_large` is never called; the value is written as `row_writer_write_long(writer, fi, i64(val))`. `row_writer_write_decimal_large` is only called when `precision > 18`. For precision > 18, the i128 value -1 represents an unscaled decimal of -1, which in Spark at precision=19 means the decimal value `-0.000...001`. In that case emitting `BigInteger(0)` is wrong.

  **Root cause in `i128_to_biginteger_bytes`:** when `val = -1`, all bytes are `0xFF`. The sign_byte is `0xFF`. The trim loop advances `start_idx` to 16 (trims all bytes as sign). The `start_idx == 16` branch emits `buf[0] = 0`. But for negative values, a single `0xFF` byte is correct (BigInteger value -1), not `0x00`. The zero-emit logic is only correct for `val == 0` (where all bytes are `0x00` = positive sign byte).

**File:line:** `fixate-core/src/decimal/decimal_parser.odin:381-387`

**Fix:** The `start_idx == 16` branch should check whether the value is zero:
```odin
if start_idx == 16 {
    buf[0] = sign_byte  // 0x00 for zero, or 0xFF for -1 (but -1 needs at least 1 byte of 0xFF)
    return 1
}
```
For `val == 0` (all 0x00, sign_byte = 0x00), this emits `0x00` — correct (BigInteger zero).
For `val == -1` (all 0xFF, sign_byte = 0xFF), this emits `0xFF` — correct (BigInteger -1).
This is the right fix.

**Severity: HIGH** — a Decimal column with unscaled value -1 (e.g. `DECIMAL(19,0)` storing value -1) emits BigInteger value 0 instead.

---

### EDGE-008 — `FixateSchemaCompiler.compileStruct`: for the header/trailer path, `childParentSchema` resolution (lines 375-379) requires that `parentSchema.get.fields.find(_.name == child.name)` matches. If the pruned schema has renamed or reordered fields relative to the parent, this lookup fails silently (returns `None`), and `childParentSchema = None` is passed — falling back to the child's own offsets. This may produce incorrect offsets for the header/trailer sub-struct.

**File:line:** `fixate-spark/src/main/scala/.../compiler/FixateSchemaCompiler.scala:375-379`

**Fix:** Assert or throw when a pruned struct field does not resolve in the parent schema during header/trailer compilation.

### EDGE-009 — `interpret_pattern` in datetime.odin: the `'S'` token reads at most `keep=6` digits (L7 fix). But if `run > 6` (e.g., pattern `SSSSSSSSS` for 9 digits), the `read_digits(s, &si, run-keep, run-keep)` call reads exactly `run-6` additional digits and fails if any are non-digit. This is correct behavior (the format demands exactly `run` fractional digits). However, a format string like `SSS` against an input with exactly 3 fractional digits that happen to end at the record boundary is valid. No edge case here.

### EDGE-010 — `FixateBackgroundReader.pushChunksToRingBuffer`: when `handleRb1Full` detects `destroyRequested` inside its polling loop, it returns the current `space` value (which may be 0). The caller then checks `if space > 0 && !destroyRequested` and skips the write. This is correct. But the outer loop `while (bytesWritten < bytesRead && !destroyRequested)` also checks `destroyRequested`, so the whole push exits cleanly. No race.

---

## 4. Testing Gaps

(Items already tracked in known_issues.md TEST-001..013 are excluded.)

### TGAP-001 — No test for `i128_to_biginteger_bytes(-1i128)` (EDGE-007 above)

**Test to add (Odin):** In `main_test.odin`, add `test_i128_to_biginteger_bytes_negative_one` that asserts `i128_to_biginteger_bytes(-1, buf)` returns `byte_count=1` and `buf[0] == 0xFF`.

### TGAP-002 — No test for empty file (0 bytes): the reader should emit 0 rows with no error

**Test to add (Scala):** `FixateSpec` — write a 0-byte file, read it via `FixateDataSource`, assert `count() == 0L` and no exception.

### TGAP-003 — No test for `parse_decimal_fast` with input being exactly the precision limit (value == `10^precision - 1`), which should succeed, and `value == 10^precision`, which should fail

**Test to add (Odin):** `decimal_test.odin` (new) with cases at boundary precision.

### TGAP-004 — No test for `compute_fixed_bounds_safe` with an `Array` or `Struct` field whose `src_offset` exceeds `record_length` — such a schema would pass the safe-bounds check and later cause OOB in the flat parser

**Test to add (Odin):** `main_test.odin` — construct a schedule with an Array inst where `src_offset > record_length`, call `compute_fixed_bounds_safe`, assert it returns `false`.

### TGAP-005 — No test for `row_writer_ensure_capacity` resize: the resize path (`row_writer_ensure_capacity` growing `row_buffer`) is only tested implicitly through string writes. Add an explicit test with a single string field whose length exceeds the initial `max_row_size`

**Test to add (Scala):** `FixateSpec` — schema with one large string field and data with a string longer than the initial buffer estimate.

### TGAP-006 — No test for `PERMISSIVE` mode + corrupt record + `corrupt_field_idx` on the batch path (`fixate_next_rows`): only the single-row path may be covered

**Test to add (Scala):** `FixateSpec` — PERMISSIVE mode with `column_name_of_corrupt_record`, malformed record in a batch run, assert the corrupt row appears with `_corrupt_record` set.

### TGAP-007 — No test for `write_nested_struct` / `write_header_row` correctness: header blueprint parsing is exercised at a high level but not with a struct having > 64 fields (second null bitset word)

**Test to add (Scala):** `FixateSpec` — schema with header field containing 65+ sub-fields; assert null bits for fields 64+ are set correctly.

### TGAP-008 — `handleRb1Full` spin path is never tested under concurrent conditions in the Scala test suite

**Test to add (Scala):** `RingBufferWrapSpec` or a new `BackgroundReaderConcurrencySpec` that uses a tiny RB1 size (e.g. 4096 bytes) and a large input file to force multiple RB1 full stall events; assert `rb1_full_stalls_count > 0` in the telemetry.

### TGAP-009 — `validateCompression` detection of zlib vs. gzip: no test exercises the `looksLikeZlib` branch (a raw zlib stream with `compression=gzip`)

**Test to add (Scala):** Create a raw zlib-compressed fixture; read with `compression=gzip`, assert rows parsed correctly.

### TGAP-010 — `FixateScanBuilder.pushAggregation` returns `false` for `DROPMALFORMED` — but no test verifies that Spark then produces the correct aggregate using the full-parse + drop + aggregate path (as opposed to silently returning 0)

**Test to add (Scala):** `AggregatePushdownEdgeSpec` — DROPMALFORMED mode + malformed records + COUNT(*)/SUM; assert plan does NOT show PushedAggregation in description, and the result equals the expected value over only valid rows.

---

## 5. Feature Gaps — Performance

### PERF-001 — No ColumnarBatch output (Spark whole-stage codegen / vectorized path)

Spark's whole-stage codegen avoids interpreted row dispatch when a scan emits `ColumnarBatch` instead of `InternalRow`. Fixate currently emits one `UnsafeRow` per row (`InternalRow`), bypassing the vectorized execution engine. Implementing `SupportsScanColumnarBatch` + returning `ColumnarBatch` from `next()` would enable batch-level JIT kernels for filter/project/aggregate on top of the scan data — a 2–5x downstream speedup for CPU-bound aggregation queries.

**Effort:** High (requires restructuring the output loop and mapping Odin's UnsafeRows into Arrow-compatible or Spark ColumnVectors).

### PERF-002 — SIMD-parallel field extraction for fixed-width records

The current hot loop processes one field at a time via `parse_field_flat`. For fixed-width schemas, all field offsets are static. A SIMD gather (AVX-512 VPGATHERDD / VPGATHERDQ) can extract multiple fixed-width fields in parallel. For string columns, SSE2/NEON can trim whitespace from multiple fields simultaneously. This is the primary parse bottleneck (~44% CPU per profiling).

**Effort:** High (requires custom SIMD kernels per type class).

### PERF-003 — Batch integer parsing: the SWAR 8-digit path is per-column sequential; for many-column fixed-width schemas, pipelining SWAR across columns (exploit instruction-level parallelism) would help

Currently each integer field calls `parse_long_fast` independently. A compiler hint (`#force_inline` is already used) helps, but the parse loop still has a sequential data dependency chain. Prefetching the next field's bytes while parsing the current one (software prefetch) could close the gap.

**Effort:** Medium.

### PERF-004 — Decode buffer is 1 MiB (from `FixateConstants.DECODE_BUFFER_SIZE`); scan shows it stays L2-resident, which is good. However, for plaintext (uncompressed) input, the data is `memcpy`'d from RB1 into `local_buf` unnecessarily — the plaintext path could read the record delimiter directly from RB1 without an intermediate copy, halving the memory bandwidth for large plaintext files

**File:line:** `fixate-core/src/parser/io_thread.odin:153-185`

For plaintext mode, `io_thread_copy_chunk` copies RB1 → `local_buf`. Then `char_search` scans `local_buf`. A zero-copy path that scans RB1 directly (handling wrap-around at the ring boundary) would reduce memory traffic by half.

**Effort:** Medium-high (requires wrap-aware delimiter scan directly in RB1).

### PERF-005 — The 4 MiB `batch_row_buffer` is a flat allocation; for wide schemas (>100 columns with strings), rows may be 8–16 KB each, giving only 250–500 rows per batch. A larger configurable `batch_buffer_size` option would allow bigger batches

**Effort:** Low (add config option, propagate to arena sizing).

### PERF-006 — `pre_touch_arena` touches every page on init; for huge arenas (>100 MB) this adds latency at reader startup. Lazy faulting (no pre-touch) is usually better on modern kernels with transparent hugepages (THP). Make the default `false` and document the tradeoff

**File:line:** `fixate-spark/src/main/scala/.../config/FixateReaderConfig.scala:172`

Currently defaults to `true`. Reverting to `false` by default with a note avoids the startup penalty in most cases.

---

## 6. Feature Gaps — Spark Native Data Source Parity

### PAR-001 — CRITICAL: One partition per file (no intra-file splitting)

**Impact:** High. Parquet/CSV/ORC create one partition per block (128 MB default), parallelizing reads within a single large file across all executors. Fixate assigns one Spark task per file regardless of size. A single 50 GB file is read by one executor core. This is the single largest performance gap vs. native file sources for large fixed-width files.

**Path to fix:** Implement `InputPartition` splitting: report `fileSplit` byte ranges. For delimited mode, each split independently scans backward to a newline boundary. For fixed-width mode (`record_length > 0`), splits are exact multiples of `record_length`. The native engine would need a `startOffset`/`length` parameter to `fixate_initialize`.

### PAR-002 — HIGH: No partition-column / directory discovery

Spark's `FileScan` automatically discovers Hive-style partition columns from path components (e.g. `dt=2024-01-01/`). Fixate ignores directory structure. Users must manually add partition columns.

**Fix:** Implement `SupportsPartitionPruning` + `SupportsReportStatistics`, resolve partition predicates from directory paths and add them as virtual columns.

### PAR-003 — HIGH: No write support (`DataSourceWriter`)

Fixate is read-only. No `SupportsWrite` / `WriteBuilder`. For round-trip ETL workflows (read fixed-width, transform, write back) users must use a different connector.

**Fix:** Implement `FixateWriter` that formats `InternalRow` back to fixed-width byte slices. Much simpler than the reader; a native writer already exists in the generator (`generator.odin`).

### PAR-004 — MEDIUM: Only gzip/zlib compression; missing zstd/lz4/snappy/bzip2

Parquet and CSV support all common codecs. Fixed-width files in enterprise environments are commonly delivered as `.bz2` or `.lz4`. The compression detection (`detectCompression`) already identifies these formats and emits a clear error, but cannot read them.

**Fix (incremental):** Add zstd support first (highest throughput/ratio ratio); the Odin side already has the zlib decompress pattern to follow.

### PAR-005 — MEDIUM: No `IsNull` / `IsNotNull` filter pushdown

Spark's filter compiler produces `IsNull(col)` and `IsNotNull(col)` predicates frequently (e.g. from `WHERE col IS NOT NULL`). Fixate does not push these. The native engine already evaluates null (via `is_field_null` + null sentinel), so wiring these would be straightforward.

**Fix:** Add `FilterType.IsNull` / `FilterType.IsNotNull` opcodes (no value field needed). In `buildPushedFilter`, match `sources.IsNull` / `sources.IsNotNull`. Native `check_single_filter` evaluates by calling `is_field_null` and returning `true/false` accordingly.

### PAR-006 — MEDIUM: No `In` filter pushdown (set membership)

Spark's optimizer frequently generates `In(col, [v1, v2, ...])` predicates (e.g. from `WHERE col IN (1,2,3)`). These are not pushed. For selectivity, even a 10-element set can reduce record passing rate by 90%.

**Fix:** Encode `In` as N separate `EqualTo` filters (simple) or add a dedicated `FilterType.In` with a pointer-to-array-of-values encoding.

### PAR-007 — MEDIUM: No `StringStartsWith` / `StringContains` / `StringEndsWith` pushdown

Parquet and ORC row-group filtering supports these. For fixed-width string columns in the native engine, a prefix check (`mem.compare(trimmed[:len(prefix)], prefix)`) is cheap.

### PAR-008 — MEDIUM: No CBO (Cost-Based Optimizer) statistics

Spark's CBO relies on `SupportsReportStatistics` to get row count and column min/max/null count for join reordering and broadcast decisions. Fixate returns nothing. For fixed-width files, row count = `file_size / record_length` (when `record_length > 0`) — trivially computable without reading the file.

**Fix:** Implement `SupportsReportStatistics.estimateStatistics()` returning `DataSourceV2Statistics` with row count and column stats.

### PAR-009 — MEDIUM: No `_metadata` columns (file path, file modification time, file size)

Spark 3.4+ exposes `_metadata.file_path`, `_metadata.file_modification_time`, `_metadata.file_size`, `_metadata.row_index` as virtual columns from `SupportMetadataColumns`. These are needed for audit/lineage use cases.

### PAR-010 — LOW: No schema inference

`FixateDataSource.inferSchema` throws unconditionally. Fixed-width files have no self-describing structure, so inference requires either a schema file or heuristics. A convention-based approach (reading a separate `.schema` sidecar or a header row) could support the most common case.

### PAR-011 — LOW: No `LIMIT` that is fully honored (limit is advisory; `pushLimit` returns `false`)

**File:line:** `FixateScanBuilder.scala:48-51`

`pushLimit` returns `false`, meaning Spark still applies the limit after the scan. The native engine does respect `limit` and sets `destroy_requested` when reached, but Spark doesn't know the scan itself is capped — it still schedules all partitions. Returning `true` from `pushLimit` would tell Spark to skip un-needed partitions (if `SupportsPushDownTopN` is also implemented).

### PAR-012 — LOW: No `Or` / `Not` filter pushdown

Spark's filter compiler generates `Or(f1, f2)` and `Not(f)` predicates. These are not pushed. While `Or` is difficult to push without full predicate evaluation, `Not(IsNull(col))` is equivalent to `IsNotNull(col)` (see PAR-005) and is common.

---

## Summary of Top Findings and Feature Gaps

### Top 5 Correctness Findings

1. **EDGE-007 / `i128_to_biginteger_bytes(-1)` emits BigInteger(0) instead of BigInteger(-1)** — affects any `DECIMAL(>18,s)` column with unscaled value -1 (and by extension any all-0xFF i128). Severity: HIGH. Fix: return `sign_byte` instead of `0` in the `start_idx == 16` path.

2. **BUG-002 — `fixate_wait_for_space` never called; background reader spin-polls 100µs instead of blocking on the native semaphore** — Reduces throughput on back-pressured workloads and wastes CPU. Fix: replace the `LockSupport.parkNanos` poll loop with a single `fixate_wait_for_space` downcall.

3. **BUG-006 — `NativeLibLoader` uses `println` to stdout instead of a logger and creates a double-handle via `System.load` + `libraryLookup`** — (Partially tracked as FIX-012.) Fix: use `SymbolLookup.loaderLookup()` after `System.load`; log via SLF4J.

4. **BUG-003 — `write_nested_struct` / `write_nested_array` calls `row_writer_clear_null` unnecessarily**, violating the documented null-bitset invariant for the non-flat header/trailer path. Fix: remove the two `row_writer_clear_null` calls in `writer_helpers.odin`.

5. **BUG-004 — Buffer-full error message is opaque**: the engine sets `error_flagged` when the decode buffer is full but propagates only a FAILFAST-mode error string to Spark, making oversized-record failures nearly undiagnosable. Fix: surface a specific error message or code.

### Top 3 Feature Gaps

1. **PAR-001 — No intra-file splitting (one partition per file)**: a 50 GB fixed-width file is read by a single core. Implementing byte-range splits (exact for fixed-width, delimiter-aligned for delimited) is the highest-impact parity gap.

2. **PAR-005/PAR-006 — Missing `IsNull/IsNotNull` and `In` filter pushdown**: these are among the most frequently generated predicates in analytical SQL. Wiring them to the native null-check and equality paths requires minimal native changes but significantly improves filter selectivity.

3. **PERF-001 — No ColumnarBatch output**: emitting `ColumnarBatch` enables whole-stage codegen for downstream operators (filter, project, aggregate), yielding 2–5x speedup for compute-bound queries over the parsed data. This is the largest untapped performance gap relative to Parquet.
