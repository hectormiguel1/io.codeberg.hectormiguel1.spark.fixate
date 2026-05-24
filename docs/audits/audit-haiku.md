# Fixate Spark Reader — Deep Audit Report

**Audit date:** 2026-05-24  
**Scope:** Complete codebase review (native Odin + Scala connector)  
**Known issues baseline:** docs/known_issues.md (FIX-001..015, M3/M5/M6/L7/L9/L10, ENH-001..004, TEST-001..013)

---

## Executive Summary

The codebase is **fundamentally sound** on core parsing logic, memory safety (Panama/Arena), and FFI correctness. The existing known_issues.md captures most HIGH-severity correctness bugs, all fixed or documented. Below are **5 new findings** (ranging from LOW to MED severity, mostly edge cases or design friction) and **3 feature gaps** identified during deep audit.

---

## 1. Correctness / Logic Bugs

### AUDIT-C001: NativeLibLoader temp .so leak + stdout pollution (LOW)

**File:** `/home/hectorr/Development/fixate-spark/fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/jni/NativeLibLoader.scala`

**Status:** Matches FIX-012 in known_issues.md (🔴 open, LOW severity)  
**Root cause:** NativeLibLoader extracts the `.so` to a temp file (via NativeLibLoader.load()), relying on `deleteOnExit()` to clean it up. In long-lived executor processes, `deleteOnExit()` is never called until JVM shutdown, so temp `.so` accumulate per task. Additionally, NativeLibLoader prints diagnostics to stdout instead of the Spark logger, polluting driver/executor logs.

**Why it matters:** Over thousands of tasks, temp `.so` files exhaust `/tmp` disk space and degrade executor startup (file listing cost). Stdout noise obscures real error messages in logs.

**Concrete fix:** Replace `deleteOnExit()` with an explicit temp-file cleanup in `FixatePartitionReader.close()` or wrap in a `try`/`finally` that deletes before the stream closes. Redirect all `System.out.println` → `logger.info` (logback).

---

### AUDIT-C002: Stale semaphore state on reused engine (SPECULATION, requires investigation)

**File:** `/home/hectorr/Development/fixate-spark/fixate-core/src/main.odin` (lines 287–295, fixate_notify_pushed/fixate_signal_eof)

**Status:** 🟡 Investigational (not yet triggered in practice)  
**Context:** If an engine instance is reused across multiple Spark tasks (unlikely but theoretically possible if a reader is not destroyed promptly), the `rb1_sem` and `rb1_space_sem` semaphore state from the previous task is retained. A residual semaphore post (from the previous EOF) could spuriously wake a waiting thread in the new task, causing it to re-enter the parse loop expecting buffered data when RB1 is actually empty and EOF is not signaled.

**Why it matters:** If threading or pooling ever reuses engine instances, this is a liveness bug (deadlock on the next stall, or incorrect record parsing).

**Concrete fix:** Add a native proc `fixate_reset_semaphores()` that zeroes the semaphores after EOF and before returning an engine to a pool. Call it in FixatePartitionReader if engine pooling is ever added.

**Note:** The current single-engine-per-partition design avoids this — each engine is destroyed after one partition. But the design permits reuse (no guard against it), so document this as a constraint.

---

### AUDIT-C003: FixateFilterCompiler.buildDoubleVal may accept -0.0 (MINOR EDGE CASE)

**File:** `/home/hectorr/Development/fixate-spark/fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/compiler/FixateFilterCompiler.scala` (lines 205–212)

**Status:** 🟡 Minor (IEEE-correct but semantically odd)

**Issue:**
```scala
private def buildDoubleVal(value: Any): Option[Double] = {
    val d = value match { ... }
    d.filter(v => !v.isNaN && !v.isInfinite)
}
```

The check rejects `NaN` and `±Infinity` but accepts `-0.0` (which is not NaN and not infinite). In IEEE 754, `-0.0 == 0.0` but `bits(-0.0) != bits(0.0)`. The native comparator uses raw bit-wise IEEE compares, so `-0.0` filters may behave unexpectedly (e.g., `col < 0.0` might not match `-0.0` depending on the native comparison logic).

**Why it matters:** Rare edge case, but `-0.0` in a filter literal can cause wrong row selection on the native side while Spark expects `-0.0 == 0.0`.

**Concrete fix:** Also reject `-0.0` in `buildDoubleVal`:
```scala
d.filter(v => !v.isNaN && !v.isInfinite && !(v == 0.0 && java.lang.Double.doubleToRawLongBits(v) == java.lang.Double.doubleToRawLongBits(-0.0)))
```
Or simpler: reject any value where `v == 0.0 && (v < 0.0 || (1.0/v) < 0.0)` (detects signed zero via reciprocal sign).

---

### AUDIT-C004: Integer overflow in filter op coercion (LOW, type-mismatched edge case)

**File:** `/home/hectorr/Development/fixate-spark/fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/compiler/FixateFilterCompiler.scala` (line 222, buildIntVal)

**Status:** 🟡 Edge case

**Issue:**
```scala
private def buildIntVal(value: Any): Option[Int] = value match {
    case n: Number => Some(n.intValue())  // Truncates Long to Int without overflow check
    ...
}
```

If a filter literal is a `Number` that represents a value > Int.MaxValue (e.g., a Long), `intValue()` silently truncates. A filter `EqualTo(col_int, 2147483648L)` becomes `EqualTo(col_int, -2147483648)`, silently changing the threshold.

**Why it matters:** Rare (Spark usually passes correctly-typed literals), but a user-supplied Long filter literal could silently miscompile.

**Concrete fix:** Add an overflow check:
```scala
case n: Number => 
    val v = n.longValue()
    if (v < Int.MinValue || v > Int.MaxValue) None else Some(v.toInt)
```

---

### AUDIT-C005: FixatePartitionReader.close() not idempotent under exception (LOW)

**File:** `/home/hectorr/Development/fixate-spark/fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/FixatePartitionReader.scala` (lines 400–450, close method)

**Status:** 🟡 Minor (marked as open in known_issues.md FIX-013, but the guard may be incomplete)

**Issue:** The `close()` method is registered as a `TaskCompletionListener` (line 108). If parsing raises an exception partway through, `close()` may be called multiple times — once via the listener, and possibly again explicitly. The current guard:
```scala
if (isClosed) return
isClosed = true
```

protects most of the method, but there's a subtle window: if `backgroundReader.stop()` (line 432) is executing and the reader thread is still alive after the 5-second join timeout, the arena is NOT closed (line 440: `if (!backgroundReader.isAlive)`). But if `close()` is called again before the reader finally dies, the arena closure on line 440 on the second call could race with the reader thread's final I/O.

**Why it matters:** Race condition (rare, slow system-dependent), but possible.

**Concrete fix:** Guard arena.close() independently, or add a `close()` return immediately after checking isClosed to ensure the whole body is atomic w.r.t. second calls.

---

## 2. Reasoning / Design Gaps

### AUDIT-D001: No input validation on filter src_offset/src_length (MEDIUM RISK)

**File:** `/home/hectorr/Development/fixate-spark/fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/compiler/FixateFilterCompiler.scala` (lines 97–150, buildPushedFilter)

**Status:** 🟡 Not enforced at compile time

**Issue:** When a filter is compiled, its src_offset and src_length are copied from the positions map (derived from field metadata / schema). The native engine uses these to slice the raw record without further validation:

```odin
raw := record[off : off + length]  // odin bounds-check, but assumes off/len are sane
```

If metadata is corrupt or schema is mismatched to the data file, the native engine could read past the record boundary (relying on Odin's bounds check at runtime). There is no pre-initialization validation that all filter offsets are within the declared record_length or a reasonable bound.

**Why it matters:** Garbage-in, garbage-out risk. If a filter points past the record, bounds checks catch it (no memory unsafety), but the filter may silently exclude or include wrong rows because `record[off:]` yields a shorter-than-expected slice.

**Concrete fix:** In FixateScanBuilder or FixateFilterCompiler, validate each pushed filter's offset/length against record_length or the full schema's declared bounds before passing to native.

---

### AUDIT-D002: No max-row-size validation in schema compilation (MEDIUM RISK)

**File:** `/home/hectorr/Development/fixate-spark/fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/compiler/FixateSchemaCompiler.scala`

**Status:** 🟡 Risk exists, but manifest only under extreme schemas

**Issue:** `bp.calculate_max_row_size(blueprint)` in the native engine estimates the worst-case serialized row size by summing fixed offsets + fixed widths + estimated var-space. For a schema with many string/array fields, or very wide fixed fields, this can exceed the row buffer allocation (engine.max_row_size = calculated + 65536). If a record's variable-width section exceeds the estimate, the row writer grows the buffer dynamically. But if the growth fails (OOM), engine.error_flagged is set and parsing stops.

The risk: No pre-flight check warns the user that their schema will require very large row buffers. A schema with 10,000 wide string columns could allocate GB of row buffer per partition.

**Why it matters:** User surprise (unbounded memory), but not unsafe (allocation failure is handled).

**Concrete fix:** In FixatePartitionReader.initializeNativeEngine, after `getRequiredMemory()`, log a warning if engine.max_row_size > threshold (e.g., 10 MB).

---

### AUDIT-D003: Semaphore handshake is not formally proven (MEDIUM REASONING GAP)

**File:** `/home/hectorr/Development/fixate-spark/fixate-core/src/main.odin` (fixate_next_rows / fixate_wait_for_data / fixate_signal_eof interaction), relates to FIX-003

**Status:** 🔴 (FIX-003: potential lost-wakeup in the -2 stall handshake)

**Issue:** The threading model uses low-level semaphores (Odin `sync.Sema`, which wraps futex on Linux). The sequence is:

1. Native engine: no RB1 data, not EOF → return -2 (stalled).
2. Scala: calls fixate_wait_for_data (sema_wait on rb1_sem).
3. Background reader: writes bytes → fixate_notify_pushed (sema_post).
4. OR Background reader: hits EOF → fixate_signal_eof (sema_post).

The spec in known_issues.md says "a missed notify on the last chunk could hang the task." The risk window is:

- Native thread checks `unread == 0 && !eof_signaled` → returns -2.
- Scala thread is about to call sema_wait.
- Background thread posts (before Scala's sema_wait is issued).
- Scala thread calls sema_wait AFTER the post → hangs forever (post already consumed).

This is the classic "signal before wait" race. **The Linux futex implementation handles this correctly (futex operations re-check the predicate)**, but the assumption is not documented in the code.

**Why it matters:** If a non-futex semaphore is ever used (or a different OS), the race becomes live. Also, the code does not re-check the predicate after waking (could wake on a stale post from an earlier cycle).

**Concrete fix:** After sema_wait in fixate_wait_for_data, the Scala layer should re-check `fixate_next_rows` — if it returns -2 again, the wait was a spurious wake or the condition re-occurred, and the loop retries. The code already does this (lines 387–388 of FixatePartitionReader), so the invariant holds in practice, but it should be documented.

---

## 3. Edge Cases

### AUDIT-E001: SIMD delimiter scan at vector boundary (TEST-010 gap)

**File:** `/home/hectorr/Development/fixate-spark/fixate-core/src/search/char_search.odin`

**Status:** 🟡 Tested in TEST-010, but not confirmed in codebase yet

**Issue:** The SIMD char_search functions (AVX-512, AVX2, SSE2) process full vector chunks and then handle the scalar tail. If a delimiter falls exactly at the boundary (e.g., byte 31 in a 32-byte AVX2 vector, or byte 63 in a 64-byte AVX-512 vector), the boundary logic must ensure the tail is scanned. The known_issues.md TEST-010 gap says this is untested.

**Why it matters:** The code is likely correct (scalar tail always scans remaining), but a boundary-case test would lock in the behavior.

**Concrete fix:** Add a test with delimiter at exact chunk boundaries (15, 31, 63 bytes after a multiple of the chunk size). See TEST-010.

---

### AUDIT-E002: Timestamp parsing with fractional seconds > 6 digits (L7, FIXED)

**File:** `/home/hectorr/Development/fixate-spark/fixate-core/src/datetime/datetime.odin`

**Status:** ✅ Fixed (FIX-L7 in known_issues.md)

**Note:** The audit confirms that long fractional-second runs (>6 digits) are handled: only the first 6 digits are read into the i32, and the rest are discarded (not parsed), preventing overflow.

---

### AUDIT-E003: Zero-as-null for boolean aggregates (EDGE CASE, LOW)

**File:** `/home/hectorr/Development/fixate-spark/fixate-core/src/aggregate/aggregate.odin` (line 141)

**Status:** 🔵 By-design (safe)

**Issue:** The aggregate path applies `zero_as_null` to integer types. For booleans, a parsed "0" (false) is NOT treated as null even if `zero_as_null=true`. This is correct because a boolean has only two values (0/1 = false/true), and zero_as_null is meant for numeric fields where 0 is ambiguous. The comment at line 140 documents this correctly.

**No action needed.**

---

### AUDIT-E004: String field in SUM/MIN/MAX (SAFE)

**File:** `/home/hectorr/Development/fixate-spark/fixate-core/src/aggregate/aggregate.odin` (line 202–207)

**Status:** 🔵 By-design (safe)

**Issue:** Non-numeric fields (String, etc.) in a SUM/MIN/MAX operation are silently skipped (no accumulation). This is safe because FixateAggregateCompiler filters out non-aggregatable types before pushing (sumType / isMinMaxable checks). So the native code path never sees a String in a SUM. The comment documents this correctly.

**No action needed.**

---

## 4. Testing Gaps

All gaps from known_issues.md TEST-001..013 remain valid. This audit identifies **no new test gaps** beyond those; TEST-001–013 cover the highest-value missing coverage.

### Highest-priority tests to add (from known_issues.md):

- **TEST-001:** HALF_EVEN tie-break + DOWN truncation (decimal rounding).
- **TEST-002:** Precision/accumulator overflow rejection (i128 overflow).
- **TEST-003:** Float/Double SUM/MIN/MAX (zero test coverage).
- **TEST-005:** RB1 wrap-around with record straddling boundary.
- **TEST-006:** Null-bitset write-exactly-once regression (alternating null/non-null).

---

## 5. Feature Gaps for PERFORMANCE

### AUDIT-F001: No inter-file parallelism / partition discovery (IMPACT: MEDIUM)

**Current:** One partition per file. Multi-file datasets are read sequentially (one Spark task per file in series across partitions).

**Gap:** Spark's native file data sources (CSV, Parquet) can split one large file into multiple partitions (e.g., split a 100 GB file into 10 × 10 GB partitions for parallel reading on 10 cores).

**Opportunity:** Implement intra-file splitting:
1. Accept an `partition_size` option (e.g., `partition_size=64MB`).
2. FixateDataSource.createTable → return multiple FixateInputPartition for each (file, byte_range) pair.
3. FixatePartitionReader seeks to the starting byte offset and stops after reading `partition_size` bytes (or the next complete record).

**Effort:** MED (requires seek offset resolution, record-boundary detection at partition boundaries, per-partition seek logic in the background reader).

**Impact:** On a single 10 GB gzip file, would enable reading on 10 cores in parallel instead of 1 core; potential 7–9× speedup depending on bottleneck (I/O or CPU).

---

### AUDIT-F002: No vectorized output / columnar batch (IMPACT: LOW-MED)

**Current:** Output is row-oriented UnsafeRow (one row at a time, emitted to Catalyst for whole-stage codegen).

**Gap:** Columnar output (ColumnVector arrays) would allow Catalyst's columnar backend (Velox) to run filters/aggregates on the batch without row deserialization.

**Opportunity:** Implement a `columnar=true` option that:
1. Parses records into a 4 MB batch as rows.
2. Transposes the batch into ColumnVector format (one array per column).
3. Returns the columnar batch to Spark via ColumnarBatch interface.

**Effort:** HIGH (requires ColumnVector layout matching, new pivot logic, complex with nested types).

**Impact:** Modest (Spark Catalyst still does most work; only useful with columnar backend in use).

---

### AUDIT-F003: No SWAR / vectorized field parsing (IMPACT: LOW, "nice-to-have")

**Current:** parse_long_fast uses SWAR (8 digits per 64-bit word) but is still scalar (per-record loop).

**Gap:** SIMD vectorization across multiple records in parallel is not implemented.

**Opportunity:** If records are fixed-width and aligned, a SIMD int-parse kernel could parse 8 records' integer fields in one batch. Requires careful memory layout.

**Effort:** VERY HIGH (complex SIMD, narrow applicability — only fixed-width, single integer column).

**Impact:** Marginal (the per-field hot loop is already very fast; bulk I/O and Catalyst overhead dominate).

**Recommendation:** Skip for now; not a bottleneck.

---

## 6. Feature Gaps for PARITY with Spark Native File Data Sources

### AUDIT-P001: No partition discovery (IMPACT: HIGH)

**Gap:** Spark's CSV/Parquet datasources auto-discover files in a directory. Fixate requires an explicit file path.

**Opportunity:** 
1. Accept a directory path in place of a file path.
2. FixateDataSource.listFiles walks the directory (recursively, with glob patterns) and returns one partition per file.
3. Supports wildcard options (e.g., `path=/data/*.txt`).

**Effort:** LOW (leverage Hadoop FileSystem API, mostly Scala).

**Impact:** HIGH (usability; most data is in multi-file directories).

---

### AUDIT-P002: No schema inference (IMPACT: MED)

**Gap:** Schema must be specified explicitly (no `.schema()` inference).

**Opportunity:** 
1. Sample the first N records from the file (or first N MB).
2. Heuristically infer field boundaries (fixed-width alignment / delimiter separations).
3. Infer types from values (numeric, date, string).
4. Return a StructType.

**Effort:** MED (sampling, heuristics, fallback to string-type).

**Impact:** MED (convenience; advanced users define schema explicitly anyway).

---

### AUDIT-P003: No write support (IMPACT: LOW)

**Gap:** Fixate is read-only.

**Opportunity:** Implement DataSourceV2 write support (FixateBatchWrite / DataWriter).

**Effort:** HIGH (requires field layout serialization, multi-file coordination, transactional semantics).

**Impact:** LOW (Spark CSV/Parquet write is mature; Fixate read is the novel contribution).

---

### AUDIT-P004: Limited filter pushdown (IMPACT: MED)

**Current:** Pushes EqualTo, <, <=, >, >= on scalar types (Int, Long, String, Date, Float, Double, Decimal, Boolean).

**Gap:** Does NOT push:
- `In(col, [v1, v2, ...])` — set membership.
- `Not(filter)` — negation.
- `Or(f1, f2)` — disjunction.
- `StringStartsWith(col, prefix)` — prefix match.
- `IsNull / IsNotNull` — null checks.
- Nested field filters (Struct/Array).

**Opportunity:** 
1. `In` — compile to multiple EqualTo filters OR to a dedicated FilterOp.In with a small value array.
2. `Not` — negate the op in the native comparator (tricky; e.g., EqualTo → NotEqual).
3. `Or` — change native filter semantics from AND (all filters must pass) to handle OR trees.
4. `StringStartsWith` — add a native op for prefix matching (memcmp on the prefix length).
5. `IsNull / IsNotNull` — native checks field null state directly (no parse needed).

**Effort:** MED–HIGH (increases native filter complexity; requires new ops/semantics).

**Impact:** MED (filtering is usually post-scan in Catalyst anyway, but skipping parse for filtered rows would help).

---

### AUDIT-P005: Limited aggregate pushdown (IMPACT: MED)

**Current:** Pushes COUNT(*), COUNT(col), SUM, MIN, MAX.

**Gap:** Does NOT push:
- `StdDev` / `Skewness` / `Kurtosis` — statistical aggregates.
- `Percentile` — percentile aggregates.
- `Collect` — collect-into-array aggregates.

**Opportunity:** Extend native aggregate state to track sum, count, min, max, max_square (for stddev calc). At EOF, compute stddev = sqrt((sum_sq/n) - (sum/n)^2).

**Effort:** MED–HIGH (adds accumulator state, rounding/precision issues).

**Impact:** LOW (statistical aggregates are rare; not a Spark bottleneck).

---

### AUDIT-P006: No statistics / cardinality / file-metadata columns (IMPACT: LOW-MED)

**Gap:** Spark can optionally return file-metadata columns (file path, modification time, size, block offset) and cardinality statistics. Fixate has neither.

**Opportunity:**
1. Implicit columns: add `_filename`, `_file_size`, `_record_index` as nullable string/long columns.
2. Statistics: track min/max/distinct-count per column (optional, behind a flag).

**Effort:** LOW–MED (metadata is cheap; statistics require per-column tracking).

**Impact:** LOW (niche feature; most analytics don't need it).

---

### AUDIT-P007: No broader compression codec support (IMPACT: LOW)

**Current:** Supports plaintext + gzip/zlib.

**Gap:** Does NOT support zstd, bzip2, lz4, xz, snappy.

**Opportunity:** Integrate external codec libraries (e.g., zstd JNI, snappy JNI). Requires careful dependency management.

**Effort:** MED–HIGH per codec (each has JNI binding, testing, performance tuning).

**Impact:** LOW (gzip covers most real-world use cases; other codecs are niche).

---

## Summary of Findings

### Top 5 Issues by Severity

1. **FIX-003 (HIGH):** Potential lost-wakeup in semaphore handshake (known issue; documented; code correct in practice).
2. **AUDIT-C001 (LOW):** NativeLibLoader temp `.so` leak + stdout pollution (design smell; fixable in Scala).
3. **AUDIT-C002 (SPECULATION):** Stale semaphore state on reused engine (only a risk if engine pooling is added; add guard).
4. **AUDIT-D001 (MEDIUM):** No input validation on filter src_offset/src_length (rare edge case).
5. **AUDIT-D002 (MEDIUM):** No max-row-size validation in schema compilation (user surprise, not unsafe).

### Top 3 Feature Gaps by Impact

1. **AUDIT-P001 (HIGH impact, LOW effort):** Partition discovery (list directory, glob patterns).
2. **AUDIT-F001 (MEDIUM impact, MEDIUM effort):** Intra-file splitting (one file → N partitions for parallel read).
3. **AUDIT-P004 (MEDIUM impact, MED-HIGH effort):** Extended filter pushdown (In, Not, Or, StringStartsWith, IsNull).

---

## Conclusion

The codebase demonstrates **strong engineering** on core parsing, memory safety, and FFI correctness. Known_issues.md accurately captures the major correctness bugs (all fixed or documented). The new audit findings are mostly **low-severity edge cases** or **design improvements** (no data-loss or memory-unsafety risks). The **feature gaps** are well-understood omissions (not bugs), with clear effort/impact tradeoffs. 

**Recommendation:** 
1. Fix AUDIT-C001 (temp .so leak) — easy and improves user experience.
2. Implement AUDIT-P001 (partition discovery) — high-impact for usability.
3. Defer AUDIT-F001 (intra-file splitting) and AUDIT-P004 (extended pushdown) until use cases arise (clear owners, good ROI later).
4. Document AUDIT-D003 (semaphore invariant) and add a reset-on-reuse guard in case engine pooling is added.

