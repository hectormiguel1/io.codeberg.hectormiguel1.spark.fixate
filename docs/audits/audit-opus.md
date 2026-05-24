# Fixate Spark Reader — Deep Audit (audit-opus)

Date: 2026-05-24
Scope: full native engine (`fixate-core/src/`) + Scala connector (`fixate-spark/src/main/scala/`).
Method: read every Odin and Scala source file; cross-checked against `docs/known_issues.md`
(FIX-001..015, M3/M5/M6/L7/L9/L10, ENH-001..004, TEST-001..013). Findings below are **new**
unless explicitly marked as a re-assessment of a tracked item.

Severity legend: **CRIT** (wrong results / crash / hang likely in normal use) · **HIGH** ·
**MED** · **LOW**.

---

## 1. Correctness / logic bugs

### C1 (HIGH) — Pushed Int/Short/Byte filter does not range-check, diverges from full-parse
`fixate-core/src/parser/record_parser.odin:215-233` (`check_int_filter`).

`check_int_filter` parses the field with `parse_long` (i64) then compares `i32(val) == filter.val_int`
(and `<`, `>`, …). The field value is **never bounds-checked** against the column type. The
full-parse path for `.Int` rejects out-of-range values as corrupt
(`field_parsers_flat.odin:289-296`: `val < -2147483648 || val > 2147483647 do return false`).

Consequence: a record whose Int column holds `4294967296` (= 2^32) parses to i64 and
`i32(val)` truncates to `0`. With a pushed predicate `col = 0` the native filter **keeps** the
record, but a non-pushed scan would have treated the field as corrupt (PERMISSIVE → null →
`= 0` is false; DROPMALFORMED → dropped; FAILFAST → error). So the pushed-filter result set
diverges from what Spark would produce. Same truncation affects Short/Byte (they share this
path per `check_single_filter:296-298`).

Fix: in `check_int_filter`, after parsing, reject values outside the type's range (mirror the
full-parse bounds, keyed on `filter.type_code`) by returning `false` (the record fails the
filter, matching PERMISSIVE null-exclusion). For exact FAILFAST parity the cleaner answer is to
not push integer filters when a value could be out of range — but a range-reject is the minimal
correctness fix.

### C2 (HIGH) — `validate_record_bounds` ignores filter source windows in fixed-width mode
`fixate-core/src/parser/record_parser.odin:149-169`, `check_single_filter:283-291`.

`validate_record_bounds` only checks blueprint (output) field windows. A pushed filter reads its
own `src_offset/src_length` (resolved from the original schema). `check_single_filter` does guard
`start + length > len(record)` and returns `false` (record excluded) on overflow. In **delimited**
mode that's a real divergence: a short record whose *output* columns all fit but whose *filtered*
column window runs past the record end is silently excluded by the native filter, whereas Spark
(post-scan filter on a PERMISSIVE-parsed null) would also exclude it for `=`/`<`/… but **include**
it for an `IsNull`-style predicate — though IsNull isn't pushed, so practically the visible bug is
narrower. More importantly, a record shorter than a filtered column but long enough for output
columns is treated as "filtered out" rather than "filter column is null", which is correct for
ordering/equality predicates but means the record never reaches output even when no output column
needed those bytes. This is subtle; recommend a test asserting parity for ragged delimited records
with a filter on a trailing column.

### C3 (MED) — Decimal SUM partial emit can overflow the declared partial precision silently
`fixate-core/src/aggregate/aggregate.odin:243-251` and `:160-165`.

Overflow is only flagged when the i128 accumulator itself wraps (`state.overflowed`). But Spark's
SUM partial type is `DecimalType(min(38, p+10), s)` (`FixateAggregateCompiler.sumType:166`). A sum
that exceeds `10^(p+10)` but is still far below i128's range will **not** set `overflowed`, so the
engine emits the raw unscaled value. On the Spark side the final merge into a `Decimal(p+10, s)`
will then either overflow-to-null or throw depending on `spark.sql.ansi.enabled` — but the partial
itself is an out-of-range Decimal value that does not match what Spark's own partial aggregation
would have produced (Spark checks precision at each partial step under ANSI). Net: under a very
large number of rows the pushed-down SUM can disagree with the non-pushed SUM. Fix: compare the
accumulator against `10^out_prec` after each add (or at emit) and null/flag when it would exceed
the declared partial precision, matching Spark's partial-overflow behavior.

### C4 (MED) — `min`/minute token accepts values that bypass the comment's contract; year has no range guard
`fixate-core/src/datetime/datetime.odin:159-178, 337-340`.

Two related parity gaps vs `java.time.DateTimeFormatter`:
- **Year**: `y`/`u` reads exactly `run` digits with no range or sign handling. A pattern `yyyy`
  on input `0000` yields year 0, which `days_from_civil` happily converts; Spark/`DateTimeFormatter`
  would reject year 0 for `uuuu` (proleptic) only in some modes, but accepts it for `yyyy` only with
  an era. More practically, there is no support for negative years or `>4`-digit years (`+10000`),
  so any dataset with those will mismatch. Low real-world impact; document it.
- **`u` vs `y` semantics**: the code treats `u` identically to `y` (comment admits this). For dates
  ≥ year 1 they agree; for year ≤ 0 they differ in Java (`y` needs an era, `u` is proleptic). Since
  the engine has no era token, `yyyy` on a BCE-ish input silently behaves like `uuuu`. Edge-only.

Fix: at minimum reject year 0 only when the pattern is `y*` (not `u*`) for strict parity, and
document the unsupported negative/extended-year cases. These are correctness-relative-to-Spark but
very low frequency.

### C5 (MED) — `fixate_next_rows` marked `isTrivial` but performs unbounded EOF drain work
`fixate-spark/.../jni/NativeLibLoader.scala:174-184` + `fixate-core/src/main.odin:485-537`,
`handle_eof_and_skip_lines:365-389`.

`fixate_next_rows` is registered with `Linker.Option.isTrivial()`. A trivial downcall promises to
be short and to never call back into the JVM or block. The batch path can, at EOF, drain the entire
trailer window (`skip_trailer_lines` records) and parse a final buffered record, looping up to
`max_rows` (2048) full row-builds — all inside one "trivial" call. It never blocks (returns `-2`
instead) and never calls into the JVM, so it's *safe*, but a 2048-row batch of wide rows in a
trivial frame defeats the safepoint-friendliness `isTrivial` assumes and can delay GC safepoints on
that carrier thread. Re-assessment, not a crash. Consider dropping `isTrivial` or bounding the EOF
drain per call. (Tracked-adjacent: this interacts with FIX-003's handshake but is a distinct concern.)

### C6 (LOW) — `looksLikeZlib` false-negative lets a raw-zlib plaintext mismatch through
`fixate-spark/.../FixatePartitionReader.scala:440-470, 596-601`.

When `compression='none'` (default) and the file is a *raw zlib* stream (not gzip — no `1f 8b`
magic), `detectCompression` returns `None` and the `else` branch intentionally ignores the weak
zlib heuristic, so the engine reads zlib bytes as plaintext and emits garbage rows instead of
failing fast. This is a deliberate trade-off (the comment says so) but it's the one direction where
a real compressed file is silently mis-read. Low because raw-zlib (vs gzip) input is rare. Note only.

---

## 2. Reasoning / design gaps

### D1 (HIGH) — Per-file limit pushdown is applied per partition, not globally
`FixateScanBuilder.scala:47-50` (`pushLimit` returns `false`), `main.odin:529-552`.

`pushLimit` stores `limitValue` and returns `false` (Spark re-applies the global limit — correct).
But `limitValue` is then passed to **every** partition's native engine, so each file emits up to
`limit` rows. With N files and `LIMIT k`, the engine produces up to `N*k` rows before Spark trims to
`k`. Correctness is fine; it's wasted work and, more subtly, `destroy_requested` is set after the
limit on each engine, which short-circuits trailer emission — so a `LIMIT` query can change which
rows appear when combined with `skip_trailer_lines` (the trailer rows for a file may never be
emitted if the per-file limit is hit first). That is a *correctness* concern in the
limit+trailer combination. Recommend: only pass the native limit when there is a single partition,
or never short-circuit trailer flush on limit.

### D2 (MED) — Null-bitset write-once invariant is fragile across the two write families
`unsafe_row.odin:52-59` (invariant) vs `writer_helpers.odin:86, 185` (`row_writer_clear_null`).

The flat hot path relies on "every field written exactly once, never pre-nulled" and the typed
writers deliberately do **not** clear the null bit. But the *recursive* (non-flat) helpers
`write_nested_struct`/`write_nested_array` still call `row_writer_clear_null` (a leftover from the
pre-invariant design, and L9 notes `row_writer_clear_null` as "unused" — it is NOT unused, it is
called here). These recursive paths are still reachable via `write_header_row`/`write_trailer_row`
→ `write_nested_struct` (`row_builders.odin:115, 149`). So headers/trailers with nested struct
fields take a *different* null-handling path than data rows. This works today only because the
nested writer is freshly init-zeroed, but it means the invariant documented in `unsafe_row.odin`
does not actually hold uniformly — a future edit that pre-nulls a nested field then writes it would
break the recursive path's adjacent-field word but be "protected" only by the clear_null call.
Recommend: converge header/trailer nested writes onto the flat schedule (or delete the dead
`clear_null` and prove the recursive path also never pre-nulls). Re-assessment of L9: it is *not*
dead code.

### D3 (MED) — `is_batching` early-return makes empty-stall accounting and progress depend on call cadence
`main.odin:405-430` (`fixate_next_row_loop_step`), `:509-533`.

In batch mode, when RB1 is empty and not at EOF, the loop returns `false` *without* incrementing
`empty_stalls_count` or waiting — that accounting lives only in `handle_zero_unread` (the non-batch
path). So the `empty_stalls_*` metric systematically under-counts in the batched hot path (which is
the only path the Scala reader uses). The metric is informational, so impact is observability not
correctness, but it means the headline "parser starved" telemetry is effectively dead for real runs.

### D4 (MED) — Single shared `Arena.ofShared()` lifetime vs background reader is leak-on-timeout by design
`FixatePartitionReader.scala:51, 524-549`; `FixateBackgroundReader.scala:67-82`.

FIX-013 chose to **leak** the arena if the reader thread is still alive after a 5 s join. That avoids
use-after-free but means a stuck HDFS/S3 read (not uncommon) permanently leaks the full native arena
(RB1 + 4 MiB batch buffer + decode buffer + zlib window) per partition. On a long-lived executor with
many such tasks this is an unbounded native-memory leak. The root design gap is that the producer
writes into memory owned by a shared arena the consumer also owns; there is no ownership handoff.
Recommend: give RB1 its own arena/segment whose close is gated on the reader thread, or use an
interruptible/timeout-bounded read so the join reliably completes.

### D5 (LOW) — Decompressor reset assumes concatenated members but `eof_signaled` discard can drop a real member boundary
`io_thread.odin:80-110`. On `Z_STREAM_END` the next call resets the stream
(`decompressor_reset`) — correct for concatenated gzip. But the no-progress EOF guard
(`:102-107`) force-advances `read_ptr` to `write_ptr` discarding *all* remaining input when
`consumed==0 && produced==0 && eof_signaled`. If a trailing partial/garbage member is present after
the last valid `Z_STREAM_END`, those bytes are silently dropped rather than surfaced as an error.
Acceptable for trailing padding; would mask a genuinely truncated final member. Note only.

---

## 3. Edge cases likely to misbehave

### E1 (MED) — Empty file / file shorter than one fixed record
`io_thread_handle_eof:198-214`. In fixed-width mode a leftover `remaining < record_length` at EOF is
routed to `handle_malformed_record` — correct. But a **completely empty** plaintext file produces
`write_ptr==0`, `unread==0`, `eof_signaled` → `handle_eof_and_skip_lines` finds nothing and returns
`false` → `fixate_next_rows` returns 0. Good. However an empty **gzip** file (valid gzip of 0 bytes)
goes through inflate producing 0 output and hits the no-progress discard; fine. Worth an explicit
test: empty file and 1-byte-short fixed record under all three modes.

### E2 (MED) — Record exactly equal to / larger than decode buffer (1 MiB)
`io_thread_ensure_buffer_space:230-251`. A single delimited record longer than `DECODE_BUFFER_SIZE`
(1 MiB) can never be completed: after compaction the buffer is still full → `error_flagged = true`
→ the whole task fails with an opaque FAILFAST-style `SparkException` regardless of parse mode. This
is mode-insensitive (PERMISSIVE/DROPMALFORMED should arguably skip the oversize record, not abort).
Concrete fix: when the buffer is full and no delimiter is found, route the buffered span through
`handle_malformed_record` (respecting mode) and reset, instead of unconditionally flagging an error.

### E3 (MED) — Trailer window pool slot is hard-coded 64 KiB
`main.odin:122` (`alloc_bytes(65536, …)`), `record_parser.odin:567-597`. FIX-005 routes over-long
trailer records to the malformed path — but that means a legitimately long (>64 KiB) record that
*happens to land in the trailer window* is treated as malformed even though as a normal data record
it would parse fine (the decode buffer is 1 MiB). So enabling `skip_trailer_lines` silently lowers
the max record size from ~1 MiB to 64 KiB for the last T records. Edge but surprising; document or
size the pool slot to the decode buffer / max_row_size.

### E4 (LOW) — `read_digits` in datetime can overflow i32 for a long year run via a crafted pattern
`datetime.odin:123-137`. `read_digits(s, &si, run, run)` for a year token reads exactly `run`
digits; `run` is bounded by the format length, and a malicious/typo format like `yyyyyyyyyy`
(10 y's) reads 10 digits into an i32 `v` with no overflow guard (`v = v*10 + …`). 10 digits can
exceed i32 max (2.1e9) → wraps to a negative/garbage year. `days_from_civil` then produces a wild
epoch day. Low (requires a pathological format) but the S-token got an explicit overflow fix (L7)
while year/month/etc. did not. Add the same cap to year runs.

### E5 (LOW) — `latin1_to_utf8_size`/`copy` assume the worst-case 2× reservation everywhere
`unsafe_row.odin:211-239`, `blueprint.odin:127-138`. The var-space reservation is 2× the raw field
length (FIX-004). For a Latin-1 string field at the very end of `max_row_size`, the row-grow path
(`row_writer_ensure_capacity`) handles overflow — but the **array** element path
(`array_parsers.odin`) and nested struct path write into a pre-sliced `parent_writer.buffer[offset:]`
with `len(array_buf) < header_fixed_size do return false` guards only the fixed header, not the
variable Latin-1 expansion. A nested/array Latin-1 string that expands past the reserved slice can
overrun. Needs a test: deeply nested Latin-1 array near the size bound.

### E6 (LOW) — Concurrency: producer reads `write_ptr` with plain `get`, not acquire
`FixateBackgroundReader.scala:144, 187`. The producer reads its own `write_ptr` with
`writePtrHandle.get` (plain) — fine, single producer. But it reads `read_ptr` with `getAcquire`
(correct) yet computes `space` from a `write_ptr` plain-load that could be reordered relative to the
prior `setRelease`. Single-threaded for the producer's own pointer so it's benign, but mixing
plain/acquire on the same handle is a smell. The real FIX-003 lost-wakeup risk remains open and is
the higher-priority concurrency item.

---

## 4. Testing gaps (new, beyond TEST-001..013)

| # | Pri | Area | Test to add |
|---|-----|------|-------------|
| T-A | HIGH | filter | Pushed Int/Short/Byte filter on an **out-of-range** field value (e.g. `2^32` in an Int column) must match the non-pushed result (C1). Add to `FilterPushdownEdgeSpec`. |
| T-B | HIGH | limit+trailer | `LIMIT k` with `skip_trailer_lines>0`: assert trailer rows still appear / per-file limit does not drop them (D1). |
| T-C | HIGH | decode buffer | Delimited record larger than `DECODE_BUFFER_SIZE` under PERMISSIVE/DROPMALFORMED skips the record rather than failing the task (E2). |
| T-D | MED | EOF | Empty file (plaintext + gzip) and a fixed-width file whose tail is one byte short, across FAILFAST/PERMISSIVE/DROPMALFORMED (E1). |
| T-E | MED | trailer pool | Data record >64 KiB that lands in the trailer window vs the same record as plain data — document/lock the divergence (E3). |
| T-F | MED | decimal SUM | SUM over many rows whose total exceeds `10^(p+10)` but not i128 — assert pushed == non-pushed (C3). |
| T-G | MED | header/trailer nested | Header/trailer record with a **nested struct** field exercising the recursive `write_nested_struct` path (D2) — currently only the flat path is covered. |
| T-H | LOW | datetime | Pathological year run (`yyyyyyyyyy`) and year 0 (`uuuu`/`yyyy`) parity vs Spark (C4/E4). |
| T-I | LOW | latin1 nested | Latin-1 array/struct element near the row-size bound to exercise the non-grow var path (E5). |
| T-J | LOW | concurrency | A stress test that forces RB1-full + parser-empty alternation to surface the FIX-003 handshake (still open). |

---

## 5. Feature gaps for PERFORMANCE (by impact/effort)

1. **Columnar / `ColumnarBatch` output (HIGH impact, HIGH effort).** The reader emits row-at-a-time
   `UnsafeRow`s (`FixatePartitionReader.next`), so whole-stage codegen consumes them row-by-row and
   cannot vectorize. Parquet/ORC/CSV-vectorized return `ColumnarBatch`. For wide numeric schemas a
   columnar path (engine writes column vectors into off-heap `OffHeapColumnVector`-compatible
   buffers; reader implements `PartitionReader[ColumnarBatch]` + `Scan.columnarSupportMode`) would
   remove per-row pointer churn and let Spark operators run vectorized. Biggest single perf lever
   given the row path is already the bottleneck (per MEMORY: parse is ~44%).

2. **Intra-file parallelism for plaintext fixed-width (HIGH impact, MED effort).** Fixed-width
   records are seekable: a file can be split into byte ranges aligned to `record_length` and parsed
   by multiple tasks. Today one partition = one file (see Parity §6). Pure compute win for large
   single files. (For delimited/gzip it's the harder splitting problem — see §6.)

3. **Reuse the engine across files in a partition (MED impact, LOW-MED effort).** Each
   `FixatePartitionReader` re-`fixate_initialize`s, re-touches the arena, re-resolves the dispatch
   kernels. If intra-file splitting is added (or files are coalesced into one partition), amortizing
   init across files would cut per-task overhead.

4. **SWAR/SIMD for field-level work beyond delimiter scan (MED impact, MED effort).** `trim_space_bytes`
   (`integer_parser.odin:83`) is a scalar two-ended scan called on **every field of every row**; for
   wide schemas this is a large fraction of the parse loop. A SWAR leading/trailing-space scan (the
   project already has SWAR digit detection) would help. Likewise the Latin-1 transcode is scalar.

5. **Avoid the `(len+7)&~7` per-field var-offset rounding and re-zeroing.** `row_writer_init`
   re-zeros the null bitset on every row (`unsafe_row.odin:47-49`); for batched rows into the same
   4 MiB buffer this is N small `mem.zero`s. A bulk pre-zero of the batch region once per batch could
   remove the per-row zero for the bitset.

6. **`cpu_features()` is queried once (good) but `char_search_dispatch` re-queries per call.** The
   dead `char_search_dispatch` (`char_search.odin:199`) and `char_search_select` coexist; ensure no
   path calls the per-call dispatcher (it doesn't today, but it's exported-ish dead weight).

---

## 6. Feature gaps for PARITY with Spark file data sources (by impact/effort)

1. **Intra-file splitting (CRIT for scalability, HIGH effort).** `FixateBatch.planInputPartitions`
   produces exactly one partition per file (`FixateBatch.scala:38-47`). A single large file = a
   single task = no parallelism, the opposite of `FileScan`'s `maxSplitBytes` behavior. This is the
   single biggest scalability limitation. Fixed-width files split trivially on `record_length`
   boundaries; delimited files split on delimiter scan from a split offset (like Hadoop
   `TextInputFormat`); gzip is non-splittable (Spark also treats it so). High value.

2. **Partition-column / directory (Hive-style) discovery (HIGH impact, MED effort).** No support for
   `path=/data/dt=2024-01-01/...` partition columns; `resolveFileStatuses` just lists files
   (`FixateBatch.scala:55-96`). Spark's `FileScan` infers partition columns from directory names and
   injects them as constant columns. Common requirement for real data lakes.

3. **Broader filter pushdown (HIGH impact, MED effort).** Only the five comparison ops compile
   (`FixateFilterCompiler.compileOne:74-81`). Missing: `In`, `Not`, `Or`, `And` (composite),
   `IsNull`, `IsNotNull`, `StringStartsWith`/`EndsWith`/`Contains`. `IsNull`/`IsNotNull` are cheap
   given the engine already has `is_field_null`; `In` is a high-value common case. `StringStartsWith`
   maps to a byte-prefix compare the native side can do without allocation.

4. **More compression codecs (HIGH impact, MED effort).** Only gzip/zlib (`validateCompression`
   rejects zstd/xz/bzip2/lz4/snappy explicitly). Spark CSV/JSON read all of these via Hadoop
   `CompressionCodecFactory`. Easiest parity win: route decompression through Hadoop's codec stream
   on the Scala producer side (feed plaintext into RB1) instead of the native zlib path — that
   instantly supports every Hadoop codec and lets the native engine drop its zlib dependency for
   non-gzip. Trade-off: loses the off-heap zero-copy inflate, but only for non-gzip.

5. **Schema inference (MED impact, MED effort).** `FixateDataSource`/`FixateTable` require an
   explicit schema with offsets/lengths; there's no `inferSchema`. For fixed-width a sampling-based
   width inference (or reading a layout sidecar) would match CSV's `inferSchema` ergonomics.

6. **`IsNull`/`IsNotNull` + aggregate-pushdown completeness (MED impact, LOW effort).** AVG, FIRST,
   LAST, and COUNT(DISTINCT) are not pushed (`FixateAggregateCompiler.compileOne` handles only
   COUNT(*)/COUNT(col)/SUM/MIN/MAX, non-distinct). AVG is trivially derivable from pushed SUM+COUNT.

7. **File-metadata columns (LOW-MED impact, MED effort).** No `_metadata.file_path/file_name/
   file_size/file_modification_time` virtual column support that Spark 3.3+ exposes on `FileScan`.

8. **CBO statistics (LOW impact, MED effort).** `Scan` does not implement `SupportsReportStatistics`;
   the optimizer can't estimate row counts/sizes (it could from `fileSize / record_length` for
   fixed-width). Cheap to provide for fixed-width and would improve join planning.

9. **Write support (LOW impact, HIGH effort).** Read-only connector; no `SupportsWrite`. Spark
   built-ins round-trip. Out of scope for a reader but a known parity gap.

10. **char/varchar, multiline, bad-record path parity (LOW impact).** No CHAR/VARCHAR length
    semantics, no multiline record support, and the corrupt-record column is a single raw-bytes
    string rather than Spark's configurable `columnNameOfCorruptRecord` + `mode` matrix with the
    full original line preserved per CSV semantics (close, but not identical — e.g. PERMISSIVE in
    Spark keeps successfully-parsed fields *and* the corrupt column; the engine nulls all non-corrupt
    fields in `write_corrupt_row`, `row_builders.odin:67-82`, which differs from Spark CSV PERMISSIVE
    that preserves parseable fields). **This last point (PERMISSIVE corrupt-row field preservation)
    is arguably a correctness divergence**, not just a feature gap — worth a dedicated test.

---

## Re-assessments of tracked items

- **L9** ("`row_writer_clear_null` is unused dead code"): **incorrect** — it is still called by
  `write_nested_struct` (`writer_helpers.odin:86`) and `write_nested_array` (`:185`), which are
  reachable from header/trailer emission. Removing it would break those paths. See D2.
- **FIX-003** (lost-wakeup handshake): still open and remains the top concurrency risk; the
  counting-semaphore semantics make the `-2` → `fixate_wait_for_data` retry safe in the common case,
  but the EOF-on-last-chunk corner is not provably wakeup-safe. Worth the native semaphore-contract
  audit it asks for.
- **PERMISSIVE corrupt-row semantics**: `write_corrupt_row` nulls every non-corrupt field; Spark CSV
  PERMISSIVE preserves the fields it *could* parse. This is a likely correctness divergence not
  currently tracked (see §6.10).

---

## Top priorities

1. C1 — pushed integer filter range-check divergence (silent wrong rows).
2. D1 — per-file limit + trailer interaction can drop trailer rows under `LIMIT`.
3. E2 — oversize record aborts the whole task regardless of parse mode.
4. §6.10 — PERMISSIVE corrupt-row field preservation vs Spark CSV.
5. D4 — unbounded native-arena leak on a stuck background reader (long-lived executors).
