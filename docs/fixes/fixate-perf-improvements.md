# Fixate Spark — Performance Improvements

**Audience:** an LLM coding agent with repo access at the project root
(`io.codeberg.hectormiguel1.spark.fixate/`).

**Scope of this document.** Performance-only changes. Items already covered
in `fixate-remediation-spec.md` (the correctness/hygiene spec) are noted
but not re-described here — see references like *covered: P1-1*.

**Why a separate doc.** The remediation spec is about making the code
correct and the README honest. This document is about making the code
*fast* — orthogonal goals that are best tracked separately so you can ship
correctness fixes without waiting on the perf work, and vice versa.

**Format.** Each item has a stable ID (T1/T2/T3 = tier 1/2/3), the affected
files, the current behavior, the proposed change with concrete code or
configuration sketches, the expected impact, and a measurement plan. Tiers
roughly correspond to ROI/effort ratio:

- **Tier 1** — high gain, low risk, mostly mechanical. Do these first.
- **Tier 2** — meaningful gains, real implementation work, low to moderate risk.
- **Tier 3** — research-grade or invasive. Worth pursuing once 1 and 2 land
  and you have measurements to justify the cost.

**Hard rule.** Every perf change must be backed by a measurement. If a
change makes the code less readable without showing a measurable
improvement in `PerformanceBenchmark.scala`, revert it. Benchmark before
and after.

---

## Methodology

Before touching anything in this document:

1. **Baseline.** Run `make benchmark BENCHMARK_SIZE=3` and capture
   `PerformanceBenchmark` output. Save it as
   `benchmarks/baseline-<date>.txt` in the repo.
2. **Isolate.** Disable Spark's adaptive query execution
   (`spark.sql.adaptive.enabled=false`) and broadcast join thresholds for
   benchmark runs so changes aren't masked by query planning differences.
3. **Profile.** Run with `async-profiler` attached
   (`-agentpath:/path/to/libasyncProfiler.so=start,event=cpu,file=profile.html`).
   Look at the flame graph before deciding what's worth optimizing — the
   per-column cycle telemetry the engine already collects is a useful
   first cut, but don't trust it over a real profiler.
4. **One change at a time.** Bench between each commit. Bundling
   optimizations makes regression bisection painful.
5. **Re-run with realistic data.** The default benchmark schema in
   `BenchmarkSchema.scala` may not match your hot use case. Add a custom
   schema entry for representative production data and bench against it.

---

## Tier 1 — high gain, low risk

### T1-1. Reduce per-row `mem.zero` work

**File:** `fixate-core/src/unsafe_row.odin`

**Procedure:** `row_writer_init` (lines 14–25).

**Current behavior.** On every row, the writer zeroes `current_var_offset`
bytes (null bitset + fixed section). For a wide schema this can be hundreds
of bytes per row, even when most fields will be overwritten by the parser
anyway.

**Change.** Skip zeroing the fixed section entirely. The parser writes
every fixed slot during normal parsing (either a value via
`row_writer_write_*` or an explicit null via `row_writer_write_null`). Only
the null bitset needs initial zeroing, because some bits may be set by
`write_null` and others left clear by `clear_null`.

Reduce the `mem.zero` call to:

```odin
if writer.null_bitset_size > 0 {
    mem.zero(raw_data(buffer), writer.null_bitset_size)
}
```

Add a debug-only assertion (compile-time-removable in release builds) that
every field gets written exactly once per row, to catch missed writes
during development.

**Expected impact.** 5–15% throughput on wide schemas (50+ columns). On
narrow schemas the win is smaller but still positive.

**Measurement.** Bench against the 30-column benchmark schema. Compare
column-cycle totals before/after — `commit_output_slot` time should drop.

---

### T1-2. Memoize the blueprint walk into a flat parse schedule

**Files:**
- `fixate-core/src/blueprint.odin` (add new struct)
- `fixate-core/src/main.odin` (build the schedule at init)
- `fixate-core/src/writer_helpers.odin` (consume the schedule)

**Current behavior.** `parse_recursive_field` walks the recursive
`FieldDefinition` tree for every row. For a flat schema (no nested
structs/arrays) the recursion is wasted; for a nested schema it still
re-traverses the same pointers per row.

**Change.** During engine init, flatten the blueprint into an array of
parse instructions:

```odin
ParseInstruction :: struct {
    type_code:    FieldType,   // from the enum introduced in remediation P2-3
    src_offset:   u32,         // offset into the source record
    src_length:   u32,         // length of the source field
    dst_field:    u32,         // field index in the output row writer
    precision:    u8,          // for decimals
    scale:        u8,
    true_value:   []u8,        // for booleans
    nested_count: u32,         // 0 if not nested; else number of sub-instructions
    nested_start: u32,         // index into the schedule array for nested
}

ParseSchedule :: struct {
    instructions: []ParseInstruction,
    top_level_count: u32,
}
```

Build this once in `fixate_initialize` after `engine_blueprint_init`. The
per-row parsing loop becomes:

```odin
for i in 0..<schedule.top_level_count {
    inst := &schedule.instructions[i]
    parse_field_flat(engine, record, inst, writer)
}
```

`parse_field_flat` dispatches on `inst.type_code` with no pointer chasing.
Nested types recursively call into the schedule using `nested_start` /
`nested_count`.

**Expected impact.** 3–8% throughput on flat schemas, more on schemas with
nested structs/arrays. Removes a layer of indirection from the hottest
loop and improves L1 i-cache behavior.

**Measurement.** Compare `col_parse_cycles` totals before/after. Confirm
that flattened dispatch reduces per-column overhead uniformly across
columns (no column-specific regression).

---

### T1-3. Use `Linker.Option.critical(true)` for `fixate_next_row`

**File:** `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/NativeLibLoader.scala`

**Lines:** the `downcallHandle` for `fixate_next_row` (lines 152–159).

**Current behavior.** Standard downcalls do thread-state transitions
(equivalent to JNI's `GetPrimitiveArrayCritical` discipline) on entry/exit.
For a function called once per row this overhead is significant.

**Change.** Mark the downcall as critical:

```scala
val fixate_next_row: MethodHandle = linker.downcallHandle(
  findAddress("fixate_next_row"),
  FunctionDescriptor.of(
    ValueLayout.ADDRESS,
    ValueLayout.ADDRESS,
    ValueLayout.ADDRESS
  ),
  Linker.Option.critical(true) // allow heap segment access; no thread transition
)
```

The contract for critical downcalls is: the callee must not block, must
not call back into Java, and must not run long enough to delay GC. The
current `fixate_next_row` *does* block in `sync.sema_wait` when it stalls
on input — **this is incompatible with `critical(true)`**.

So this change is gated on T2-3 (non-blocking next_row with explicit poll
return) or a refactor that hoists the blocking wait out of the hot path.
Track them together.

Same logic applies to other potentially frequent downcalls — but
`fixate_next_row` is by far the hottest, so start there.

**Expected impact.** 2–5% throughput once the blocking-wait constraint is
resolved.

**Measurement.** Microbenchmark the downcall overhead in isolation (call
a no-op native fn 10M times with and without `critical(true)`).

---

### T1-4. Pre-touch (fault-in) the arena pages at init

**File:** `fixate-core/src/main.odin`

**Procedure:** end of `fixate_initialize` (around line 339).

**Current behavior.** The arena is allocated lazily — the OS commits pages
only on first access. The first parse on each new page incurs a page
fault, visible as a latency spike at the start of a partition read.

**Change.** Walk the arena memory in 4 KiB strides and read one byte from
each page during init. This forces the kernel to commit physical pages
upfront, paid as a single deterministic cost instead of a series of
unpredictable spikes during parsing.

```odin
pre_touch_arena :: proc(arena_ptr: rawptr, arena_size: int) {
    page_size :: 4096
    p := transmute([^]u8)arena_ptr
    i := 0
    for i < arena_size {
        // Read-modify-write to make sure the page is allocated, not just COW-mapped
        p[i] = p[i]
        i += page_size
    }
}
```

Call this after the arena is allocated. Add a config flag
(`pre_touch_arena`, default true) so it can be disabled on memory-pressured
systems where the upfront commit isn't desired.

**Expected impact.** Removes a P99 latency spike at start-of-partition;
throughput unchanged on long reads. Most valuable when many small
partitions are read in sequence.

**Measurement.** Plot per-row latency for the first 10k rows of a
partition. The current implementation shows a spike around row 1; after
this change the curve should be flat.

---

### T1-5. Use `#no_bounds_check` on the inner parse loops

**File:** `fixate-core/src/writer_helpers.odin`

**Procedures:** `parse_int_fast`, `parse_long_fast`, `parse_decimal_fast`,
`trim_space_bytes`, the digit-accumulation loops inside each.

**Current behavior.** Odin inserts bounds checks on every `s[idx]` access.
In a tight digit-accumulation loop this is a measurable per-byte
overhead.

**Change.** Wrap the hot loops in `#no_bounds_check`:

```odin
parse_int_fast :: proc(s: []u8) -> (val: i32, ok: bool) {
    #no_bounds_check {
        // ... existing body
    }
}
```

This is only safe *after* P0-2 from the remediation spec (overflow
detection) has landed and after a code review confirms every index in the
loop is provably in-bounds. Add comments explaining the manual bounds
guarantees so future maintainers don't accidentally introduce an OOB read.

**Expected impact.** 2–6% throughput on parse-heavy workloads (many
numeric columns).

**Measurement.** Microbenchmark each parser in isolation against a 1M-row
synthetic dataset. Confirm in `objdump` that the bounds-check branches
are gone from the hot loop.

---

### T1-6. Larger default ring buffer and I/O buffer sizes

**Files:**
- `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/FixatePartitionReader.scala`
  (line 81: `ioBufferSize = 524288`)
- `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/FixatePartitionReader.scala`
  (line 412: default `rb1_size = 65536`)

**Current behavior.** Defaults are 512 KiB I/O buffer and 64 KiB ring
buffer. For modern SSD/network reads these are small enough to make the
producer stall waiting for the consumer.

**Change.** Defaults to 4 MiB I/O buffer and 1 MiB ring buffer. Both must
be configurable for memory-constrained environments. Update the
`FixateMemoryEstimator` to reflect the new defaults.

```scala
ioBufferSize = options.getOrDefault("io_buffer_size", "4194304").toInt   // 4 MiB
val rb1Size = options.getOrDefault("rb1_size", "1048576").toLong         // 1 MiB
```

**Expected impact.** 5–20% throughput on large files, especially on
network filesystems (S3, HDFS) where syscall amortization matters more.

**Measurement.** Bench against a 10 GB file on the slowest backing storage
in the test matrix (typically S3). Track `rb1_full_stalls_count` — it
should drop.

---

### T1-7. Cache `field_count`-derived constants in the row writer

**File:** `fixate-core/src/unsafe_row.odin`

**Procedure:** `row_writer_init`.

**Current behavior.** `null_bitset_size` is recomputed every
`row_writer_init` call. The blueprint is fixed for the engine's lifetime,
so for the main blueprint this value is invariant across rows.

**Change.** Store `null_bitset_size` and the initial `current_var_offset`
in `EngineInstance` alongside `max_row_size`. In `row_writer_init`, set
these from the cached values instead of recomputing.

For nested struct/array writers this caching doesn't apply (they vary by
nesting context), so the optimization is main-row-only.

**Expected impact.** Sub-1% throughput — small but free. Bundle with
other Tier 1 items.

**Measurement.** Confirm no regression. Don't pursue this as a standalone
change.

---

### T1-8. Branch prediction hints in hot paths

**Files:** `fixate-core/src/writer_helpers.odin` (parser hot loops),
`fixate-core/src/main.odin` (`fixate_next_row` loop).

**Current behavior.** The error/EOF/destroy paths are checked in every
loop iteration with no hint to the compiler about which branch is the
common case.

**Change.** Use `intrinsics.expect` to mark the no-error, no-EOF,
no-destroy paths as expected. Example for the `parse_int_fast` loop:

```odin
for idx < len(s) {
    c := s[idx]
    if intrinsics.expect(c >= '0' && c <= '9', true) {
        accum = accum * 10 + i32(c - '0')
        has_digits = true
        idx += 1
    } else {
        break
    }
}
```

In `fixate_next_row`, hint `engine.destroy_requested = false`,
`engine.error_flagged = false`, and `unread > 0` as the common cases.

**Expected impact.** 1–3% throughput. The compiler usually figures these
out, but the hints make the assumption explicit and survive aggressive
inlining.

**Measurement.** Bundle with other Tier 1 items; not worth measuring in
isolation.

---

### T1-9. Reduce downcall overhead with a polling status field

**Files:**
- `fixate-core/src/main.odin`
- `fixate-spark/.../FixatePartitionReader.scala`
- `Layouts.scala`

**Current behavior.** Several status-check downcalls happen per partition
(`fixate_get_metrics`, `fixate_get_column_cycles`). Each is a separate
state transition.

**Change.** Expose a single off-heap status struct via
`fixate_get_status_address`, returning a pointer to a struct laid out for
direct memory reads from Scala. The Scala side reads fields via
`MemorySegment.get(...)` with no downcall.

This is a one-time win at close time, but it cleans up the API. Bundle
with T2-3 below.

**Expected impact.** Negligible on throughput; helpful for fine-grained
metrics polling.

---

## Tier 2 — significant gains, moderate work

### T2-1. Columnar batch reader (`ColumnarBatch` / `PartitionReader[ColumnarBatch]`)

**Files:**
- `fixate-spark/.../DataSource.scala`
- `fixate-spark/.../FixatePartitionReader.scala`
- `fixate-core/src/unsafe_row.odin` (new emitter mode)
- `fixate-core/src/main.odin` (new entry point)

**Current behavior.** The reader emits one `UnsafeRow` per `next()` call.
For columnar downstream operators (Photon, native execution engines,
Parquet write), Spark prefers a `ColumnarBatch` containing column vectors.

**Change.** Implement `Scan.toBatch` to support
`PartitionReader[ColumnarBatch]` in addition to the existing row-at-a-time
path. Spark picks the columnar path automatically when downstream operators
support it.

Native side: add `fixate_next_batch :: proc "c" (engine, batch_size,
out_columns_ptr, out_row_count: ^i32) -> rawptr` that writes up to
`batch_size` rows column-by-column into a pre-allocated columnar layout.
Each column is a contiguous fixed-stride array (no row interleaving), so
SIMD can stream through it.

Scala side: wrap the columnar buffers in `OnHeapColumnVector` or
`OffHeapColumnVector` and assemble a `ColumnarBatch`.

This is a significant refactor of the native parser; isolate it in a new
file (`columnar_batch.odin`) so the row path keeps working.

**Expected impact.** 30–100% throughput when downstream operators support
columnar input. Some workloads will run unchanged because Spark falls
back to row-at-a-time after a non-columnar shuffle or aggregation.

**Measurement.** Bench the full pipeline `df.write.parquet(...)` —
columnar input shaves the row-to-column conversion. Bench
`df.count()` and `df.filter().count()` for filter-pushdown interaction.

---

### T2-2. SWAR-accelerated digit parsing for known-width fields

**File:** `fixate-core/src/writer_helpers.odin` (new procedure).

**Current behavior.** `parse_int_fast` scans byte-by-byte. For a known-width
field (e.g. a 9-digit fixed-width ZIP+4) this is wasteful — the
SIMD-within-a-register (SWAR) trick can parse 8 digits in a handful of
arithmetic ops.

**Change.** Add a specialized parser keyed on width. The classic 8-digit
SWAR pattern:

```odin
// Parses exactly 8 ASCII digits as a u32. Assumes input is 8 bytes of '0'..'9'.
parse_8_digits_swar :: #force_inline proc(s: ^u64) -> u32 {
    chunk := s^
    chunk -= 0x3030_3030_3030_3030
    // Convert pairs of digits
    lower := (chunk & 0x000f_000f_000f_000f) * 10 + ((chunk >> 8) & 0x000f_000f_000f_000f)
    chunk = lower
    // ... combine pairs into nibbles of 4, then bytes of 100s, then final
    upper := (chunk & 0x0000_007f_0000_007f) * 100 + ((chunk >> 16) & 0x0000_007f_0000_007f)
    return u32((upper & 0xffff) * 10000 + (upper >> 32))
}
```

Use it from `parse_int_fast` when `field_length` is 8 or 16 (combine two
8-digit chunks). For widths between 8 and 18 use 8-digit SWAR plus a tail
loop.

For columns where every row has the same width (which is *all* of them in
fixed-width parsing!) this is the right specialization. The schedule
introduced in T1-2 carries `src_length` per field, so the dispatcher can
pick the SWAR path at no per-row cost.

**Expected impact.** 20–50% throughput on numeric-heavy schemas with
8–16 digit integer fields. Smaller gains on shorter or longer fields.

**Measurement.** Microbenchmark `parse_int_fast` against `parse_8_digits_swar`
on synthetic 8-digit input. End-to-end bench with a numeric-heavy schema.

References: Daniel Lemire's blog has battle-tested implementations of
SWAR digit parsing; cite them in comments so future maintainers can
follow up.

---

### T2-3. Batched `fixate_next_row` — return N rows per downcall

**Files:**
- `fixate-core/src/main.odin` (new entry point)
- `fixate-spark/.../FixatePartitionReader.scala` (new consumer loop)
- `Layouts.scala` (new output descriptor)

**Current behavior.** `fixate_next_row` returns one row per downcall.
Even with `critical(true)` (T1-3), one downcall per row caps throughput.

**Change.** Add `fixate_next_rows(engine, max_rows, out_rows_ptr, out_count)`
that parses up to `max_rows` rows into an array of (address, size) pairs
in shared off-heap memory. The consumer pulls all of them with a single
downcall.

This also enables `critical(true)` cleanly: the engine returns as soon as
it has any rows (or hits EOF/error), so it never blocks for long. If no
rows are available and EOF isn't reached, return zero — the caller polls
or waits.

Pair with a small Scala-side wait loop:

```scala
private val rowBatch = arena.allocate(Layouts.RowBatchLayout, MAX_BATCH)
private var batchIdx = 0
private var batchSize = 0

override def next(): Boolean = {
  if (batchIdx >= batchSize) {
    batchSize = NativeLibLoader.fixate_next_rows.invoke(
      engineHandle, MAX_BATCH, rowBatch, outSizeSegment
    ).asInstanceOf[Int]
    batchIdx = 0
    if (batchSize == 0) return false // EOF
  }
  val rowEntry = rowBatch.asSlice(batchIdx * 16, 16)
  val rowAddr = rowEntry.get(ValueLayout.JAVA_LONG, 0)
  val rowSize = rowEntry.get(ValueLayout.JAVA_INT, 8)
  reusableRow.pointTo(null, rowAddr, rowSize)
  batchIdx += 1
  true
}
```

Note: this requires the engine to keep N row buffers alive simultaneously
(not just one), since the consumer reads them lazily. Either pre-allocate
a ring of N row buffers or have the consumer copy out before requesting
the next batch — pick one and document the choice.

**Expected impact.** 10–25% throughput. Larger when combined with T1-3
(critical downcall) since the per-call overhead becomes amortizable.

**Measurement.** Vary `MAX_BATCH` from 1 to 1024 and chart throughput.
There's a knee — find it on your hardware.

---

### T2-4. Filter-first parsing as the default architecture for filtered scans

**Files:**
- `fixate-core/src/writer_helpers.odin`
- New: `fixate-core/src/filter_eval.odin`
- New: `fixate-core/src/null_detect.odin`
- `fixate-core/src/main.odin` (init + per-row dispatch)

**Position.** This is not an opportunistic optimization layered on top of
the existing parser — it is the **default behavior** whenever pushdown
filters are present. The existing parse-then-filter path is preserved
only as a fallback for unselective filters (see the adaptive switch
below). The remediation spec's filter-pushdown work (P3-3 / P3-4) and
this perf item must be implemented together; the filter-first
architecture is *how* pushdown is supposed to pay off.

**Current behavior.** When pushdown filters are present, the engine
parses the full row, then evaluates filters, then either emits or
drops. The work of parsing dropped columns is wasted, and — critically
for null filters — the null bitset doesn't exist until the row is
fully written, so any null check requires the full parse.

**Change.** During init, partition fields into (a) **filter columns**
referenced by any pushdown filter, and (b) **payload columns** that only
appear in the output. Per row:

1. Locate the filter columns' raw byte slices in the record.
2. Evaluate filters directly against the raw bytes via a precompiled
   predicate (see "Null-detection sub-engine" and "Value predicates"
   below). For most predicates this avoids touching the type parser.
3. If the row fails any filter, advance to the next record without
   writing anything to the output `UnsafeRow`.
4. If the row passes, parse the remaining columns into the output row,
   reusing any values cached from step 2 (see "Cache pass-through" below).

#### Null-detection sub-engine

**Why this is its own component.** In the filter-first model, the output
`UnsafeRow` does not exist yet at filter-eval time — there is no null
bitset to inspect. `IsNull` and `IsNotNull` therefore have to be
evaluated from the raw input bytes, and the implementation depends on
which null-detection mode is configured. The existing engine already
supports three modes via `EngineConfig`; the sub-engine combines them
into a single per-field predicate.

| Mode | Activation | Raw-byte evaluation |
|---|---|---|
| `blank_as_null` | `EngineConfig.blank_as_null = true` | SIMD scan field bytes for any non-whitespace lane. All-whitespace = null. |
| `null_guard` sentinel | `EngineConfig.null_guard_len > 0` | Trim leading/trailing whitespace, byte-compare against the sentinel. Length mismatch = early no-match. |
| `zero_numerics_as_null` | `EngineConfig.zero_numerics_as_null = true`, numeric field types only | Scan for any byte that isn't `'0'` or whitespace (allow `'.'` for decimals, `'-'`/`'+'` for signed). All-zeros-and-whitespace = null. |

For each field with an active `IsNull` or `IsNotNull` filter, compose a
predicate from the modes enabled at init time and store it in the field's
filter descriptor. Order checks cheapest-first (`blank_as_null` →
`null_guard` → `zero_numerics_as_null`) and short-circuit on the first
match. The predicate is a function pointer in `EngineInstance` so
dispatch is one indirect call per row per filter column.

Concrete signature:

```odin
NullPredicate :: #type proc(bytes: []u8, config: ^EngineConfig) -> bool

build_null_predicate :: proc(
    config: ^EngineConfig,
    field_type: FieldType,
) -> NullPredicate
```

The composed predicate is built once per filter column at init.
`IsNull` matches when the predicate returns true; `IsNotNull` matches
when it returns false. No type parsing happens in either case.

#### Value predicates

For `EqualTo`, `LessThan`, `In`, etc., evaluate against raw bytes when
the type permits cheap raw-byte compare:

- **Strings.** Trim trailing whitespace (and leading, if configured),
  then `mem.compare`. No allocation. `In` becomes a loop of compares,
  or a SIMD parallel compare for short fixed-width strings (see T3-1).
- **Integers.** Run `parse_int_fast` / `parse_long_fast` on the field
  slice, then numeric compare. Cache the parsed value (see below) in
  case the row passes.
- **Decimals.** Run `parse_decimal_fast` once, compare against the
  literal's unscaled-i128 representation. Cache.
- **Booleans.** Byte-compare the slice against the configured
  `true_value` and the standard `false` representations.

#### Cache pass-through

When a filter column's value is needed both for filter eval and for
the output row, computing it twice is wasteful. Add a tiny per-row
cache keyed by field index:

```odin
FilterValueCache :: struct {
    populated: u64,           // bitmask: bit i set means cache[i] is valid
    values:    [^]ParsedValue, // sparse, sized to filter_count
}

ParsedValue :: struct #raw_union {
    i:     i32,
    l:     i64,
    d:     i128,
    str:   []u8,
    is_null: bool,
}
```

In the filter-eval pass, parse each filter column once and store the
result. In the full-row pass, the parser checks the cache before re-
parsing. The cache is reset by setting `populated = 0` between rows.

For unselective filters (most rows pass), this cache is the difference
between filter-first being a small overhead and a small win even when
selectivity is low. For selective filters (most rows fail), the cache
sees few hits but its overhead is one bitset check, so it's still net
positive.

#### Adaptive selectivity switch

After observing `OBSERVE_ROWS` rows (default 1024), compute
`drop_rate = dropped / seen`. If `drop_rate < UNSELECTIVE_THRESHOLD`
(default 0.2), switch to the legacy single-pass parse-then-filter mode
for the remainder of the partition — the filter overhead isn't paying
off. Switch back if the observed rate changes (re-measure every 16k
rows).

Make the constants tunable via options:
`filter_first_observe_rows`, `filter_first_unselective_threshold`,
`filter_first_disable` (force off for debugging).

#### Interaction with IN-list filters

IN-list pushdown becomes especially powerful in filter-first mode:
parse the field once, broadcast into a SIMD register, compare against
multiple pre-loaded candidate vectors, any-true reduction tells you
whether to keep. For lists of more than a handful of values this is
much faster than per-row compare loops. See T3-1 for the SIMD details
and remediation P3-4 for the wire format.

**Expected impact.**

- Highly selective filter (drop 90%+) on a few filter columns: 3–5×
  throughput vs full-row-then-filter.
- Moderately selective (50%): 1.3–2× throughput.
- Unselective (drop < 20%): roughly break-even with the cache, slight
  regression without it. The adaptive switch backs off automatically.
- `IsNotNull` filters on otherwise-mostly-null columns: near-trivial,
  often dominated by I/O.

**Measurement.** Extend `PerformanceBenchmark` with filter scenarios at
1%, 10%, 50%, 90%, 99% selectivity, against both numeric equality and
`IsNotNull`. Plot throughput vs selectivity. Confirm the adaptive
switch kicks in at the configured threshold.

---

### T2-5. Memory-mapped I/O for local files

**Files:**
- `fixate-spark/.../FixatePartitionReader.scala` (`startBackgroundReader`)
- Or skip the background reader entirely for local mmap

**Current behavior.** Even for files on local disk, the reader thread does
`InputStream.read(...)` in 4 MiB chunks and copies bytes through a Java
heap buffer into the off-heap ring buffer. Two copies, plus syscall
overhead.

**Change.** Detect local-filesystem files (`fs.getScheme == "file"`) and
take a mmap fast path: `FileChannel.map(MAP_RO, 0, fileSize)` returns a
`MappedByteBuffer` over the file. Treat this as the input to a slimmed-down
chunk pusher that copies directly from the mapped region to the ring
buffer (or even skips the ring buffer for non-GZIP files).

For GZIP files (the file signature is `1f 8b`) mmap is still useful — the
decompressor can read from the mapped region directly via `next_in`.

```scala
val isLocalFile = fs.getScheme == "file"
if (isLocalFile) {
  val fc = FileChannel.open(Paths.get(path.toUri), StandardOpenOption.READ)
  val mapped = fc.map(FileChannel.MapMode.READ_ONLY, 0, fc.size())
  // Push mapped region to ring buffer in chunks
} else {
  // Existing InputStream-based reader
}
```

Tell the OS the access pattern is sequential:
`madvise(addr, length, MADV_SEQUENTIAL)`. JDK doesn't expose this directly
— call via FFM.

**Expected impact.** 10–30% throughput on local file reads. Eliminates
the heap-to-off-heap copy and reduces page-cache pressure.

**Measurement.** Bench reads of a 10 GB local file with and without mmap.
Watch RSS — mmap should keep memory use lower since pages are reclaimable.

---

### T2-6. Pipelined decompress + parse

**Files:**
- `fixate-core/src/main.odin`
- `fixate-core/src/parser_thread.odin`

**Current behavior.** Inside `fixate_next_row`, the loop is:
1. Try to parse from `local_buf`.
2. If empty, decompress more into `local_buf`.
3. Repeat.

Decompression and parsing are serialized on the Spark task thread.

**Change.** Run decompression on a dedicated thread that fills `local_buf`
(or a small ring of decompressed buffers). The parse loop reads from it.
This is the architecture the README claims and the FixateMemoryEstimator
comments reference as "previously merged" — consider whether it's worth
unmerging now that the rest of the code is more mature.

Trade-off: an extra thread per partition adds context-switch overhead and
makes shutdown more complex (P2-7 already deals with this fragility).
Only re-introduce the parser thread if profiling shows decompression as
a bottleneck (which it usually is for GZIP — zlib-ng achieves around
300–500 MB/s on a single core).

**Expected impact.** Up to 2x on highly compressed GZIP files where
decompression dominates parsing.

**Measurement.** Bench a 1 GB heavily-compressed GZIP (e.g. >10x
compression ratio). Watch `rb2_empty_stalls_*` — high values indicate
the parser is waiting for decompress.

---

### T2-7. Replace `info.cpu_features()` lookup with `@(init)` package var

Already covered: see remediation P1-3. Listed here for completeness because
it's a perf change.

---

### T2-8. Cache-line-pad the ring buffer header

Already covered: see remediation P1-4. Listed here because the padding
specifically targets false-sharing perf.

---

## Tier 3 — larger scope / speculative

### T3-1. SIMD filter evaluation across N candidate values

**Use case.** IN-list filter with 8+ values, evaluated inside the
filter-first pass (T2-4). Each row's filter column is parsed once and
compared against the candidate set in a small number of SIMD ops.

**Sketch.** At init, sort the IN-list values and pack into SIMD vectors:
`simd.i32x8` for ints, `simd.i64x4` for longs. Per row, after parsing
the filter column, broadcast its value into a vector of the same lane
type, lanes-eq compare against each candidate chunk, OR the masks, any
non-zero bit means a match. For lists longer than one SIMD vector, loop
across vectors with early-exit on first match.

For string IN-lists, the comparison is fixed-width-byte vector compare
when all candidates share a length, with a fallback to a length-indexed
hash table for variable-length cases.

Tie-in with the null sub-engine (T2-4): if the field is null per the
configured null modes, the IN comparison short-circuits to no-match for
a non-null IN-list literal, and to match for a list containing `null`.

**Expected impact.** 5–20% on IN-list-heavy queries with lists between
8 and ~64 values. Above ~64 values, switch to the Bloom filter path
(T3-2). Below 8 values, the scalar loop is already fast enough that
SIMD setup overhead breaks even.

**Risk.** Adds complexity. Land T2-4 and remediation P3-4 first so the
filter-first plumbing exists; this is a drop-in replacement for the
scalar candidate loop in that code path.

---

### T3-2. Bloom filter pushdown for very large IN lists

**Use case.** IN list with thousands of values (typical when injected
from a broadcast hash join).

**Sketch.** Build a Bloom filter on the Spark driver, ship it as a
`FilterDefinition` of type `Bloom`, evaluate per row in the engine. False
positives are filtered out by Spark's post-scan filter, so correctness is
preserved.

**Expected impact.** Order of magnitude faster than linear scan for
large IN lists, at the cost of false-positive overhead.

**Dependency.** Spark's `BloomFilter` (`org.apache.spark.util.sketch`) is
the natural shape. Serialize it as bytes and rebuild on the native side
with matching hash functions.

---

### T3-3. AVX-512 / NEON vectorized field extraction

**Use case.** Wide schemas where the bottleneck is field extraction
(copying `[offset..offset+length]` slices into the parsers).

**Sketch.** With AVX-512 `vpgatherdd` / `vpgatherqq`, gather multiple
fields' bytes into vector registers in one instruction. With ARM SVE,
similar gather support exists on newer cores.

**Expected impact.** Moderate. Mostly useful for very wide (100+ column)
schemas. Limited portability — keep behind a feature flag like the
existing AVX2 path.

---

### T3-4. Profile-Guided Optimization (PGO) build

**Use case.** Squeeze the last 5–10% out of the native engine.

**Sketch.** Build Odin with `-pgo-instrument`, run the benchmark to
collect a profile, rebuild with `-pgo-use` against the profile.

**Tool support.** Odin's PGO support varies by version. Check
`odin build --help` for the current state.

**Expected impact.** 5–15% throughput. Distinct from generic
`-o:speed` optimization.

**Cost.** Adds a build step. Profiles need refreshing when hot code
changes.

---

### T3-5. Multi-threaded decompression of concatenated GZIP streams

**Use case.** A file is multiple concatenated GZIP streams (the parser
already handles this serially — see the relevant test in `FixateSpec`).
Each stream can be decompressed independently if you locate stream
boundaries.

**Sketch.** A pre-pass scans the file for `1f 8b` magic bytes (with care
to avoid false positives mid-stream — GZIP doesn't actually allow you to
locate boundaries without partial decompression of headers). For files
that *are* known to be concatenated multi-stream gzips (e.g. produced by
`pigz` or `cat a.gz b.gz > both.gz`), this is a 4–8x win on
decompression.

**Expected impact.** 2–8x on multi-stream files. No gain on single-stream
gzips.

**Risk.** Mis-detecting stream boundaries leads to corruption. Add this
behind an explicit opt-in option (`parallel_gzip_streams = true`).

---

### T3-6. Schema-reorder advisor

**Use case.** The per-column cycle telemetry already exists. Use it to
detect schemas where reordering columns (cold columns last) would
improve cache behavior.

**Sketch.** On close, if the slowest 5 columns are early in the parse
schedule, log a recommendation: *"Reordering schema to place columns X,
Y, Z last could improve throughput by ~N%"*. This is purely advisory; the
user controls the schema.

**Expected impact.** N/A — it's a recommendation engine, not a code
change. The cumulative impact comes from users acting on the advice.

---

### T3-7. Replace zlib-ng with libdeflate for non-streaming GZIP

**Use case.** Files that fit in memory and don't need streaming
decompression.

**Sketch.** `libdeflate` is 2x faster than zlib-ng on whole-file
decompression but doesn't support streaming. For files under a configured
threshold (say 256 MB), mmap the whole file and decompress with libdeflate.

**Expected impact.** 50–100% on full-file decompression of bounded-size
files.

**Cost.** Adds a second decompression dependency and code path.

---

## Measurement infrastructure

To accept any of these changes you need reliable benchmarks. The existing
`PerformanceBenchmark.scala` is a good start; the following improvements
make it a stronger gate.

### M-1. Per-component cycle breakdown

The engine already emits per-column cycle counters. Add per-phase
counters:

- decompress
- field extract
- field parse (broken out per type code)
- writer commit
- filter eval
- downcall overhead (measured on the Scala side via System.nanoTime
  brackets)

Surface these in the benchmark output as a table.

### M-2. Variance and run count

Run each benchmark configuration 5+ times. Report mean, p50, p99. A 2%
"improvement" on one run is noise.

### M-3. Reproducible benchmark dataset

`BenchmarkDataGenerator.scala` generates random data each run. Seed the
RNG with a fixed value and persist the generated file to disk so runs are
comparable.

### M-4. CI perf regression gate

Once the benchmark is reliable, add a CI job that runs it on every PR
against a baseline and fails if p50 throughput regresses by more than 5%
(or whatever the noise floor is). Cache the baseline file in the repo.

### M-5. JMH for microbenchmarks

For tight loops like `parse_int_fast` vs `parse_8_digits_swar`, use JMH
(Java Microbenchmark Harness) on the Scala side with a JNI call into the
native function. The full Spark benchmark is too noisy for sub-percent
differences.

---

## Out of scope

The following are perf-adjacent but not pursued here:

- Native code generation from the Spark plan (would obviate the entire
  parser).
- Distributed shuffle perf (orthogonal to the reader).
- Skipping decompression for ranges of the file based on a sparse index
  (would require a custom file format with an index sidecar).
- GPU offload of parsing.
