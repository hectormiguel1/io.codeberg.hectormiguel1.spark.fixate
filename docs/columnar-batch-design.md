# Columnar (`ColumnarBatch`) Output Path — Design

Status: design / proposal (no code yet)
Author: architecture exploration
Date: 2026-05-24

> All Mermaid diagrams in this document use the repo-wide dark-mode theme convention
> (`%%{init: {'theme':'dark'}}%%` plus the shared `classDef` palette — purple-fill `green`,
> green-fill `blue`, blue-fill `orange`, all with `color:#f1f5f9` light text) so contrast
> holds on dark backgrounds, matching `docs/design.md`, `docs/component_architecture.md`,
> and `docs/api_design.md`.

---

## 0. Executive summary

The Fixate reader emits one `UnsafeRow` at a time (`FixatePartitionReader.next` /
`FixatePartitionReader.get`, `FixatePartitionReader.scala:367` / `:498`). Spark's
whole-stage-codegen consumes those rows one at a time and **cannot vectorize**. All three
audits flag a columnar (`ColumnarBatch`) output path as the single largest untapped perf
lever (`docs/audits/audit-opus.md:242`, `docs/audits/audit-sonnet.md:356`,
`docs/audits/audit-haiku.md:267`).

**Recommended approach:** Add a columnar output path **gated behind a `columnar` option,
default off**, exposed via `SupportsColumnarReads` on `FixateScan` (currently
`extends Scan with SupportsReportStatistics with SupportsRuntimeV2Filtering`,
`FixateScan.scala:42`) plus `PartitionReaderFactory.createColumnarReader`
(the factory currently overrides only `createReader`, `FixatePartitionReaderFactory.scala:41`).
Phase it in:

- **Phase 1 — Scala-side transpose (validation):** keep the native engine writing
  row-wise `UnsafeRow`s exactly as today; in a new `FixateColumnarPartitionReader` drain the
  existing `fixate_next_rows` batch (`main.odin:485`) and transpose into `OnHeapColumnVector`s.
  Validates the whole Spark API surface and correctness with **zero native change**. Expected
  upside is small or negative for the scan itself (extra copy), but it unblocks downstream
  vectorized operators and de-risks Phases 2–3.
- **Phase 2 — native column-wise write (the win):** add a column-write export in the engine
  that parses directly into Spark-`OffHeapColumnVector`-compatible buffers (values array +
  validity-per-row per fixed-width column), backed by the existing Panama arena. This removes
  the per-row `UnsafeRow` assembly and the row→column transpose. This is where the perf comes
  from.
- **Phase 3 — variable-width + nested:** `String` (data/offset/length), `Decimal(p>18)`,
  arrays/structs in columnar form.

**Top 3 touch-points (verified anchors):**
1. `FixateScan` (`FixateScan.scala:31`, `extends Scan with SupportsReportStatistics with SupportsRuntimeV2Filtering` at `:42`) + `FixatePartitionReaderFactory`
   (`FixatePartitionReaderFactory.scala:21`, `extends PartitionReaderFactory` at `:33`) — opt
   into columnar via `SupportsColumnarReads` / `createColumnarReader`.
2. A new `FixateColumnarPartitionReader extends PartitionReader[ColumnarBatch]` (sibling of
   `FixatePartitionReader.scala`) owning `WritableColumnVector[]` + a reused `ColumnarBatch`.
3. Native: a new `fixate_next_batch_columnar` C-ABI export in `main.odin` (sibling of
   `fixate_next_rows`, `main.odin:484–537`) plus a column-write path beside
   `parse_field_flat` (`writer/field_parsers_flat.odin:224`) that writes by column instead of
   through `UnsafeRowWriter` (`writer/unsafe_row.odin:16`).

**Expected perf upside:** The full-parse benchmark is parse-bound (~44–50% native parse,
~48% JVM/Spark, ~0.6% inflate — see `memory/perf-bottleneck-profile.md`). Columnar's win is
**two-sided**: (a) it removes the row-assembly half of the native work (`UnsafeRow` null-bitset
+ 8-byte-slot packing + var-section copies in `unsafe_row.odin`) and the per-row
`reusableRow.pointTo` (`FixatePartitionReader.scala:398`) + Catalyst row dispatch on the JVM
side; (b) it lets *downstream* operators (filter/project/aggregate that are **not** pushed
down) run in Spark's vectorized codegen. Audits estimate **2–5× for compute-bound downstream
queries** (`docs/audits/audit-sonnet.md:482`); for a plain full scan + `count` the scan-local
win is more modest (single-digit %). The lever is largest for **wide numeric projections
feeding a non-pushed aggregation/join**.

**Phase-1 starting point:** Implement `SupportsColumnarReads` on `FixateScan` returning
`columnarSupportMode = PARTITION_DEFINED` only when `columnar=true` AND the read schema is
columnar-eligible (no nested types unless Phase 3, no agg-pushdown), wire
`createColumnarReader` in the factory, and write `FixateColumnarPartitionReader` that reuses
the *existing* `fixate_next_rows` downcall and transposes `UnsafeRow`s into
`OnHeapColumnVector`s. Ship with both an Odin test (round-trip parity vs row path) and a
Scala test (`mvn test`, `FixateColumnarSpec`) per `memory/tests-required-both-sides.md`.

---

## 1. Current data path (the row pipeline)

### 1.1 End-to-end row path TODAY

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart LR
    FS["Hadoop FileSystem\nfile bytes\n(plaintext / gzip)"]:::blue
    BG["FixateBackgroundReader\ndaemon thread\nMemorySegment.copy → RB1"]:::green
    RB1["Ring Buffer 1\nraw input bytes\nwrite_ptr / read_ptr"]:::blue
    DEC["Decode step\nzlib-ng inflate or verbatim copy\n→ local_buf (1 MiB fixed)"]:::orange
    SCAN["SIMD delimiter scan\nrecord boundaries"]:::orange
    PF["parse_field_flat\nfield_parsers_flat.odin:224\ntrim / null / dispatch / convert"]:::orange
    URW["UnsafeRowWriter\nunsafe_row.odin:16\nnull bitset + 8B slots + var section"]:::orange
    BB["batch_row_buffer\n4 MiB, engine.odin:322\nrow bytes packed at batch_write_offset"]:::blue
    NR["fixate_next_rows\nmain.odin:485\nfills out_row_ptrs / out_row_sizes"]:::orange
    PR["FixatePartitionReader.next()\n:367 — bulk-copy ptr/size arrays\n:398 reusableRow.pointTo (zero-copy)"]:::green
    CAT["Catalyst / whole-stage-codegen\nrow-at-a-time, NOT vectorized"]:::green

    FS -->|"read(ioBufferSize)"| BG
    BG -->|"fixate_notify_pushed"| RB1
    RB1 --> DEC --> SCAN --> PF --> URW --> BB
    BB --> NR
    NR -->|"isTrivial downcall\n(addr,size) per row"| PR
    PR -->|"InternalRow get()"| CAT

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

### 1.2 Native: parse → UnsafeRow → batch buffer → (addr,size) pointers

1. **Schema → tree → flat schedule.** Scala `FixateSchemaCompiler.compileSchema`
   (`compiler/FixateSchemaCompiler.scala`) builds an off-heap tree of `FieldDefinition`
   (96 bytes, `blueprint/blueprint.odin:41`, mirrored by `jni/Layouts.scala`
   `FieldDefinitionLayout`). `engine_blueprint_init` (`engine/engine.odin:245`) flattens it
   into a `ParseSchedule` of `ParseInstruction` (`blueprint/parse_schedule.odin:24/45`) via
   `build_parse_schedule` (`:182`). Each instruction carries absolute `src_offset`/`src_length`
   into the raw record (`:113`) and a `dst_field` index (`:115`, set by
   `populate_field_instructions`, `:101`).

2. **Per-record parse.** `parse_field_flat` (`writer/field_parsers_flat.odin:224`) reads the
   raw field window `record[src_offset : src_offset+src_length]`, trims
   (`trim_space_bytes`, `:242`), applies global null + per-column sentinel checks (`:243`/`:256`),
   then dispatches on `type_code` (`:263`) through the kernel `Dispatch`
   (`engine/engine.odin:134`, `eng.dispatch.parse_long` `:136` / `parse_f64` `:137` /
   `parse_decimal` `:138`), and writes into the row via the typed `UnsafeRowWriter` procs.

3. **Row assembly (`UnsafeRow`).** `UnsafeRowWriter` (`writer/unsafe_row.odin:16`) builds a
   Spark `UnsafeRow`: a null bitset (`row_writer_init` zeros it once, `:34`), then one 8-byte
   fixed slot per field (`row_writer_write_int/long/double/...`, `:119`/`:134`+), then a padded
   variable-length section for strings/`Decimal(p>18)`/nested
   (`row_writer_write_string` `:285`, `row_writer_write_decimal_large` `:317`). **Key
   invariant:** each field is written exactly once, the null bit is only ever *set*, never
   pre-nulled-then-written (`:52`–`:58` and `memory/unsafe-row-null-bitset-invariant.md`).

4. **Batch packing.** `fixate_next_rows` (`main.odin:485`) is the hot downcall. It sets
   `is_batching=true` (`:498`), zeroes `batch_write_offset` (`:499`), loops up to `max_rows`
   (`:503`), drives the parse loop until a row is ready (`fixate_next_row_loop_step`, `:510`),
   records each row's `(addr,size)` into the caller's `out_row_ptrs`/`out_row_sizes` arrays
   (`:520`/`:521`), then advances `batch_write_offset` 8-byte-aligned (`:524`). The batch buffer
   is a fixed 4 MiB (`engine_row_buffer_init`, `engine/engine.odin:322`); the loop stops when
   another `max_row_size` won't fit (`:504`). Returns rows-parsed, `0`=EOF, `-1`=error,
   `-2`=stalled (`:529`).

5. **Arena ownership.** Everything (engine struct, RB1, decode buffer, row buffers, schedule)
   is one bump-arena allocation; the JVM owns it via a Panama `Arena.ofShared()` segment
   allocated in `initializeNativeEngine` (`FixatePartitionReader.scala:273`) and freed in
   `close()` (`:524`, guarded by the FIX-013 live-thread check at `:538`–`:545`). The
   `out_row_ptrs`/`out_row_sizes` off-heap arrays are also arena-allocated (`:290`/`:291`).

### 1.3 Scala: zero-copy row emission

- `FixatePartitionReader.next()` (`FixatePartitionReader.scala:367`): when the local batch is
  drained, calls `fixate_next_rows` (`:374`), then **bulk-copies** the off-heap ptr/size
  arrays into reused JVM `Array[Long]`/`Array[Int]` (`rowAddrs`, `rowSizesArr`, declared `:70`/
  `:71`, copied `:381`/`:382`). Per row it does `reusableRow.pointTo(null, rowAddr, rowSize)`
  (`:398`) — a single reused `UnsafeRow` (`:89`) pointed at off-heap bytes, **zero-copy**.
  `get()` returns it (`:498`).
- Scan wiring: `FixateScanBuilder.build` → `FixateScan` (`FixateScanBuilder.scala:188`/`:189`);
  `FixateScan.toBatch` → `FixateBatch` (`FixateScan.scala:108`/`:109`);
  `FixateBatch.createReaderFactory` → `FixatePartitionReaderFactory`
  (`FixateBatch.scala:53`/`:57`); `FixatePartitionReaderFactory.createReader` →
  `FixatePartitionReader` (`FixatePartitionReaderFactory.scala:41`/`:46`). All typed
  `PartitionReader[InternalRow]`.
- Type contract: `jni/FixateFieldType.scala` ↔ `blueprint/blueprint.odin:6` `FieldType`
  (String=0, Int=1, Long=2, Struct=3, Array=4, Decimal=5, Boolean=6, Double=7, Float=8,
  Short=9, Byte=10, Date=11, Timestamp=12).
- Batch size: `FixateConstants.MAX_BATCH_SIZE = 2048` (`config/FixateConstants.scala:10`),
  passed as `maxBatch` (`FixatePartitionReader.scala:59`).

### 1.4 Perf context (why this matters and where it doesn't)

From `memory/perf-bottleneck-profile.md`: full-schema 140-col benchmark splits ~48.5% JVM/Spark,
~44.6% native (`parse_field_flat` 18.7%, `parse_normal_record` 14.2%, `parse_decimal_fast`
8.3%, `write_array_struct_element_flat` 2.8%), inflate ~0.6%. Two implications:

- **The row-assembly cost is real but not dominant.** Columnar removes the `UnsafeRowWriter`
  slot-packing and the JVM-side row plumbing, but `parse_field_flat`'s scan/trim/convert work
  is unchanged. So Phase 2's scan-local win is bounded by the row-assembly share, not the whole.
- **The big multiplier is downstream.** When the query has a non-pushed filter/project/agg,
  emitting `ColumnarBatch` lets Spark run those vectorized — that's the 2–5×.
- **Pushdown short-circuits this.** Aggregate-pushdown emits one partial row per partition
  (`aggSpec.isDefined`, `FixatePartitionReader.scala:85`); columnar offers nothing there.
  Filter-pushdown reduces the row count the columnar path must materialize but is otherwise
  orthogonal.

---

## 2. Spark columnar API surface

### 2.1 Class / interface diagram (today vs proposed)

```mermaid
%%{init: {'theme':'dark'}}%%
classDiagram
    class Scan {
        <<interface>>
        +toBatch() Batch
        +readSchema() StructType
    }
    class SupportsColumnarReads {
        <<interface>>
        +columnarSupportMode() ColumnarSupportMode
    }
    class PartitionReaderFactory {
        <<interface>>
        +createReader(p) PartitionReader~InternalRow~
        +supportColumnarReads(p) boolean
        +createColumnarReader(p) PartitionReader~ColumnarBatch~
    }
    class FixateScan {
        +columnarSupportMode() PARTITION_DEFINED|UNSUPPORTED
    }
    class FixatePartitionReaderFactory {
        +createReader(p)
        +supportColumnarReads(p)
        +createColumnarReader(p)
    }
    class FixatePartitionReader {
        reusableRow UnsafeRow
        +next() boolean
        +get() InternalRow
    }
    class FixateColumnarPartitionReader {
        vectors WritableColumnVector[]
        batch ColumnarBatch
        +next() boolean
        +get() ColumnarBatch
    }
    class FixateReaderBase {
        <<trait>>
        setupBlueprintsAndConfig()
        initializeNativeEngine()
        startBackgroundReader()
        close()
    }
    class WritableColumnVector
    class OnHeapColumnVector
    class OffHeapColumnVector

    Scan <|.. FixateScan
    SupportsColumnarReads <|.. FixateScan
    PartitionReaderFactory <|.. FixatePartitionReaderFactory
    FixatePartitionReaderFactory ..> FixatePartitionReader : createReader
    FixatePartitionReaderFactory ..> FixateColumnarPartitionReader : createColumnarReader
    FixateReaderBase <|.. FixatePartitionReader
    FixateReaderBase <|.. FixateColumnarPartitionReader
    WritableColumnVector <|-- OnHeapColumnVector
    WritableColumnVector <|-- OffHeapColumnVector
    FixateColumnarPartitionReader o-- WritableColumnVector : owns N
    FixateColumnarPartitionReader o-- ColumnarBatch : reuses 1

    style FixateScan fill:#3b1f4f,stroke:#c084fc,color:#f1f5f9
    style FixatePartitionReaderFactory fill:#3b1f4f,stroke:#c084fc,color:#f1f5f9
    style FixateColumnarPartitionReader fill:#1e3a5f,stroke:#60a5fa,color:#f1f5f9
    style FixateReaderBase fill:#1e3a5f,stroke:#60a5fa,color:#f1f5f9
    style OffHeapColumnVector fill:#1f3b2f,stroke:#4ade80,color:#f1f5f9
    style OnHeapColumnVector fill:#1f3b2f,stroke:#4ade80,color:#f1f5f9
```

### 2.2 How a DSv2 scan opts into columnar

Spark decides row-vs-columnar at planning time by asking the `Scan`:

- `Scan` implements `org.apache.spark.sql.connector.read.SupportsColumnarReads`, overriding
  `columnarSupportMode(): Scan.ColumnarSupportMode`. Modes:
  - `PARTITION_DEFINED` — each partition reader decides (via the factory) whether it returns
    columnar or row. **Recommended** — lets us fall back per-partition when a type/feature
    isn't columnar-ready.
  - `SUPPORTED` — always columnar; `UNSUPPORTED` — never (the default if the trait is absent).
- When columnar is in effect, Spark calls
  `PartitionReaderFactory.supportColumnarReads(partition): Boolean` and, when true,
  `createColumnarReader(partition): PartitionReader[ColumnarBatch]` instead of `createReader`.
  Both live on `PartitionReaderFactory` (currently only `createReader` is overridden,
  `FixatePartitionReaderFactory.scala:39`).
- Spark inserts a `ColumnarToRow` transition automatically if a downstream operator needs rows;
  if the whole stage is columnar-capable, it stays columnar (whole-stage-codegen over batches).

So the minimal opt-in is: `FixateScan extends Scan with SupportsColumnarReads`; factory
overrides `supportColumnarReads` + `createColumnarReader`.

### 2.3 Eligibility / decision flowchart

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    A["FixateScan.columnarSupportMode()"]:::green
    B{"columnar=true ?\n(reader option)"}:::orange
    C{"aggSpec.isEmpty ?\nFixateScan.scala:29"}:::orange
    D{"schema eligible ?\nflat fixed-width\n(no nested/var-width\nunless Phase 3)"}:::orange
    E["return UNSUPPORTED\n→ Spark uses createReader\n(row path, default)"]:::blue
    F["return PARTITION_DEFINED"]:::green
    G["factory.supportColumnarReads(p)\nre-checks same predicate"]:::green
    H{"true ?"}:::orange
    I["createColumnarReader(p)\n→ FixateColumnarPartitionReader"]:::green
    J["createReader(p)\n→ FixatePartitionReader"]:::blue

    A --> B
    B -- no --> E
    B -- yes --> C
    C -- no --> E
    C -- yes --> D
    D -- no --> E
    D -- yes --> F
    F --> G --> H
    H -- yes --> I
    H -- no --> J

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

### 2.4 The columnar building blocks

- `org.apache.spark.sql.vectorized.ColumnarBatch` — holds a `ColumnVector[]` and a row count;
  `setNumRows(n)` per batch; `numRows()`/`column(i)` consumed by Spark. Reused across batches.
- `org.apache.spark.sql.execution.vectorized.WritableColumnVector` — abstract writable vector.
  Two concretes:
  - `OnHeapColumnVector` — values in JVM primitive arrays (`int[]`, `long[]`, `byte[]`, …) plus
    a `byte[]` null array. Simplest; what Phase 1 uses.
  - `OffHeapColumnVector` — values in off-heap memory addressed by `Platform`/`sun.misc.Unsafe`,
    null marker also off-heap. This is what lets Phase 2 be (near) zero-copy with our arena.
  Both support: `putInt/putLong/putDouble/putFloat/putShort/putByte/putBoolean(rowId, v)`,
  bulk `putInts(rowId, count, src, srcIndex)` etc., `putNull(rowId)` / `putNotNull` /
  `putNulls(rowId,count)`, `reset()` (clear for reuse), `reserve(capacity)`, and for
  variable-width `putByteArray(rowId, bytes, off, len)` / `arrayData()` child + `putArray`.
- Default vectorized batch size: `spark.sql.parquet.columnarReaderBatchSize` (default **4096**)
  is the established convention. Our `MAX_BATCH_SIZE = 2048` (`FixateConstants.scala:10`) is the
  row-path batch; for columnar introduce a separate `COLUMNAR_BATCH_SIZE` (default 4096) so
  vector capacity is allocated once and reused.
- When Spark actually consumes columnar vs falls back to row: Spark uses columnar end-to-end
  only while every operator in the stage is columnar-capable; otherwise it injects
  `ColumnarToRow`. So columnar is a *net win* when downstream stays vectorized, and roughly
  *break-even-minus-a-copy* when Spark immediately converts back to rows (e.g. a UDF). Hence
  default-off and per-query opt-in.

---

## 3. Memory layout per Spark type (columnar buffers)

For each output column Spark needs, per `WritableColumnVector`:

| Spark type | FixateFieldType | Buffers needed | Elem size | Notes |
|---|---|---|---|---|
| Boolean | Boolean(6) | values `byte[]` + null | 1 B | `putBoolean` |
| Byte | Byte(10) | `byte[]` + null | 1 B | |
| Short | Short(9) | `short[]` + null | 2 B | |
| Int | Int(1) | `int[]` + null | 4 B | |
| Long | Long(2) | `long[]` + null | 8 B | |
| Float | Float(8) | `float[]` + null | 4 B | |
| Double | Double(7) | `double[]` + null | 8 B | |
| Date | Date(11) | `int[]` (epoch-days) + null | 4 B | epoch-days int, matches `row_writer_write_int` callsite (`field_parsers_flat.odin:312`) |
| Timestamp | Timestamp(12) | `long[]` (micros) + null | 8 B | matches `row_writer_write_long` callsite (`:330`) |
| Decimal p≤18 | Decimal(5) | `long[]` (unscaled) + null | 8 B | inline long, exactly as the row path stores it (`:360`) |
| Decimal p>18 | Decimal(5) | child `byte[]` data + i32 offset/len + null | var | big-integer bytes via `row_writer_write_decimal_large` (`:362`); Phase 3 |
| String | String(0) | child `byte[]` data + i32 offset/len + null | var | UTF-8 bytes via `putByteArray`; Latin-1→UTF-8 transcode rule from `latin1_to_utf8_size/copy` (`unsafe_row.odin:211`/`227`); Phase 3 |
| Array | Array(4) | child element vector + i32 offset/len + null | var | nested; Phase 3 |
| Struct | Struct(3) | one child `WritableColumnVector` per field + null | var | nested; Phase 3 |

**Fixed-width (Boolean..Decimal p≤18, Date, Timestamp)** = a contiguous values array of
`rowCount * elemSize` + a validity buffer. This is the **hot path** and the Phase-2 target: a
column is just `(base_ptr, elem_size, null_ptr)`.

### 3.1 Null-semantics inversion (UnsafeRow ↔ columnar)

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart LR
    subgraph ROW["UnsafeRow (row path)"]
        direction TB
        R1["null bitset at row head\n1 bit per field"]:::orange
        R2["row_writer_init zeros bitset once\nunsafe_row.odin:34"]:::orange
        R3["NULL ⇒ SET bit = 1\nrow_writer_write_null :69"]:::orange
        R4["non-null ⇒ leave bit 0\n(written exactly once)"]:::orange
    end
    subgraph COL["WritableColumnVector (columnar path)"]
        direction TB
        C1["validity buffer\n1 byte per row (OffHeap default)"]:::blue
        C2["reset() ⇒ all NOT-null\n(opposite default!)"]:::blue
        C3["NULL ⇒ putNull(rowId)\nbyte = 1"]:::blue
        C4["non-null ⇒ default 0\nmust be left untouched"]:::blue
    end
    INV{{"INVERSION:\nrow head bit-SET-when-null,\npre-zeroed\n↔\ncolumn byte-per-row,\nmust SET null explicitly\nafter reset()"}}:::green

    ROW --- INV --- COL

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

Both representations share the principle "default state set once, only the null case is
explicitly marked" — but the *default* differs. UnsafeRow's pre-zeroed bitset means default =
not-null and `write_null` *sets* a bit (`unsafe_row.odin:69`). A `WritableColumnVector` after
`reset()` is also default not-null, but null is a **byte-per-row = 1** (`OffHeapColumnVector`),
not a packed bit, and you must `putNull(rowId)`. The native column writer must therefore write
**Spark's** representation, never the `UnsafeRow` bitset. Getting this backwards silently
produces all-null or no-null columns (see §8).

### 3.2 Zero-copy strategy: three options

**(A) On-heap copy (`OnHeapColumnVector`).** Native writes its own buffers (or we transpose
from `UnsafeRow`s); Scala copies into JVM arrays. Simplest, always correct, but a full copy of
every value. Phase 1 uses this.

**(B) Back `OffHeapColumnVector`s with the engine's arena (near zero-copy) — RECOMMENDED for
Phase 2.** `OffHeapColumnVector` addresses its data/null buffers by raw address. Allocate the
per-column off-heap buffers in the **engine arena** (sized `COLUMNAR_BATCH_SIZE * elem_size` +
validity), hand their addresses to native once at init (`fixate_set_column_buffers`), and on
the JVM side wrap those arena addresses. Two construction sub-options (see §7 open question):
construct `OffHeapColumnVector` directly over the address if a constructor allows it, else
allocate the `OffHeapColumnVector`'s own off-heap buffer and `Platform.copyMemory` the arena
column into it (one bulk copy per column per batch — still far cheaper than per-row). The
subtlety is **lifetime/aliasing**: the `ColumnarBatch` Spark hands downstream must not be
mutated until Spark has consumed it. Spark consumes a batch fully before pulling `next()` (the
vectorized-scan contract), so a *double-buffer* (two arena column sets, ping-pong) removes any
race; with single-buffer we rely on the consume-before-next contract (the same contract
`reusableRow` already relies on, just at batch granularity).

**(C) Arrow interchange (`ArrowColumnVector`).** Native writes Arrow record batches into arena
memory; Scala wraps with `ArrowColumnVector`. Pro: a stable, language-neutral columnar ABI and
Spark already ships `ArrowColumnVector`. Con: Arrow's validity bitmap is a *packed bit* (0=null)
and its offsets are i32 — a different layout than `OffHeapColumnVector`, adding an ABI we must
match precisely, plus an arrow-vector dependency. **Not recommended** as the primary path; the
natural choice only *if* future interop with a columnar engine (Comet/Velox/Gluten) becomes a
goal.

**Recommendation:** (A) for Phase 1 (correctness/API validation), **(B) for Phase 2/3** (the
perf path), keep (C) on the table only if Arrow interop becomes a goal.

### 3.3 Arena / buffer lifetime & ownership

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    subgraph JVM["JVM — FixateColumnarPartitionReader"]
        ARENA["Arena.ofShared()\nallocated in initializeNativeEngine\n(FixatePartitionReader.scala:273)"]:::green
        SET["fixate_set_column_buffers(engine,\n col_value_bases[], col_null_bases[])"]:::green
        CLOSE["close() — FIX-013 guard\n(:538) free ONLY after\nbackground reader exits"]:::green
    end
    subgraph A1["Arena column set A (ping)"]
        VA["values[col] = COLUMNAR_BATCH_SIZE * elem_size"]:::blue
        NA["validity[col] = COLUMNAR_BATCH_SIZE bytes"]:::blue
    end
    subgraph A2["Arena column set B (pong) — optional double-buffer"]
        VB["values[col]"]:::blue
        NB["validity[col]"]:::blue
    end
    NATIVE["fixate_next_batch_columnar\nwrites into the ACTIVE set"]:::orange
    SPARK["Spark consumes ColumnarBatch\n(must finish before next())"]:::green

    ARENA --> A1
    ARENA --> A2
    ARENA --> SET --> NATIVE
    NATIVE -->|"fills set A"| A1
    A1 -->|"OffHeapColumnVector wraps addrs"| SPARK
    SPARK -.->|"single-buffer: relies on\nconsume-before-next contract"| NATIVE
    NATIVE -.->|"double-buffer: writes set B\nwhile Spark reads set A"| A2
    CLOSE -->|"arena.close() frees A,B,engine,RB1"| ARENA

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

**Ownership rule:** the JVM allocates and frees the arena (single owner). Native only ever
*writes into* arena addresses it was handed; it never allocates or frees the column buffers.
The aliasing hazard is the dotted edge: native must not overwrite set A while Spark still reads
the `ColumnarBatch` that wraps set A. Single-buffer assumes consume-before-next; double-buffer
eliminates the assumption at the cost of a second arena set.

---

## 4. The new columnar path — per-phase diagrams

### 4.1 Phase 1 — Scala-side transpose (sequence)

```mermaid
%%{init: {'theme':'dark'}}%%
sequenceDiagram
    participant Spark
    participant CR as FixateColumnarPartitionReader
    participant N as Native (fixate_next_rows, unchanged)
    participant V as OnHeapColumnVector[]

    Spark->>CR: next()
    CR->>V: foreach v: v.reset()
    CR->>N: fixate_next_rows(maxBatch, ptrs, sizes)
    N-->>CR: rows-parsed r (UnsafeRow bytes in batch buffer)
    loop rowId in 0..r
        CR->>CR: reusableRow.pointTo(addr,size)
        loop col i in 0..fieldCount
            alt row.isNullAt(i)
                CR->>V: vectors[i].putNull(rowId)
            else
                CR->>V: vectors[i].putX(rowId, row.getX(i))
            end
        end
    end
    CR->>Spark: setNumRows(r); return r>0
    Spark->>CR: get()
    CR-->>Spark: reused ColumnarBatch
```

Phase 1 is pure Scala: reuse `fixate_next_rows` (`main.odin:485`) exactly as the row path does
(`FixatePartitionReader.scala:374`), then transpose each emitted `UnsafeRow` into
`OnHeapColumnVector`s. Validates the entire Spark columnar surface and correctness with zero
native change. The transpose is an extra full copy + per-field `UnsafeRow` getter on the JVM —
likely *slower* than the row path for a bare scan. It is a **validation/de-risking step, not a
perf step.**

### 4.2 Phase 2 — native column-wise write (sequence)

```mermaid
%%{init: {'theme':'dark'}}%%
sequenceDiagram
    participant Spark
    participant CR as FixateColumnarPartitionReader
    participant N as fixate_next_batch_columnar (main.odin, NEW)
    participant PC as parse_field_columnar (NEW)
    participant Arena as Arena column set (OffHeap)

    Note over CR,Arena: init: fixate_set_column_buffers(col_value_bases[], col_null_bases[])
    Spark->>CR: next()
    CR->>N: fixate_next_batch_columnar(maxRows, &outCount)
    loop record until maxRows or buffer full
        N->>N: scan record boundary (SIMD, unchanged)
        loop instruction in ParseSchedule
            N->>PC: parse_field_columnar(record, inst, row_id)
            PC->>PC: trim / null / dispatch / convert (SHARED core)
            alt null
                PC->>Arena: col_null_bases[dst][row_id] = 1
            else
                PC->>Arena: store col_value_bases[dst] @ row_id*elem
            end
        end
        N->>N: row_id += 1
    end
    N-->>CR: outCount = rows written (or 0/-1/-2)
    CR->>CR: (strategy B) wrap arena addrs as OffHeapColumnVector
    CR->>Spark: setNumRows(outCount); return outCount>0
    Spark->>CR: get()
    CR-->>Spark: reused ColumnarBatch (zero/one-copy)
```

### 4.3 Phase 2 — component view

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart LR
    RB1["Ring Buffer 1\nraw bytes"]:::blue
    DEC["inflate / verbatim\n→ local_buf"]:::orange
    SCAN["SIMD scan\nrecord boundaries"]:::orange
    SCHED["ParseSchedule\nUNCHANGED for flat fixed-width\ndst_field already = output col"]:::orange
    PC["parse_field_columnar\nshared parse-and-convert core\n+ column_writer.odin store"]:::orange
    CB["Arena column buffers\nvalues[col] + validity[col]"]:::blue
    OHV["OffHeapColumnVector[]\nwrap arena addrs"]:::green
    BATCH["ColumnarBatch (reused)\nsetNumRows(n)"]:::green
    DOWN["Spark vectorized operators\n(non-pushed filter/project/agg)"]:::green

    RB1 --> DEC --> SCAN --> SCHED --> PC --> CB
    CB --> OHV --> BATCH --> DOWN

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

### 4.4 Phase 3 — var-width + nested (component)

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart LR
    PC["parse_field_columnar\n(extended)"]:::orange
    subgraph VW["Var-width column (String / Decimal p>18)"]
        DATA["growable data byte[]\n(append UTF-8 / i128 bytes)"]:::blue
        OFF["i32 offsets[row+1]\nlengths[row]"]:::blue
        NUL["validity byte[]"]:::blue
    end
    subgraph NST["Nested (Array / Struct)"]
        CHILD["child WritableColumnVector\nper element / per field"]:::blue
        POFF["parent offset/len + null"]:::blue
    end
    PC -->|"append + record offset"| DATA
    PC --> OFF
    PC --> NUL
    PC -->|"recurse into child cols"| CHILD
    PC --> POFF

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

---

## 5. Native engine changes — options & recommendation

The engine currently only knows how to write row-wise `UnsafeRow`s
(`parse_field_flat` → `UnsafeRowWriter`). Three ways to produce columns:

### (a) Transpose row→columnar after parsing (Phase 1)
- **Where:** pure Scala, in the new `FixateColumnarPartitionReader`. Reuse `fixate_next_rows`
  unchanged (`main.odin:485`); for each emitted `UnsafeRow` (pointed at via `pointTo` as today,
  `FixatePartitionReader.scala:398`) read field `i` and `putX(rowId, ...)` into column `i`'s
  `OnHeapColumnVector`.
- **Pros:** zero native change; validates the entire Spark columnar surface and correctness;
  trivially falls back. **Cons:** an extra full transpose copy + per-field `UnsafeRow` getter
  on the JVM — likely *slower* than the row path for a bare scan. A **de-risking step, not a
  perf step.**

### (b) Parse directly column-wise into OffHeapColumnVector-compatible buffers (Phase 2 — RECOMMENDED)
- **Where:** new C-ABI export `fixate_next_batch_columnar` in `main.odin` (sibling of
  `fixate_next_rows`, `:484`), and a new column-write path beside `parse_field_flat`
  (`field_parsers_flat.odin:224`). Instead of `row_writer_write_int(writer, inst.dst_field, v)`
  (`:295`) which packs an 8-byte slot, the column writer does
  `col_write_int(eng, inst.dst_field, row_id, v)` storing into
  `col_value_bases[dst_field] @ row_id*elem_size`, and on null
  `col_null_bases[dst_field][row_id] = 1`. The `ParseSchedule` is **reused as-is** for
  top-level fixed-width columns — `dst_field` (`parse_schedule.odin:115`) already indexes the
  output column; `src_offset`/`src_length` (`:113`) are unchanged. The only new state is an
  array of per-column base pointers + elem sizes + validity pointers, resolved once at init.
- **ParseSchedule implications:** for **flat fixed-width** schemas the schedule needs no change
  (Phase 2 scope). Nested types currently expand into the schedule
  (`populate_field_instructions` recursion, `parse_schedule.odin:133`/`:155`) and write into a
  row's var section; columnar nested (Phase 3) needs child column vectors and offset
  bookkeeping — the larger schedule/writer change, deferred.
- **Memory:** the per-column buffers live in the engine arena (sized
  `COLUMNAR_BATCH_SIZE * elem_size + COLUMNAR_BATCH_SIZE` validity bytes), allocated once in
  `engine_row_buffer_init` (`engine/engine.odin:318`) when in columnar mode (in addition to /
  in place of `batch_row_buffer`, `:322`). Var-width columns (Phase 3) add a growable data
  buffer + i32 offset/length arrays per column.
- **Pros:** removes the entire `UnsafeRow` assembly (null bitset + 8-byte slot packing +
  var-section copy) from the native hot path AND the JVM row plumbing; with strategy (B) it's
  near zero-copy. **This is the perf path.** **Cons:** biggest change; a parallel write path in
  Odin; must get Spark's null representation and arena lifetime exactly right.

### (c) Arrow record-batch output
- As §3.2(C). Most machinery, defer unless Arrow interop is a goal.

### 5.1 New native export signatures (siblings of `fixate_next_rows`)

`fixate_next_rows` today (`main.odin:485`):

```odin
@(export)
fixate_next_rows :: proc "c" (
    engine_ptr:    rawptr,
    max_rows:      i32,
    out_row_ptrs:  [^]uintptr,
    out_row_sizes: [^]i32,
) -> i32 { ... }   // rows-parsed | 0 EOF | -1 error | -2 stalled
```

New columnar siblings:

```odin
// Hand the per-column arena buffer addresses to the engine once at init.
// col_value_bases[i] = base of column i's values array (COLUMNAR_BATCH_SIZE * elem_size)
// col_null_bases[i]  = base of column i's validity bytes (COLUMNAR_BATCH_SIZE)
@(export)
fixate_set_column_buffers :: proc "c" (
    engine_ptr:      rawptr,
    column_count:    i32,
    col_value_bases: [^]uintptr,
    col_null_bases:  [^]uintptr,
) { ... }

// Hot path: parse up to max_rows records column-wise into the arena column set.
// Writes the number of rows produced into out_row_count.
// Returns rows-parsed | 0 EOF | -1 error | -2 stalled (SAME protocol as fixate_next_rows).
@(export)
fixate_next_batch_columnar :: proc "c" (
    engine_ptr:    rawptr,
    max_rows:      i32,
    out_row_count: ^i32,
) -> i32 { ... }
```

### 5.2 Panama `FunctionDescriptor`s (JVM side, `NativeLibLoader.scala`)

Modeled on the existing `fixate_next_rows` handle (`NativeLibLoader.scala:174`):

```scala
// fixate_next_rows (existing, for reference) — NativeLibLoader.scala:174
//   FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_INT, ADDRESS, ADDRESS), isTrivial()

val fixate_set_column_buffers: MethodHandle = linker.downcallHandle(
  findAddress("fixate_set_column_buffers"),
  FunctionDescriptor.ofVoid(
    ValueLayout.ADDRESS,   // engine
    ValueLayout.JAVA_INT,  // column_count
    ValueLayout.ADDRESS,   // col_value_bases[]  (arena segment of uintptr)
    ValueLayout.ADDRESS    // col_null_bases[]
  )
)

val fixate_next_batch_columnar: MethodHandle = linker.downcallHandle(
  findAddress("fixate_next_batch_columnar"),
  FunctionDescriptor.of(
    ValueLayout.JAVA_INT,  // return: rows-parsed | 0 | -1 | -2
    ValueLayout.ADDRESS,   // engine
    ValueLayout.JAVA_INT,  // max_rows
    ValueLayout.ADDRESS    // out_row_count (^i32)
  ),
  Linker.Option.isTrivial()  // same trivial-downcall treatment as fixate_next_rows
)
```

### 5.3 JVM-side arena column-buffer allocation (strategy B sketch)

```scala
// In FixateColumnarPartitionReader init (after initializeNativeEngine allocated `arena`):
val n = readSchema().length
val elemSizes: Array[Int] = readSchema().fields.map(columnElemSize)  // 1,2,4,8 per §3
val valueBases = arena.allocate(8L * n, 8)   // uintptr[n]
val nullBases  = arena.allocate(8L * n, 8)

val valueSegs = new Array[MemorySegment](n)
val nullSegs  = new Array[MemorySegment](n)
for (i <- 0 until n) {
  valueSegs(i) = arena.allocate(COLUMNAR_BATCH_SIZE.toLong * elemSizes(i), 64)
  nullSegs(i)  = arena.allocate(COLUMNAR_BATCH_SIZE.toLong, 64)
  valueBases.setAtIndex(ValueLayout.JAVA_LONG, i, valueSegs(i).address())
  nullBases.setAtIndex(ValueLayout.JAVA_LONG, i, nullSegs(i).address())
}
NativeLibLoader.fixate_set_column_buffers.invoke(engineHandle, n, valueBases, nullBases)

// Per batch:
val rc = NativeLibLoader.fixate_next_batch_columnar.invoke(engineHandle,
           COLUMNAR_BATCH_SIZE, outRowCountSeg).asInstanceOf[Int]
// rc>0 ⇒ wrap arena column addrs as OffHeapColumnVector (or Platform.copyMemory fallback),
// batch.setNumRows(rc); return true.  rc==0 ⇒ EOF.  rc==-2 ⇒ wait_for_data + retry.
```

### 5.4 WritableColumnVector subclass choice (sketch)

```scala
// Phase 1 — OnHeapColumnVector, transpose path:
val vectors: Array[WritableColumnVector] =
  OnHeapColumnVector.allocateColumns(COLUMNAR_BATCH_SIZE, readSchema())
val batch = new ColumnarBatch(vectors.asInstanceOf[Array[ColumnVector]])
// next(): vectors.foreach(_.reset()); drain fixate_next_rows; transpose; batch.setNumRows(r)

// Phase 2 — OffHeapColumnVector backed by arena (strategy B):
// preferred: construct directly over arena addresses (see §7 open question), else
// OffHeapColumnVector.allocateColumns(...) + Platform.copyMemory(arenaValueAddr, ...) per col.
```

---

## 6. Concrete Scala/native changes

### 6.1 Scala (new + modified)

- **`FixateScan.scala`** (`:23` decl, `:30` `extends Scan`): add `with SupportsColumnarReads`.
  ```scala
  override def columnarSupportMode(): Scan.ColumnarSupportMode =
    if (columnarEnabled && aggSpec.isEmpty && FixateColumnarSupport.eligible(readSchema()))
      Scan.ColumnarSupportMode.PARTITION_DEFINED
    else Scan.ColumnarSupportMode.UNSUPPORTED
  ```
  where `columnarEnabled` is read from `options` (new `columnar` option) via
  `FixateReaderConfig`/`FixateOptionHelper`. `aggSpec` is already a constructor field
  (`FixateScan.scala:29`).
- **`FixatePartitionReaderFactory.scala`** (`:22` decl, `:31` `extends PartitionReaderFactory`):
  override `supportColumnarReads(partition): Boolean` (mirror the same eligibility predicate)
  and `createColumnarReader(partition): PartitionReader[ColumnarBatch]` building the new
  reader. Keep `createReader` (`:39`) for the row path.
- **NEW `FixateColumnarPartitionReader.scala`** `extends PartitionReader[ColumnarBatch]`:
  - Owns `WritableColumnVector[]` (`OnHeapColumnVector` in Phase 1, `OffHeapColumnVector`
    backed by arena in Phase 2), a reused `ColumnarBatch`, and the same engine
    init/teardown as `FixatePartitionReader`. Factor the engine lifecycle —
    `setupBlueprintsAndConfig` (`:114`), `initializeNativeEngine` (`:273`),
    `startBackgroundReader` (`:354`), `close` (`:524`) — into a shared trait/base
    (`FixateReaderBase`) so both readers reuse it verbatim.
  - `next()`: Phase 1 — call `fixate_next_rows` and transpose; Phase 2 — call the new
    `fixate_next_batch_columnar`, then `batch.setNumRows(n)`; return false at EOF (rc==0),
    wait+retry on rc==-2 (mirror the row path's stall handling around
    `FixatePartitionReader.scala:374`).
  - `get()`: return the reused `ColumnarBatch`.
  - `reset()` the vectors each batch (Phase 1) / rely on full-overwrite (Phase 2).
- **NEW `FixateColumnarSupport.scala`** (object): `eligible(schema): Boolean` — Phase 2 allows
  only flat fixed-width; Phase 3 broadens to string/decimal-large/nested.
- **`jni/NativeLibLoader.scala`** (`:174` pattern): add the `fixate_next_batch_columnar` and
  `fixate_set_column_buffers` method handles (§5.2).
- **`config/FixateConstants.scala`** (`:10`): add `COLUMNAR_BATCH_SIZE = 4096` beside
  `MAX_BATCH_SIZE = 2048`.
- **`config/FixateReaderConfig.scala` / `FixateOptionHelper.scala`**: parse the `columnar`
  boolean option (default false).

### 6.2 Native (Phase 2)

- **`main.odin`**: new `@(export) fixate_next_batch_columnar` (§5.1) modeled on
  `fixate_next_rows` (`:484`) but driving a column-write per record instead of `UnsafeRow`
  assembly; same stall protocol (`-2` when `rows_parsed==0 && !eof_signaled`, cf. `:527`). Plus
  `fixate_set_column_buffers` to receive the per-column `(value_base, null_base)` arena
  addresses.
- **`engine/engine.odin`**: add columnar-mode state to `EngineInstance` (`:147`): e.g.
  `col_value_bases: [^]rawptr`, `col_null_bases: [^]rawptr`, `col_elem_sizes: []u8`,
  `columnar_mode: bool`, plus (Phase 3) var-width data/offset buffers. Allocate the buffers in
  `engine_row_buffer_init` (`:318`) under columnar mode.
- **`writer/`**: a new `column_writer.odin` with typed `col_write_int/long/double/.../null`
  procs (the columnar analogues of `unsafe_row.odin`'s `row_writer_write_*`, `:119`+), and a
  `parse_field_columnar` (analogue of `parse_field_flat`, `field_parsers_flat.odin:224`) that
  reuses the same parse/trim/convert logic but stores by `(column, row_id)`. **To avoid
  duplicating the parse logic, factor the parse-and-convert core out of `parse_field_flat`**
  (the body `:230`–end: the trim/null/sentinel block `:231`–`:261` and the typed `#partial
  switch` `:263`+) **into a small helper returning the typed value + null flag**, called by
  both the row writer and the column writer. This guarantees identical semantics for all parse
  modes/options (§6.4).
- **Null representation:** `col_write_null` writes Spark's null marker (byte-per-row=1 for
  `OffHeapColumnVector`), NOT the `UnsafeRow` bitset (`unsafe_row.odin:69`). After init the
  validity bytes are zeroed; the writer marks only nulls (mirrors the row path's
  "write-null-only" invariant, but with the inverted default — §3.1).

### 6.3 Interaction with pushdown and the existing row path

- **Keep both paths.** The `UnsafeRow` row path stays the default and the only path for:
  - **Aggregate-pushdown** (`aggSpec.isDefined`, `FixatePartitionReader.scala:85`;
    `FixateScan.scala:29`/`:43`) — emits one partial row; columnar is meaningless.
    `FixateScan.columnarSupportMode` must return `UNSUPPORTED` whenever `aggSpec` is present.
  - **Nested / unsupported types** until Phase 3.
  - **`columnar` option off** (the default).
- **Filter-pushdown composes fine.** Pushed filters run in native
  (`allocateFiltersSegment`, `FixatePartitionReader.scala:162`) and just reduce the rows that
  reach the column writer — no conflict. Columnar simply materializes the surviving rows
  column-wise. Note this also *short-circuits the downstream win* exactly to the extent the
  filter is pushed (fewer surviving rows to vectorize downstream).
- **Decision rule (where to choose):** `FixateScan.columnarSupportMode` returns
  `PARTITION_DEFINED` when `columnar=true && aggSpec.isEmpty && schemaIsColumnarEligible`,
  else `UNSUPPORTED`. `supportColumnarReads(partition)` re-checks and returns the final boolean;
  `createColumnarReader` builds the columnar reader, `createReader` the row reader. This gives
  per-query and (future) per-partition fallback (§2.3 flowchart).

### 6.4 Composition with config / parse-modes / corrupt records

All existing options (`mode`/PERMISSIVE/DROPMALFORMED/FAILFAST, `blankAsNull`,
`zeroNumericsAsNull` — see `field_parsers_flat.odin:276`/`:284`/`:292`, encoding, decimal
rounding, per-column null sentinels `:256`) are evaluated **inside** the parse-and-convert
core. By factoring that core out of `parse_field_flat` and calling it from both writers
(§6.2), columnar inherits identical semantics. Specifically:

- **Corrupt-record handling.** `handle_corrupt_record_fields` (`writer/row_builders.odin:40`)
  on the columnar path must write the raw record bytes into the corrupt-field *column*
  (var-width — Phase 3 for the string column) and null the others for that `row_id`.
- **DROPMALFORMED** simply does **not** advance `row_id` (don't materialize a column row),
  matching the row path's "skip" behavior.
- **PERMISSIVE** nulls the bad field(s) for that `row_id` and continues.
- **FAILFAST** returns `-1` (error), identical to `fixate_next_rows` (`main.odin:515`).

---

## 7. Phasing, effort, and expected speedup

| Phase | Scope | Effort | Expected speedup rationale |
|---|---|---|---|
| **1. Scala transpose behind flag** | `SupportsColumnarReads` + factory + `FixateColumnarPartitionReader` transposing existing `fixate_next_rows` `UnsafeRow`s into `OnHeapColumnVector`s; flat fixed-width only; tests. **No native change.** | **S–M** (~2–4 days) | Validates the full API + correctness, de-risks Phases 2–3. Scan-local: likely **flat-to-slightly-negative** (extra transpose). Real win only when a downstream non-pushed operator stays vectorized. |
| **2. Native columnar write (fixed-width)** | `fixate_next_batch_columnar` + `fixate_set_column_buffers` + `column_writer.odin` + `parse_field_columnar`; `OffHeapColumnVector` backed by arena (strategy B); flat fixed-width (Boolean..Decimal p≤18, Date, Timestamp). | **M–L** (~1–2 wks) | Removes `UnsafeRow` assembly from native + row plumbing from JVM; near zero-copy. Bounded by the row-assembly share of the ~44% native + the ~48% JVM row plumbing; estimate **single-digit-% to ~1.3×** scan-local, plus the downstream multiplier (**2–5×** for compute-bound non-pushed agg/join, per `audit-sonnet.md:482`). |
| **3. Var-width + nested** | String (data/offset/len), `Decimal(p>18)`, Array/Struct columnar; broaden `FixateColumnarSupport.eligible`; growable column data buffers + offset arrays. | **L** (~2–3 wks) | Extends columnar to wide/string-heavy schemas; var-width offset management is the main complexity. |

Rollout: Phase 1 ships behind `columnar=false` default; promote to recommended-on for
eligible schemas only after Phase 2 benchmarks.

### 7.1 Per-phase test plan (both sides, per `memory/tests-required-both-sides.md`)

**Phase 1**
- **Odin (`make test`):** no native change; rely on existing `main_test.odin` row-path
  fixtures still passing (regression guard).
- **Scala (`mvn test`, `FixateColumnarSpec`):** read a fixture with `columnar=true`; assert
  `df.collect()` equals the row-path read (same data, schema, nulls). Assert
  `df.queryExecution.executedPlan` contains the columnar scan node (no premature
  `ColumnarToRow` for a vectorizable plan). Assert fallback: with `columnar=false`, with
  `aggSpec` present, and with a nested/var-width schema, the plan uses the row reader.

**Phase 2**
- **Odin (`make test`):** column-write **parity** harness — parse a fixed record set through
  both `parse_field_flat` and `parse_field_columnar`, and assert for every column/row the
  column-buffer value + validity byte match the value/null the row path produced (reuse
  existing fixtures). Add explicit null-inversion cases (sentinel, blank, zero-as-null,
  out-of-bounds) so a flipped validity byte fails the test. Test `-2` stall + `-1` FAILFAST
  return codes.
- **Scala (`mvn test`):** extend `FixateColumnarSpec` to exercise the native path
  (`columnar=true` + Phase-2 eligible schema): equality vs row path, batch boundaries
  (rows just over/under `COLUMNAR_BATCH_SIZE`), and (strategy B) a many-batch read to catch
  arena reuse/aliasing bugs.

**Phase 3**
- **Odin:** var-width parity (UTF-8 transcode via `latin1_to_utf8_*`, offsets monotonic,
  `Decimal(p>18)` i128 bytes), nested array/struct child-vector parity.
- **Scala:** string-heavy + nested fixtures equal row path; offset/length correctness via
  `df.selectExpr` over string lengths.

### 7.2 Perf-validation method (perf-based, per `memory/always-profile-with-perf.md`)

Do **not** judge on wall-clock alone (it misled twice — see memory). Use the existing
`PerformanceBenchmark` / `BenchmarkPhaseRunner` harness and `perf` + buildid-cache (per
`memory/benchmark-and-perf-workflow.md`):

1. **Scan-local win (native).** Profile a full scan + `count` with `perf record`. Confirm the
   `UnsafeRowWriter` symbols (`row_writer_write_*`, var-section copy) and the JVM row plumbing
   (`reusableRow.pointTo`, Catalyst row dispatch) **drop out** of the columnar profile, and that
   **no new memcpy** appears (catch a strategy-B copy regression). Quantify the delta in the
   parse-bound share vs `memory/perf-bottleneck-profile.md`.
2. **Downstream win.** Profile a compute-bound query that stays vectorized (e.g. wide numeric
   projection feeding a non-pushed `sum`/join). Confirm the win is 2–5× and that Spark's plan
   has **no** `ColumnarToRow` eating it.
3. **Short-circuit cases.** Profile (a) agg-pushdown and (b) heavy filter-pushdown to confirm
   columnar correctly falls back / yields no win where it shouldn't (§6.3).

---

## 8. Risks, rollback, and "what breaks if we get it wrong"

**Rollback:** the `columnar` option defaults **off**; `columnarSupportMode` returns
`UNSUPPORTED` unless explicitly opted in *and* eligible. Disabling the option (or any failed
eligibility check) routes Spark straight back to the unchanged `createReader` row path
(`FixatePartitionReaderFactory.scala:39`). No production behavior changes by default.

### 8.1 What breaks if we get the three hazards wrong

- **Null-inversion wrong (§3.1).** If the column writer reuses the `UnsafeRow` bit-set-when-null
  logic (`unsafe_row.odin:69`) instead of `putNull(rowId)`/byte-per-row, or forgets that a
  freshly-`reset()` vector is default not-null, you get **silently wrong results, no crash**:
  every value reads as null, or every null reads as a value, depending on the direction. This
  is the most dangerous failure because it passes a smoke test and fails only on data with
  nulls — hence the explicit null-inversion test cases in §7.1.
- **Arena lifetime wrong (§3.3).** Freeing the arena while the background reader is still alive
  is a **use-after-free** (the FIX-013 guard at `FixatePartitionReader.scala:538` must be
  carried into `FixateColumnarPartitionReader.close`). The columnar buffers live in the *same*
  arena, so the same guard protects them. Getting it wrong = intermittent JVM crash / heap
  corruption.
- **Batch-reuse / aliasing wrong (§3.3, strategy B).** Single-buffer relies on Spark consuming
  a `ColumnarBatch` before calling `next()`. If native overwrites the active arena set while
  Spark still reads the wrapping `OffHeapColumnVector`s, you get **torn reads / wrong values**
  with no error. Mitigation: ship single-buffer in Phase 2 behind the consume-before-next
  contract (same contract `reusableRow.pointTo` already depends on at row granularity), add
  the double-buffer ping-pong only if a measured/observed violation appears.

### 8.2 Other risks

1. **Var-width offsets (Phase 3).** Strings/`Decimal(p>18)` need a per-column growable data
   buffer + i32 offset/length; overflow handling must mirror `row_writer_ensure_capacity`
   (`unsafe_row.odin:253`). Latin-1→UTF-8 can double bytes (`latin1_to_utf8_size`, `:211`) —
   the worst-case sizing in `calculate_struct_max_size` (`blueprint.odin:121`) must carry over.
2. **Batch sizing & memory accounting.** Columnar pre-allocates
   `COLUMNAR_BATCH_SIZE * Σ elem_size + COLUMNAR_BATCH_SIZE * N` validity in the arena up front
   (vs the row path's single 4 MiB `batch_row_buffer`, `engine.odin:322`). `checkMemoryLimit`
   (`FixatePartitionReader.scala:207`) and `getRequiredMemory` (`:242`) must include the
   columnar buffers so the executor-memory guard stays correct. Pick batch size 4096 (Spark
   default) — large enough to amortize the downcall, small enough to stay cache-friendly;
   confirm by benchmark (§7.2).
3. **Fallback when not columnar-ready.** `columnarSupportMode`/`supportColumnarReads` must
   return `UNSUPPORTED`/false for: `columnar=false` (default), `aggSpec` present
   (`FixateScan.scala:29`), and (until Phase 3) any nested/var-width type. Get this predicate
   wrong and a query either errors or silently double-converts (`ColumnarToRow`), losing the
   win (§2.3).
4. **Metrics/telemetry unchanged.** Stall counters, uncompressed-bytes accumulator, and custom
   task metrics (`FixatePartitionReader.scala:507`, `currentMetricsValues`) are engine-level,
   not row-vs-column; the columnar reader reuses the same telemetry via the shared
   `FixateReaderBase`.

---

## 9. Open questions

1. **`OffHeapColumnVector` construction over external arena memory.** Confirm the exact API to
   build an `OffHeapColumnVector` *pointing at* a caller-owned off-heap address (vs.
   self-allocating). If no clean constructor exists across supported Spark versions, fall back
   to native-writes-arena + Scala `Platform.copyMemory` into an `OffHeapColumnVector` it
   allocated (one bulk copy per column per batch — still far cheaper than per-row, and visible
   to perf in §7.2).
2. **Single vs double buffer.** Is Spark's "consume batch before next()" contract strong enough
   to rely on single-buffer, or do we ship double-buffer from the start? (Lean: single-buffer
   in Phase 2, measure, add ping-pong only if needed.)
3. **Columnar batch size tuning.** 4096 (Spark default) vs a Fixate-specific value; benchmark
   per §7.2.
4. **Date/Timestamp/Decimal exact widths** in `OffHeapColumnVector` (Date as int days,
   Timestamp as long micros, Decimal p≤18 as long unscaled) — confirm Spark's vectorized
   readers store these identically so downstream codegen reads them without conversion (the
   row path already uses these encodings: `field_parsers_flat.odin:312`/`:330`/`:360`).
5. **Interaction with whole-stage codegen fallback** for partially-columnar plans — measure
   real queries to ensure `ColumnarToRow` isn't silently eating the win (§7.2 step 2).
6. **Arrow path (strategy C)** — revisit only if Comet/Gluten/Velox interop becomes a goal.
