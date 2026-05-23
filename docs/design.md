# Fixate: Architectural Design Document

**Fixate** is a hyper-optimized data-parsing ecosystem that processes fixed-width or newline-delimited records at near-bare-metal throughput. It bypasses Spark's JVM serialization overhead by using a dual-layer architecture:

1. **`fixate-spark`** — A Scala **DataSource V2** connector that integrates with Spark's Catalyst optimizer and manages off-heap shared memory buffers via Java Project Panama (Foreign Function & Memory API, Java 21).
2. **`fixate-core`** — A native parsing library written in **Odin**, compiled to a shared library (`libfixate_core.so` / `.dylib` / `.dll`), statically linking **zlib-ng** for gzip decompression.

---

## 1. System Topology

```
Hadoop FS / Local File (compressed)
        |
        | (Hadoop FSDataInputStream.read)
        v
[Thread 1: FixateBackgroundReader — Scala daemon thread]
  Reads raw bytes using io_buffer_size-byte JVM array
  Writes into Ring Buffer 1 (off-heap, circular)
  Calls fixate_notify_pushed() on each write
        |
        | Ring Buffer 1 (raw compressed bytes)
        v
[Native Odin Engine — runs on Spark task thread via fixate_next_rows]
  Reads compressed bytes from Ring Buffer 1
  Decompresses via zlib-ng into a 1 MB local buffer
  Scans record boundaries (SIMD AVX2/SSE2 dispatch)
  Parses fields and serializes UnsafeRows into a 4 MB batch buffer
  Returns batch of (address, size) pairs to Spark task thread
        |
        | fixate_next_rows returns row pointers (trivial Panama downcall)
        v
[Spark Task Thread — FixatePartitionReader.next()]
  Receives batch of up to 2048 row pointers
  Reuses a single UnsafeRow object (pointTo) — zero copy
        |
        v
Catalyst Execution Engine (WSCG)
```

---

## 2. DataSource V2 Execution Lifecycle

1. **Schema requirement**: `FixateDataSource.inferSchema` throws `IllegalArgumentException`. A schema must be supplied via `.schema(userSchema)`.
2. **Column pruning**: `FixateScanBuilder` implements `SupportsPushDownRequiredColumns`. Spark's optimizer calls `pruneColumns(requiredSchema)` before task launch, so only referenced columns are compiled into the native blueprint.
3. **Limit pushdown**: `FixateScanBuilder` implements `SupportsPushDownLimit`. The limit value is passed to the native engine; the engine stops emitting records after that count. `pushLimit` returns `false` so Spark enforces the limit again as a safety net.
4. **Filter pushdown**: `FixateScanBuilder` implements `SupportsPushDownFilters`. Comparison predicates (`EqualTo`, `LessThan`, `LessThanOrEqual`, `GreaterThan`, `GreaterThanOrEqual`) on top-level `StringType`, `IntegerType`, or `LongType` columns are compiled into native `FilterDefinition` structs and evaluated in the native engine before a row is emitted.
5. **Schema compilation**: `FixateSchemaCompiler.compileSchema` recursively translates the pruned Spark schema into a tree of off-heap `FieldDefinition` structs in the Panama Arena.
6. **Memory allocation**: `fixate_get_required_memory_size` computes the total off-heap footprint for the engine. A single Panama `Arena.allocate(size, 64)` satisfies the entire request. The engine never calls `malloc`/`free` during parsing.
7. **Engine initialization**: `fixate_initialize` sets up Ring Buffer 1, the batch row buffer, the decompressor, and the parse schedule inside the pre-allocated arena.
8. **Partition execution**: `FixateBatch.planInputPartitions` maps each matched file to one `FixateInputPartition` (one partition per file). The background reader and native engine run within the Spark executor task thread.

---

## 3. Pipelined Threading Model

Fixate uses a cooperative 2-thread model:

### Thread 1: Scala Background Reader (daemon)

- Spawned by `FixateBackgroundReader.start()` at partition reader construction.
- Opens the Hadoop `FSDataInputStream` and reads in `io_buffer_size`-byte chunks (default 4 MB).
- Copies chunk bytes into Ring Buffer 1 using `MemorySegment.copy`. If Ring Buffer 1 is full, parks for 100 microseconds and retries.
- Updates Ring Buffer 1's `write_ptr` and calls `fixate_notify_pushed` (a semaphore post) to wake the Odin loop if it is waiting.
- On EOF or error, calls `fixate_signal_eof`.
- Tracks `full_stalls_count` and `full_stalls_time_ns` directly in the Ring Buffer 1 header (off-heap) for telemetry.

### Spark Task Thread (consumer + parser)

- `FixatePartitionReader.next()` calls `fixate_next_rows(engine, maxBatch=2048, ptrArray, sizeArray)`.
- Inside the native engine, the call processes the cooperative loop: drains available compressed bytes, decompresses, scans delimiters, parses fields, serializes rows into the 4 MB batch buffer, and returns up to `maxBatch` row pointers.
- If no data is ready yet (Ring Buffer 1 empty, EOF not signaled), `fixate_next_rows` returns `-2`. The Scala layer then calls `fixate_wait_for_data` (a semaphore wait) to block until more compressed data is pushed.
- If an error occurred, `fixate_next_rows` returns `-1` and `next()` throws `SparkException`.
- If `fixate_next_rows` returns `0` and EOF is signaled, `next()` returns `false`.
- On success, the returned row pointers are stored in an off-heap segment. `next()` calls `reusableRow.pointTo(null, addr, size)` — no byte copying, zero allocation.

---

## 4. Memory Layout

A single off-heap `Arena` allocation holds everything for the lifetime of one partition reader:

```
+------------------+-----------------+---------------------+--------------------+
| EngineInstance   | FieldDefinitions | RB1 Control Header  | RB1 Data Buffer    |
| (+ config copy)  | (blueprint tree) | (write/read/eof/...) | (rb1_size bytes)   |
+------------------+-----------------+---------------------+--------------------+
| RB1 Temp Buffer  | Row Buffer       | Batch Row Buffer    | Parse Schedule     |
| (rb1_size bytes) | (max_row_size)   | (4 MB)              | instructions       |
+------------------+-----------------+---------------------+--------------------+
| Trailer Pool     | Local Decomp    | Filter definitions  | Col cycles array   |
| (if configured)  | Buffer (1 MB)   | (if any pushed)     | (u64 * field_count)|
+------------------+-----------------+---------------------+--------------------+
```

### Ring Buffer 1 control header layout (off-heap, cache-line padded)

| Field | Offset | Type | Updated by |
|---|---|---|---|
| `capacity` | 0 | `i64` | Initialized once |
| `write_ptr` | 8 | `i64` | Thread 1 (Scala) |
| (padding) | 16 | 48 bytes | — |
| `read_ptr` | 64 | `i64` | Odin engine |
| (padding) | 72 | 56 bytes | — |
| `eof` | 128 | `i32` | Thread 1 (set via `fixate_signal_eof`) |
| (padding) | 132 | 4 bytes | — |
| `full_stalls_count` | 136 | `i64` | Thread 1 |
| `full_stalls_time_ns` | 144 | `i64` | Thread 1 |

---

## 5. Schema Compilation

`FixateSchemaCompiler` translates each Spark `DataType` into a `FieldDefinition` struct written into the Panama Arena:

| Spark Type | Native type_code | Compile notes |
|---|---|---|
| `StringType` | 0 | offset + length from metadata or option |
| `IntegerType` | 1 | offset + length |
| `LongType` | 2 | offset + length |
| `StructType` | 3 | Recursively compiles child fields into a contiguous `nested_fields` array |
| `ArrayType` | 4 | Requires `array_count` and `element_length` metadata; element type compiled recursively |
| `DecimalType(p,s)` | 5 | precision and scale packed into `FieldDefinition` |
| `BooleanType` | 6 | Optional `true_value` metadata compiled into off-heap string |
| `DoubleType` | 7 | offset + length |
| `FloatType` | 8 | offset + length |
| `ShortType` | 9 | offset + length |
| `ByteType` | 10 | offset + length |

`DateType` and `TimestampType` are **not handled** and throw `UnsupportedOperationException`.

Column offsets are resolved with the following priority:
1. `offset` metadata on the field itself.
2. Accumulated sum of preceding field lengths (auto-offset inference).

Column lengths are resolved with the following priority:
1. `length` metadata on the field itself.
2. `col.<fieldName>.length` reader option.
3. `0` (causes a validation error for non-struct/array leaf fields).

---

## 6. Native Record Parsing

### Record demarcation

- **Delimited mode** (`record_length == 0`): The engine scans for `line_delimiter` bytes (default `\n`) using the SIMD dispatcher.
- **Fixed-width mode** (`record_length > 0`): The engine slices exactly `record_length` bytes per record. When every field's `offset + length` falls within `record_length`, a `fixed_bounds_safe` flag is set to eliminate per-field bounds checks on the hot path.

### SIMD delimiter scanning

The `char_search_dispatch` function selects at runtime between:
- `char_search_avx2`: Loads 32-byte vectors into `%ymm` registers (`simd.u8x32`), broadcasts the delimiter, compares, and extracts the first match position via `simd.extract_msbs` + `intrinsics.count_trailing_zeros`.
- `char_search_sse2`: Same approach with 16-byte `%xmm` registers (`simd.u8x16`).
- Scalar fallback for any remaining bytes.

### Numeric parsing (Zero-Trim)

`parse_int_fast` and `parse_long_fast` skip leading spaces and accumulate ASCII digit values in a single pass. If a non-digit character is encountered, they return `{0, false}` and the caller falls back to `trim_space_bytes` to check null conditions. This eliminates the whitespace-strip phase for well-formed numeric fields.

### Parse schedule (flat layout)

`blueprint.build_parse_schedule` pre-computes a flat array of `ParseInstruction` records from the schema tree. On the parsing hot path, `parse_field_flat` iterates this flat slice rather than recursing through the `FieldDefinition` tree, improving branch predictability and cache locality.

### Error handling

In `FAILFAST` mode: the engine sets `error_flagged = true` and `fixate_next_rows` returns `-1`.
In `PERMISSIVE` mode: failed fields are written as null; if `corruptFieldIdx >= 0`, the raw record bytes are written to that column as UTF-8 string.
In `DROPMALFORMED` mode: the record is skipped entirely.

---

## 7. UnsafeRow Serialization

The native engine writes binary Catalyst-compatible records directly into the 4 MB batch buffer:

```
+------------------------------+----------------------------+--------------------+
| Null Bitset (ceil(N/64)*8 B) | Fixed Slots (N * 8 bytes)  | Variable-Width     |
+------------------------------+----------------------------+--------------------+
```

- **Null bitset**: One bit per column; bit `i` set means column `i` is null.
- **Fixed slots**: 8 bytes per column. Primitives stored inline; variable-width types store a packed `(offset:32 | length:32)` pointer into the variable-width section.
- **Variable-width section**: String bytes, nested struct bytes, array bytes. Each block is 8-byte padded.

For `DecimalType(p,s)`:
- Precision ≤ 18: stored inline as scaled `i64` in the fixed slot.
- Precision > 18: parsed as `i128`, converted to Java `BigInteger` byte format (big-endian two's-complement), stored in the variable-width section.

For `StringType` with `encoding = LATIN1`:
- `latin1_to_utf8_size` counts the expanded byte size.
- `latin1_to_utf8_copy` translates bytes ≥ 128 to two-byte UTF-8 sequences before writing.

---

## 8. Telemetry

`FixateTelemetryLogger` reads off-heap counters from the engine and logs a summary per partition to executor stderr on close:

```
[Fixate Telemetry] Path: /path/to/file.gz
  -> Total compressed bytes read               : ...
  -> Total records parsed and emitted           : ...
  -> Thread 1 (Scala Reader) RB1 Full Stalls   : N stalls, total stalled time = X ms
  -> Thread 2 (Odin Parser) RB2 Full Stalls    : N stalls, total stalled time = X ms
  -> Spark Executor Thread RB2 Empty Stalls    : N stalls, total stalled time = X ms
```

These counters are also exposed as custom Spark metrics visible in the Spark UI under the task metrics panel:

- `rb1_full_stalls_count` / `rb1_full_stalls_time_ms`
- `rb2_full_stalls_count` / `rb2_full_stalls_time_ms`
- `rb2_empty_stalls_count` / `rb2_empty_stalls_time_ms`
- `splits_count`, `size_of_files`, `file_index`
