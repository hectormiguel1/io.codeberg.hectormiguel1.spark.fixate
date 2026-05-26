# Fixate: Architectural Design

Fixate is a high-performance Apache Spark DataSource V2 connector for reading fixed-width (and newline-delimited) files. It eliminates JVM heap overhead and GC latency by executing all decompression and field parsing inside a native **Odin** shared library. Parsed records are serialized directly into Spark's binary **UnsafeRow** format in off-heap memory and transferred to the Spark task thread via Java **Project Panama** (Foreign Function & Memory API, Java 21) with zero copy.

---

## 1. System Topology

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart LR
    subgraph JVM["JVM / Spark Executor"]
        direction TB
        BGThread["FixateBackgroundReader\ndaemon thread\nHadoop FSDataInputStream"]:::green
        SparkThread["Spark Task Thread\nFixatePartitionReader.next()"]:::green
        Panama["Java Panama\nForeign Function &amp; Memory API\ndowncall handles"]:::green
    end

    subgraph OffHeap["Off-Heap Panama Arena"]
        direction TB
        RB1["Ring Buffer 1\nraw input bytes (plaintext or gzip)\n(atomic write_ptr / read_ptr)"]:::blue
        BatchBuf["4 MB Batch Row Buffer\nUnsafeRow bytes"]:::blue
    end

    subgraph Native["Native Odin Engine (libfixate_core)"]
        direction TB
        ZLIB["Decode step\ngzip → zlib-ng inflate (AVX-512)\nelse verbatim copy"]:::orange
        SIMD["SIMD delimiter scanner\nAVX-512 (64B) / AVX2 (32B) / SSE2 (16B) / scalar\nchosen at init by CPUID"]:::orange
        FieldParsers["Field Parsers\nSWAR int/long + fast-float\ndecimal i64/i128\nBoolean / String"]:::orange
        AggAccum["Aggregate Accumulators\nCOUNT / SUM / MIN / MAX"]:::orange
    end

    FS["Hadoop FileSystem\n(local / HDFS / S3 / GCS)"]:::blue

    FS -->|"read(ioBufferSize)"| BGThread
    BGThread -->|"MemorySegment.copy\nwrite_ptr += n\nfixate_notify_pushed()"| RB1
    SparkThread -->|"fixate_next_rows()\nisTrivial downcall"| Panama
    Panama --> Native
    RB1 -->|"read input bytes"| ZLIB
    ZLIB -->|"decoded bytes to local_buf"| SIMD
    SIMD -->|"record boundaries"| FieldParsers
    FieldParsers -->|"UnsafeRow bytes"| BatchBuf
    BatchBuf -->|"(addr, size) pointers\nzero copy"| SparkThread
    FieldParsers --> AggAccum

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

---

## 2. DataSource V2 Execution Lifecycle

```mermaid
%%{init: {'theme':'dark'}}%%
sequenceDiagram
    participant Driver as Spark Driver
    participant Optimizer as Catalyst Optimizer
    participant SB as FixateScanBuilder
    participant Executor as Spark Executor
    participant Reader as FixatePartitionReader
    participant BG as FixateBackgroundReader
    participant Odin as Native Odin Engine

    Driver->>SB: new FixateScanBuilder(schema, options)
    Optimizer->>SB: pruneColumns(requiredSchema)
    Optimizer->>SB: pushLimit(n)
    Optimizer->>SB: pushPredicates(predicates)
    Optimizer->>SB: pushAggregation(agg)
    Optimizer->>SB: build()
    SB-->>Driver: FixateScan → FixateBatch

    Driver->>Driver: planInputPartitions()\none FixateInputPartition per file

    Driver->>Executor: serialize FixatePartitionReaderFactory

    Executor->>Reader: new FixatePartitionReader(ctx)
    Reader->>Reader: FixateSchemaCompiler.compileSchema()
    Reader->>Odin: fixate_get_required_memory_size()
    Reader->>Reader: Arena.allocate(size, 64)
    Reader->>Odin: fixate_initialize(blueprint, config, arena)
    Reader->>Odin: fixate_set_aggregates() [if agg pushed]
    Reader->>BG: backgroundReader.start()

    loop per batch
        Executor->>Reader: next()
        Reader->>Odin: fixate_next_rows(engine, 2048, ptrs, sizes)
        Odin-->>Reader: row count (or -2 stall / 0 EOF / -1 error)
        alt stalled
            Reader->>Odin: fixate_wait_for_data()
        end
        Reader->>Reader: reusableRow.pointTo(addr, size)
        Reader-->>Executor: true
        Executor->>Reader: get() → InternalRow
    end

    BG->>Odin: fixate_signal_eof()
    Executor->>Reader: close()
    Reader->>BG: stop()
    Reader->>Odin: fixate_destroy(engine)
    Reader->>Reader: arena.close()
```

Key lifecycle decisions:

1. **Schema requirement.** `FixateDataSource.inferSchema` throws `IllegalArgumentException`. A schema must be supplied via `.schema(userSchema)`.
2. **Column pruning.** Only columns referenced by the query are compiled into the native blueprint tree. Unreferenced columns are never parsed.
3. **Limit pushdown.** `pushLimit` returns `false` so Spark re-enforces the limit as a safety net after the engine.
4. **Filter pushdown.** Comparison predicates (`EqualTo`, `LessThan`, `LessThanOrEqual`, `GreaterThan`, `GreaterThanOrEqual`) on top-level `StringType`, `IntegerType`, `LongType`, `ShortType`, `ByteType`, `DateType`, `FloatType`, `DoubleType`, and `DecimalType` columns, plus `EqualTo` on `BooleanType`, are compiled into native `FilterDefinition` structs evaluated in the engine before a row is emitted. Float/Double compare via the fast-float kernel (Float at f32 precision); Decimal parses field and literal to the same unscaled precision/scale. Additionally, `IsNull` / `IsNotNull` are pushed for any top-level column; `In` is pushed for `Int`/`Long`/`Short`/`Byte`/`String`; `StringStartsWith` is pushed for `String`. Constraints: out-of-range Int/Short/Byte literals are not pushed; `-0.0` Float/Double is normalized to `+0.0`; NaN/Infinity literals are not pushed; filter windows exceeding `record_length` are not pushed. `TimestampType` comparison filters and nested-column filters stay in Spark.
5. **Aggregate pushdown.** Global COUNT/SUM/MIN/MAX with no GROUP BY. The native accumulator path applies any pushed filters before accumulating, so a pushed filter and a pushed aggregate compose correctly (only matching rows are counted/summed). Each partition emits one partial-aggregate row at EOF; Spark merges across partitions. `supportCompletePushDown` returns `false`. **`Decimal SUM` is intentionally declined** — Spark 3.5's V2 SUM rewrite casts the pushed partial back to the original `Decimal(p,s)` before re-summing; any partition partial exceeding precision `p` overflows to NULL, so Spark computes decimal SUM itself with lossless widening. MIN/MAX/COUNT over Decimal still push.
6. **Memory sizing.** `fixate_get_required_memory_size` computes the exact native footprint, and a single `arena.allocate(size, 64)` (out of a per-reader `Arena.ofShared()`) backs the whole engine region; the Odin side initializes a bump-pointer `mem.Arena` over it and never calls `malloc`/`free` during parsing. The same Panama arena also holds the small input structs (blueprint tree, config, filter defs, row-pointer/size arrays).
7. **Partition planning.** Each matched file is mapped to exactly one `FixateInputPartition`. No intra-file splitting occurs.

---

## 3. Threading Model

Fixate uses a **cooperative two-thread model** per partition.

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    subgraph T1["Thread 1 — FixateBackgroundReader (daemon)"]
        Open["fs.open(filePath)"]:::green
        Read["stream.read(tempBuffer)\nioBufferSize bytes"]:::green
        WrapCopy["MemorySegment.copy\nwrap-around ring write"]:::green
        WrPtr["writePtrHandle.setRelease()"]:::green
        Notify["fixate_notify_pushed()\n[sema_post]"]:::green
        Full{"RB1 full?"}:::green
        Park["LockSupport.parkNanos(100_000)\ntrack stall count + time"]:::green
        EOF["fixate_signal_eof()"]:::green
    end

    subgraph T2["Spark Task Thread — FixatePartitionReader"]
        Next["fixate_next_rows(engine, 2048, ptrs, sizes)"]:::orange
        StallQ{"return -2?"}:::orange
        Wait["fixate_wait_for_data()\n[sema_wait]"]:::orange
        PointTo["reusableRow.pointTo(addr, size)\nzero copy"]:::orange
        EOFQ{"return 0?"}:::orange
        Done["next() returns false"]:::orange
        ErrQ{"return -1?"}:::orange
        Throw["throw SparkException"]:::orange
    end

    Open --> Read --> Full
    Full -->|no| WrapCopy --> WrPtr --> Notify --> Read
    Full -->|yes| Park --> Full
    Read -->|EOF| EOF

    Next --> StallQ
    StallQ -->|yes| Wait --> Next
    StallQ -->|no| EOFQ
    EOFQ -->|yes| Done
    EOFQ -->|no| ErrQ
    ErrQ -->|yes| Throw
    ErrQ -->|no| PointTo --> Next

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

**Thread 1 (FixateBackgroundReader)** opens the Hadoop `FSDataInputStream` and reads data in `io_buffer_size`-byte chunks (default 4 MB). It copies each chunk into Ring Buffer 1 using `MemorySegment.copy` with wrap-around arithmetic. When Ring Buffer 1 is full, it parks for 100 microseconds and retries, recording the stall count and duration in the off-heap RB1 header. After writing, it calls `fixate_notify_pushed` (a semaphore post) to wake the Odin loop. On EOF or exception, it calls `fixate_signal_eof`.

**The Spark task thread** calls `fixate_next_rows` in a tight loop. The native engine runs cooperatively on this thread: it drains available input bytes from Ring Buffer 1, decodes them (gzip inflate or verbatim copy), scans record boundaries via SIMD, parses fields, serializes UnsafeRows into the 4 MB batch buffer, and returns up to `MAX_BATCH_SIZE` (2048) row pointers per call. If Ring Buffer 1 is empty and EOF has not been signaled, the engine returns `-2`; the Scala layer calls `fixate_wait_for_data` (semaphore wait) before retrying. On success, `reusableRow.pointTo(null, addr, size)` gives Spark a zero-copy view into the off-heap buffer — no allocation per row.

---

## 4. Off-Heap Memory Arena

The entire memory footprint for one partition reader lives in a single Panama `Arena` allocated at construction time. The Odin engine uses an arena-backed allocator; no `malloc`/`free` occurs during parsing.

```mermaid
%%{init: {'theme':'dark'}}%%
block-beta
    columns 4
    ei["EngineInstance struct\n+ config copy"]:1
    bp["FieldDefinition tree\n(blueprint)"]:1
    hbp["Header blueprint\n(if configured)"]:1
    tbp["Trailer blueprint\n(if configured)"]:1
    rb1h["RB1 Control Header\n(cache-line padded)\n152 bytes"]:1
    rb1d["RB1 Data Buffer\nrb1_size bytes\n(compressed input)"]:2
    lb["Local Decode Buffer\n1 MB (fixed)\n(zlib-ng output / verbatim copy)"]:1
    rb["Row Buffer\nmax_row_size + 64 KB\n(single-row scratch)"]:1
    bb["Batch Row Buffer\n4 MB\n(UnsafeRow output)"]:1
    ps["Parse Schedule\nflat ParseInstruction[]\n(compiled from blueprint)"]:1
    fd["Filter Definitions\n(if filters pushed)"]:1
    tp["Trailer Pool\n(if skip_trailer_lines > 0)"]:1
    cc["Col Cycles Array\nu64 × field_count"]:1
```

### Ring Buffer 1 header detail

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-7:   "capacity (i64) — initialized once"
    8-15:  "write_ptr (i64) — Thread 1 (Scala)"
    16-63: "_pad1 (48 bytes) — cache-line fill"
    64-71: "read_ptr (i64) — Odin engine"
    72-127: "_pad2 (56 bytes) — cache-line fill"
    128-131: "eof (i32) — set by fixate_signal_eof"
    132-135: "_padding"
    136-143: "full_stalls_count (i64) — Thread 1"
    144-151: "full_stalls_time_ns (i64) — Thread 1"
```

`write_ptr` and `read_ptr` are separated by 48 and 56 bytes of padding respectively to prevent false sharing between the two threads. Both are monotonically increasing byte counters; the modular index into the circular data buffer is `ptr % capacity`.

---

## 5. Native Parse Pipeline

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    RB1in["Ring Buffer 1\nraw input bytes"]:::blue
    Drain["rb1_unread_data()\ndrain available bytes"]:::orange
    Decomp["config.compressed?\ngzip → io_thread_decompress_chunk (zlib-ng, AVX-512)\nelse → io_thread_copy_chunk (verbatim)\noutput → local_buf"]:::orange
    ModeQ{"record_length > 0?"}:::orange
    FixedSlice["Slice exactly\nrecord_length bytes"]:::orange
    DelimScan["SIMD eng.dispatch.char_search()\nAVX-512 / AVX2 / SSE2 / scalar\nscan for line_delimiter"]:::orange
    BoundsQ{"fixed_bounds_safe?"}:::orange
    BoundsCheck["validate_record_bounds()\nrecord len == record_length"]:::orange
    TypeQ{"record type\nindicator?"}:::orange
    HeaderRoute["write_header_row()"]:::orange
    TrailerRoute["buffer in pending_raw_pool"]:::orange
    DataRoute["parse_fields_flat()\nflat ParseSchedule loop"]:::orange
    FilterQ{"pushed filters\npass?"}:::orange
    NullCheck["is_field_null()\nblank-as-null + null_guard"]:::orange
    WriteRow["UnsafeRow serialization\n→ batch_row_buffer"]:::orange
    AggQ{"agg_mode?"}:::orange
    AggAccum["agg_update_record()\nupdate AggState accumulators"]:::orange
    EmitRow["emit row pointer\nto Spark"]:::orange

    RB1in --> Drain --> Decomp --> ModeQ
    ModeQ -->|fixed| FixedSlice
    ModeQ -->|delimited| DelimScan
    FixedSlice --> BoundsQ
    DelimScan --> BoundsQ
    BoundsQ -->|safe, skip check| TypeQ
    BoundsQ -->|unsafe| BoundsCheck --> TypeQ
    TypeQ -->|header| HeaderRoute
    TypeQ -->|trailer| TrailerRoute
    TypeQ -->|data| DataRoute
    DataRoute --> FilterQ
    FilterQ -->|pass| NullCheck --> WriteRow
    FilterQ -->|fail| DataRoute
    WriteRow --> AggQ
    AggQ -->|yes| AggAccum
    AggQ -->|no| EmitRow

    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

### Decode step (compression vs plaintext)

The decode step is selected by `EngineConfig.compressed` (byte offset 6, set from the `compression` reader option; default `false`/plaintext):

- **Plaintext** (`compressed == false`, default): `io_thread_copy_chunk` copies the unread Ring Buffer 1 bytes verbatim into `local_buf` (handling the ring wrap-around), advances the read pointer, and posts the space semaphore. The zlib-ng decompressor is never initialized.
- **Gzip** (`compressed == true`): `io_thread_decompress_chunk` feeds the unread bytes to zlib-ng (`windowBits = 47`, auto GZIP/zlib/deflate header detection) and writes inflated output into `local_buf`. `io_thread_setup_stream_inputs` points zlib's `next_in` **directly** at Ring Buffer 1's contiguous span up to the ring boundary (no staging copy); when the unread span wraps the ring, the wrapped tail is consumed on the next call once the read index wraps to `0`.

`local_buf` (the decode output buffer) is a **fixed 1 MB** (`FixateConstants.DECODE_BUFFER_SIZE`), threaded to the native engine as the `decode_buf_size` parameter on `fixate_initialize` / `fixate_get_required_memory_size`. It is deliberately decoupled from `io_buffer_size` (the disk-read chunk) — the two are independent concerns. A `perf` profile showed inflate's CPU share rising *monotonically* with this buffer (≈3.5% at 1 MB → 4.4% at 4 MB → 5.5% at 16 MB): a larger buffer spills L2 and makes inflate's sequential output writes miss cache, while the parser gained no i-cache benefit from running longer between refills. So smaller is better, floored only by the need to comfortably exceed one record (~KB).

> **Performance note.** An earlier implementation staged the *entire* unread RB1 span (up to `rb1_size`) into a temporary `rb1_temp_buf` on every inflate step, even though inflate only consumed enough input to fill its output buffer — a hundreds-fold memcpy amplification that scaled with `rb1_size`. Feeding the contiguous span directly (and removing `rb1_temp_buf` entirely) dropped a full-parse pass on a 12 × 1.2 GB gzip dataset from ~410–440 s to ~138 s (~3×), with libc `memcpy` falling from 44.3% to 0.3% of CPU in a `perf` profile. The workload is now parse-bound (~50% parsing, ~12% JVM, ~1% inflate).

zlib-ng is statically linked and compiled with AVX-512. It runtime-dispatches AVX-512 variants relevant to the inflate/decompression path on capable CPUs — `inflate_fast_avx512`, `chunkmemset_safe_avx512`, and `crc32_vpclmulqdq_avx512` (gzip's CRC32 over the decompressed bytes), plus `adler32_avx512` for zlib streams — via its own CPUID dispatch, so nothing needs enabling. (`compare256_avx512` / `longest_match_avx512` also exist but are deflate-only and not used by Fixate's read path.)

The Scala `FixatePartitionReader.validateCompression()` peeks the file's leading magic bytes and fails fast (clear `IllegalArgumentException`) if the declared `compression` contradicts the content, detecting gzip, zstd, xz, bzip2, lz4, and framed-snappy signatures (only gzip/zlib is supported; the rest are reported as unsupported). A weak 2-byte zlib heuristic is consulted only in the `compression=gzip` direction, since it collides with numeric plaintext.

### Record demarcation

- **Delimited mode** (`record_length == 0`): The engine scans for the `line_delimiter` byte (default `\n`) using the runtime-selected SIMD function.
- **Fixed-width mode** (`record_length > 0`): The engine slices exactly `record_length` bytes. A `fixed_bounds_safe` flag is set at initialization when every field's `offset + length` falls within `record_length`, allowing the per-field bounds check to be skipped on the hot path.

### SIMD delimiter scanning

`char_search_select()` is called once at engine initialization and its result is stored in the engine's `Dispatch` table (see *Kernel dispatch table* below); record demarcation calls it as `eng.dispatch.char_search`. It returns the best available function pointer:

- `char_search_avx512` — loads 64-byte `simd.u8x64` vectors, broadcasts the delimiter, compares with `simd.lanes_eq`, extracts a 64-bit lane mask via `simd.extract_msbs`, finds the first match with `intrinsics.count_trailing_zeros`. Gated `@(enable_target_feature="avx512f,avx512bw,avx512vl")`; `avx512vl` is required because the 64-lane compare legalizes through 256-bit masked compares.
- `char_search_avx2` — loads 32-byte `simd.u8x32` vectors, broadcasts the delimiter, compares with `simd.lanes_eq`, extracts a bit mask via `simd.extract_msbs`, finds the first match with `intrinsics.count_trailing_zeros`.
- `char_search_simd128` — same approach with 16-byte `simd.u8x16` vectors (SSE2 on x86, NEON on ARM64).
- `char_search_scalar` — byte-by-byte fallback for tail bytes.

Selection order is **AVX-512 (64B) → AVX2 (32B) → SSE2 (16B) → scalar, chosen at init by CPUID**. On x86_64: AVX-512 when `avx512f` + `avx512bw` + `avx512vl` are all present at runtime, else AVX2 if available, else SSE2. On ARM64: always the 128-bit NEON path. Selection is purely runtime — the shared library still builds for baseline x86-64 and only executes the AVX-512 instructions on capable CPUs.

### Parse schedule (flat layout)

`blueprint.build_parse_schedule` pre-computes a flat `ParseInstruction` slice from the recursive `FieldDefinition` tree. The hot path iterates this flat slice with a single `#partial switch` on `type_code`, avoiding recursive function calls and improving branch predictability and cache locality.

### Kernel dispatch table

The byte-scan and numeric-parse kernels are resolved once at init and bundled into a single `Dispatch` struct (`char_search`, `parse_long`, `parse_f64`, `parse_decimal`) stored on `EngineInstance.dispatch`. `fixate_initialize` populates it — `char_search = char_search_select()`, `parse_long = parse_long_fast`, `parse_f64 = parse_f64_fast`, `parse_decimal = parse_decimal_fast` — and the per-field hot loops call straight through `eng.dispatch.<kernel>(...)`. This removes per-call CPU-feature queries and type-keyed re-selection, and lets a faster kernel be slotted in behind the pointer without touching the loops. It replaced the engine's old single `char_search_fn` function-pointer field.

### SWAR integer parsing

`parse_long_fast` accumulates a sign, then parses **8 ASCII digits per 64-bit word**: `swar_all_digits` branchlessly validates that a little-endian-loaded word is all digits, and `parse_8_digits_swar` masks each byte to its low nibble and folds adjacent 1→2→4→8 digit groups with three multiply/shift steps. A word containing a non-digit breaks out to the scalar tail loop, which re-scans it and returns the parse failure. The SWAR path is gated on `ODIN_ENDIAN == .Little` (the digit-fold constants assume that byte order). It also takes a **width-aware fast path**: ≤18-digit inputs skip the per-digit overflow-guard divide (10^18 − 1 < i64 max cannot overflow), keeping the precise per-digit guard only for 19+ digit inputs — the common fixed-width numeric case avoids a hardware divide per digit. A leading-space-trimmed slice with no non-digit bytes parses in one pass, eliminating an explicit whitespace-strip phase for well-formed numeric fields.

### Fast-float kernel

`parse_f64_fast` (the default behind `eng.dispatch.parse_f64`) takes the **Clinger fast path**: it accumulates the significant digits of a plain fixed-point decimal into a u64 mantissa, tracking the fractional digit count as `scale`, then divides by `10^scale`. When `digits ≤ 15` (mantissa fits in 2^53) and `scale ≤ 22`, both `f64(mantissa)` and `POW10_F64[scale]` are exactly representable, so the single division is correctly rounded — bit-identical to `strconv.parse_f64`. Exponent form, too many digits, a large scale, or any unexpected byte falls back to `strconv.parse_f64`, so the result always matches the scalar parser exactly.

### Date & timestamp parsing

`DateType` / `TimestampType` are parsed by the `fixdatetime` package (`datetime/datetime.odin`) using a **general pattern interpreter** — it walks the `format` and the input together, reading digit runs for each token (`yyyy`/`uuuu`/`yy`, `MM`/`M`, `dd`/`d`, `HH`/`H`, `mm`, `ss`, `SSS…`), matching literals and `'…'`-quoted sections exactly, and requiring the whole input to be consumed. Any well-formed fixed-width pattern is supported, not a fixed allow-list; examples include `yyyyMMdd`, `uuuuMMdd`, `yyyy-MM-dd`, `dd-MM-yyyy`, `yyyy-MM-dd HH:mm:ss`, `.SSS` fractional, and combinations thereof. Months and per-month days are validated with correct leap-year rules; out-of-range values fail (→ null in `PERMISSIVE`, error in `FAILFAST`). A missing day defaults to 1; missing time to 00:00:00.

**Year token semantics.** The `yyyy` (year-of-era) token requires a positive year and rejects year 0 (1 BCE) as invalid. The proleptic `uuuu` (ISO calendar week-year) token accepts year 0. Pathological inputs producing year values that overflow the i32 epoch-day computation yield null rather than propagating the overflow.

For `TimestampType`, the wall-clock is converted to a UTC instant via: (1) an **offset token** in the value — `X` (`±HH`/`Z`), `XX` (`±HHMM`), `XXX` (`±HH:MM`) — parsed per row (DST-correct); else (2) a **fixed column offset** the Scala side conveys by appending a NUL-delimited `\x00TZ<seconds>` suffix to the `format` bytes (resolved from the column's `timezone` metadata; the parser strips and applies it); else (3) UTC. DST-bearing IANA zone names in the `timezone` metadata are rejected with a clear error — use an offset token in the format for per-row DST correctness. The public `parse_date` / `parse_timestamp` signatures are unchanged — the tz offset rides inside the existing `format_ptr`/`format_len` bytes, so no struct/FFI layout changed.

---

## 6. Decimal Parsing

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    Input["raw bytes from record\n(slice off:off+len)"]:::orange
    SkipWS["skip leading whitespace"]:::orange
    Sign["parse sign (+ / -)"]:::orange
    PrecQ{"precision ≤ 18?"}:::orange
    I64Path["i64 accumulator\nparse_decimal_generic(T=i64)\nmax_val = 9223372036854775807"]:::orange
    I128Path["i128 accumulator\nparse_decimal_generic(T=i128)"]:::orange
    Digits["accumulate_single_digit()\ndigit × scale tracking\ndiscarded_digit for rounding"]:::orange
    Pad["decimal_apply_padding()\nmultiply for missing scale digits"]:::orange
    Round["decimal_apply_rounding()\nHALF_UP / HALF_EVEN / DOWN"]:::orange
    Limit["enforce precision limit\naccum < 10^precision?"]:::orange
    OkQ{"ok?"}:::orange
    StoredQ{"precision ≤ 18?"}:::orange
    InlineI64["store as inline i64\nin fixed slot (8 bytes)"]:::blue
    BigInt["i128_to_biginteger_bytes()\nstrip sign-extension bytes\nstore in var-len section"]:::blue
    NullOrErr["null (PERMISSIVE/DROP)\nor error (FAILFAST)"]:::orange

    Input --> SkipWS --> Sign --> PrecQ
    PrecQ -->|yes| I64Path
    PrecQ -->|no| I128Path
    I64Path --> Digits
    I128Path --> Digits
    Digits --> Pad --> Round --> Limit --> OkQ
    OkQ -->|yes| StoredQ
    OkQ -->|no| NullOrErr
    StoredQ -->|yes| InlineI64
    StoredQ -->|no| BigInt

    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
    classDef blue fill:#1f3b2f,stroke:#4ade80,stroke-width:2px,color:#f1f5f9
```

The decimal parser uses a generic procedure parametric over the accumulator type (`i64` for precision ≤ 18, `i128` for precision > 18). A precomputed `POWERS_OF_10[39]` table avoids per-digit multiplication for scale adjustment. For precision > 18, `i128_to_biginteger_bytes` converts the result to Java `BigInteger` format (big-endian two's-complement, minimal sign-extension byte) for storage in the UnsafeRow variable-width section.

---

## 7. Aggregate Pushdown

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    AggReq["Spark requests aggregate pushdown\npushAggregation(aggregation)"]:::green
    GroupQ{"groupByExpressions\nnon-empty?"}:::green
    Decline2["decline pushdown\n(no GROUP BY support)"]:::green
    Compile["FixateAggregateCompiler.compile()\nfor each AggregateFunc"]:::green
    SupportQ{"Supported?\nCOUNT★ (any) / COUNT(col)·MIN·MAX\n(numeric + Date + Timestamp + Boolean)\nSUM (Int/Long/Short/Byte/Float/Double only;\nDecimal SUM intentionally declined — Spark 3.5 narrowing)"}:::green
    Accept["return Some(FixateAggSpec)\npushedAgg = Some(spec)"]:::green
    Decline3["return None\naggregation stays in Spark"]:::green
    SetAgg["fixate_set_aggregates()\nwrite 48-byte FixateAggDef array\n(incl. per-column null sentinel\n+ Date/Timestamp format)\nto off-heap"]:::orange
    Scan["engine scans entire file\napply pushed filters → matching rows\nagg_update_record() per matching DATA record\nno individual rows emitted"]:::orange
    EOFEmit["agg_emit_partial()\none partial UnsafeRow at EOF\n(per partition)"]:::orange
    SparkMerge["Spark merges partial aggregates\nacross partitions (final result)"]:::green

    AggReq --> GroupQ
    GroupQ -->|yes| Decline2
    GroupQ -->|no| Compile
    Compile --> SupportQ
    SupportQ -->|yes| Accept --> SetAgg --> Scan --> EOFEmit --> SparkMerge
    SupportQ -->|no| Decline3

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
```

When aggregate pushdown is accepted, the engine switches to accumulator mode. For each DATA record it calls `agg_update_record`, which updates the `AggState` for each aggregate definition. `COUNT(col)` covers **any leaf type** including `String` (it only needs null detection); `MIN`/`MAX` cover the numerics plus `Date` (epoch days), `Timestamp` (epoch micros), and `Boolean` (`false < true`); `SUM` is numeric-only (`Byte`/`Short`/`Int`/`Long`/`Float`/`Double`). **`Decimal SUM` is intentionally declined by the Scala compiler** (`FixateAggregateCompiler.sumType` returns `None` for `DecimalType`): Spark 3.5's V2 SUM rewrite always casts the pushed partial column back to the original `Decimal(p,s)` before re-summing, so a per-partition partial exceeding precision `p` overflows to NULL regardless of what partial type is declared. Spark computes decimal SUM itself with lossless widening to `Decimal(p+10,s)`. MIN/MAX/COUNT over Decimal still push — their partials are actual element values that fit within `Decimal(p,s)`. Aggregate pushdown is also **declined under `mode=DROPMALFORMED`** (the accumulator never drops a malformed record, so Spark does the full parse + drop + aggregate):

| Op | Accumulator field | Condition |
|---|---|---|
| `COUNT_STAR` (0) | `acc_i64 += 1` | Always (counts every DATA record, including all-null rows) |
| `SUM` (1) | `acc_i64` (Int/Long/Short/Byte) or `acc_f64` (Float/Double) | Field is non-null; Decimal SUM is declined (Spark computes it) |
| `MIN` (2) | Same, with `seen` guard | Field is non-null, value is less than current |
| `MAX` (3) | Same, with `seen` guard | Field is non-null, value is greater than current |
| `COUNT(col)` (4) | `acc_i64 += 1` | Field is non-null |

Date/Timestamp values fold through `acc_i64` after format-aware parsing (the format travels in `FixateAggDef.format_ptr/_len`, offsets 32 / 24), and Booleans fold as `0`/`1`. `SUM` is reached only for integral/float columns; Spark never asks for `SUM` over date/timestamp/boolean.

**Null parity with the full-parse path.** `agg_update_record` applies the *same* three null conditions the field parser applies, in order: (1) global `blank_as_null` / `null_guard` via `is_field_null`, (2) the per-column `null_value` sentinel carried in `FixateAggDef.null_value_ptr/_len` (offsets 16 / 12 in the 48-byte struct), and (3) `zero_numerics_as_null` (a parsed numeric `0` is treated as null; not applied to booleans). So a pushed aggregate ignores exactly the rows Spark would see as null.

At EOF, `agg_emit_partial` writes one `UnsafeRow` with the partial results into `batch_row_buffer`. `COUNT(*)` / `COUNT(col)` always emit a non-null long (0 if no rows). `SUM` / `MIN` / `MAX` emit **NULL** (not 0) when `state.seen == false`, i.e. when zero non-null values were seen. Spark receives this single row per partition and performs the final cross-partition merge (`supportCompletePushDown = false`).

---

## 8. UnsafeRow Memory Layout

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-7:    "Null Bitset — ceil(N/64)×8 bytes\nbit i set → column i is null"
    8-15:   "Fixed Slot 0 — 8 bytes\nprimitive inline or (offset:32|length:32) pointer"
    16-23:  "Fixed Slot 1 — 8 bytes"
    24-31:  "… Fixed Slot N-1 — 8 bytes"
    32-39:  "Variable-Width Section start\nString bytes, struct bytes, array bytes\n8-byte padded blocks"
```

**Fixed slot encoding per type:**

| Type | Encoding |
|---|---|
| `IntegerType` | `i32` in low 4 bytes (high 4 bytes zero) |
| `LongType` | `i64` |
| `BooleanType` | `i32` (0 or 1) |
| `ShortType` | `i16` |
| `ByteType` | `u8` |
| `FloatType` | `f32` |
| `DoubleType` | `f64` |
| `DecimalType(p≤18,s)` | scaled `i64` unscaled value (inline) |
| `DecimalType(p>18,s)` | packed `(offset:32 | length:32)` → BigInteger bytes in var-len section |
| `StringType` | packed `(offset:32 | length:32)` → UTF-8 bytes in var-len section |
| `StructType` | packed `(offset:32 | length:32)` → nested UnsafeRow bytes in var-len section |
| `ArrayType` | packed `(offset:32 | length:32)` → UnsafeArrayData in var-len section |

**Latin-1 encoding.** When `encoding = ISO-8859-1`, `latin1_to_utf8_size` first calculates the expanded byte size (each byte ≥ 128 becomes a 2-byte UTF-8 sequence), then `latin1_to_utf8_copy` performs the translation before writing to the var-len section.

### Null-bitset invariant (write-exactly-once)

`row_writer_init` zeroes the entire null bitset once (nested arrays via `write_nested_array_init`). Building on that, **every field in a row is written exactly once — a value OR a null, never both** — and the typed `row_writer_write_*` procedures **do not clear the per-field null bit** (it is already 0 from init). Only `row_writer_write_null` ever *sets* a bit. This removes a per-field read-modify-write on a hot cache line (measurable at 100+ columns/row) and the write-after-write hazard between adjacent same-word field writes.

The corollary for the header/trailer row builders: they must null only the fields a record type does **not** populate — never "null all fields then overwrite". Pre-nulling a field that is subsequently given a value would leave its null bit set after the value write, silently nulling a populated column (this was a real bug, since fixed). `write_header_row` / `write_trailer_row` therefore skip the `record_type` and header/trailer struct fields when nulling the remainder.

A related parser micro-optimization: `parse_long_fast` skips the per-digit overflow-guard divide for ≤18-digit inputs (10^18 − 1 cannot overflow i64), keeping the precise per-digit guard only for 19+ digit inputs.

---

## 9. Telemetry

`FixateTelemetryLogger` reads off-heap counters from the engine at partition close and logs a summary to executor stderr. Counters are also reported as custom Spark `CustomSumMetric` values visible in the Spark UI:

| Metric name | Source | Description |
|---|---|---|
| `rb1_full_stalls_count` | RB1 header (off-heap) | Times Thread 1 had to wait for Ring Buffer 1 to drain |
| `rb1_full_stalls_time_ms` | RB1 header (off-heap) | Total milliseconds Thread 1 spent waiting |
| `empty_stalls_count` | `EngineInstance.empty_stalls_count` | Times the Odin engine waited for input in Ring Buffer 1 |
| `empty_stalls_time_ms` | `EngineInstance.empty_stalls_time_ns` | Total milliseconds the engine spent input-waiting |
| `uncompressed_bytes_read` | `EngineInstance.uncompressed_bytes` | Total uncompressed (decompressed, or verbatim for plaintext) bytes the task processed into `local_buf`; a cheap running counter incremented by inflate's produced bytes per step |
| `splits_count` | Always 1 | One partition per file |
| `size_of_files` | `FileStatus.getLen` | Compressed byte size of the file |
| `file_index` | `FixateInputPartition.fileIndex` | Zero-based file index within the glob |

The `empty_stalls_*` metrics were formerly prefixed `rb2_empty_stalls_*`; they have always measured the parser's input-wait stalls (never a second ring buffer). The vestigial `rb2_full_stalls_*` metrics — which were always 0 — have been removed.

**Uncompressed-bytes accumulator.** The `uncompressed_bytes_read` DSv2 custom metric shows in the SQL UI but Spark does not surface DSv2 custom-metric values as task accumulables, so external tooling (e.g. the benchmark listener) reads back `0`. To make the total readable, `FixateScan` also creates a driver-side named Spark `LongAccumulator` (`fixate_uncompressed_bytes`); each task `add`s its native uncompressed-byte count (`FixateTelemetryLogger.finalUncompressedBytes`) at `close()`. A named accumulator reliably appears in `SparkListenerTaskEnd` accumulables, so tooling can sum the full uncompressed footprint of the scan. The DSv2 metric is retained for the SQL UI; the accumulator is the machine-readable path.
