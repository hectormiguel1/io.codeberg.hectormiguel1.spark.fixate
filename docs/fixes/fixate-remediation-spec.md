# Fixate Spark — Remediation Specification

**Audience:** an LLM coding agent with repo access at the project root
(`io.codeberg.hectormiguel1.spark.fixate/`).

**Source under review:**
- Native engine: `fixate-core/src/*.odin` (Odin language)
- Spark integration: `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/*.scala`
- Build: `Makefile`, `fixate-core/Makefile`, `fixate-spark/pom.xml`
- Tests: `fixate-spark/src/test/scala/.../FixateSpec.scala`

**How to use this document.** Each task has a stable ID, file/line refs, a
description of the current behavior, the required change, and acceptance
criteria. Tasks are ordered by priority (P0 → P4). Work top-down inside each
priority band. Do not skip the verification step — most P0/P1 items need a
new or modified test in `FixateSpec.scala`.

**Style conventions for your patches.**
- Preserve existing formatting and naming conventions in each file.
- Native-engine identifiers are `snake_case`; Scala uses `camelCase`/`PascalCase`.
- When you add a constant or enum that exists on both sides of the FFI, define
  it once on the Odin side and mirror it explicitly in `Layouts.scala` (or a
  new `Constants.scala`) with a comment pointing to the canonical definition.
- After any change to the Odin/Scala struct layouts, update both sides and the
  `Zero-Copy Panama Layout Assertions: Struct Sizes` test.

---

## P0 — Correctness, security, privacy

These must be fixed first. Several are silent data-corruption or
private-data-leak bugs.

### P0-1. Remove hardcoded developer home directory

**File:** `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/NativeLibLoader.scala`

**Lines:** around 38–46 (the dev-fallback path block in the `libLookup` val).

**Problem.** A literal path `/home/hectorr/Development/fixate-spark/fixate-core`
is checked into the loader as a fallback. This leaks a username, embeds a
private filesystem layout in a public artifact, and on any machine that
happens to host that path will silently load whatever shared library lives
there.

**Fix.**
1. Delete the literal path from the `paths` sequence.
2. Keep the other two fallbacks (`cwd.resolve(libName)` and
   `cwd.resolve(s"fixate-core/$libName")`).
3. Optionally read an additional fallback from the env var
   `FIXATE_NATIVE_LIB_DIR` if set, so contributors can override locally
   without editing source.

**Acceptance.**
- `grep -r "hectorr" .` returns nothing.
- `grep -r "/home/" fixate-spark/src` returns nothing.
- Loading still works from the JAR resources (primary path) and from a
  developer build (cwd or `fixate-core/` directory).

---

### P0-2. Detect integer overflow in `parse_int_fast` and `parse_long_fast`

**File:** `fixate-core/src/writer_helpers.odin`

**Procedures:** `parse_int_fast` (around lines 29–73), `parse_long_fast`
(around lines 76–120).

**Problem.** The accumulator loop is `accum = accum * 10 + i32(c - '0')` (or
`i64` for the long variant) with no overflow guard. An 11-character
fixed-width field containing digits beyond `i32` range silently wraps to a
wrong value. Spark's built-in CSV reader returns `null` in this case.

**Fix.** Detect overflow before mutating `accum`. Use a positive-domain
accumulator and only apply the sign at the end. Two clean options:

**Option A — branchless threshold check (recommended).**
For `i32`: positive limit is `2_147_483_647`; for negative, `2_147_483_648`.
Before each multiply, check `accum > (MAX - digit) / 10`. Same shape for `i64`
with `9_223_372_036_854_775_807` / `9_223_372_036_854_775_808` limits. On
overflow, return `(0, false)`.

**Option B — overflow intrinsic.**
Odin exposes `intrinsics.overflow_mul` / `overflow_add`. Use those if
available in the Odin version pinned by the project.

For the asymmetric-negative case (`-2_147_483_648` as i32, `-9_223_372_036_854_775_808` as i64),
make sure the parser does not reject the minimum value. The cleanest approach
is to accumulate as `u64` then bounds-check against `MAX + (neg ? 1 : 0)` and
cast at the end.

**Acceptance.**
- Add tests in `FixateSpec.scala`:
  - `"11-digit value in IntegerType field returns null in PERMISSIVE / errors in FAILFAST"`
  - `"20-digit value in LongType field returns null in PERMISSIVE / errors in FAILFAST"`
  - `"Int.MinValue (-2147483648) parses correctly"`
  - `"Long.MinValue (-9223372036854775808) parses correctly"`
- Both `parse_int_fast` and `parse_long_fast` return `(0, false)` on overflow.

---

### P0-3. Stop silent truncation in `row_writer_write_string` and `row_writer_write_decimal_large`

**File:** `fixate-core/src/unsafe_row.odin`

**Procedures:** `row_writer_write_string` (lines 104–130) and
`row_writer_write_decimal_large` (lines 134–153).

**Problem.** Both write the offset/length pair into the fixed slot
unconditionally, then guard the actual byte copy with
`if length > 0 && offset + length <= len(writer.buffer)`. If the buffer is
exhausted, the slot still claims `length` bytes at `offset`, but those bytes
are never written. The consumer (Spark `UnsafeRow`) will read whatever stale
bytes happen to be there.

**Fix.** Bail out early when the buffer cannot hold the payload. Three
reasonable options, in order of preference:

1. **Resize before write.** Hand the writer access to the engine so it can
   grow `engine.row_buffer` and re-init the writer. `engine_row_buffer_init`
   currently allocates `calculated + 65536` bytes; if that's exceeded, allocate
   `max(2 * current, needed)` and retry. Make this the default behavior.
2. **Flag and fail.** Set `engine.error_flagged = true` and return without
   writing the slot. The engine's `FAILFAST` path already surfaces this back
   to Spark as a SparkException.
3. **Truncate explicitly.** If a truncation policy is desired, write only
   what fits and update the slot's encoded length to match the bytes actually
   copied. Never encode a length larger than the bytes written.

For decimals in particular, truncation is wrong by definition — pick option
1 or 2.

Also: in `row_writer_init`, replace `mem.zero(...)` of the variable-section
boundary with zeroing the *entire* buffer if you keep option 3 anywhere. The
current zero-only-up-to-`current_var_offset` permits stale data to leak into
later string writes after the buffer is reused.

**Acceptance.**
- New test: write a row whose string column exceeds `row_buffer` capacity.
  In FAILFAST mode the read should raise `SparkException`; in PERMISSIVE the
  buffer should grow and the value should round-trip unchanged.
- New test: write a Decimal(38, 10) with 38 significant digits; the byte
  representation read back via `Decimal.toJavaBigDecimal` matches the input.

---

### P0-4. Detect i128 overflow in `parse_decimal_fast`

**File:** `fixate-core/src/decimal_parser.odin`

**Procedure:** `parse_decimal_fast` (lines 5–77).

**Problem.** The accumulator `accum: i128 = 0` is multiplied by 10 for each
digit. `i128` holds roughly 39 significant decimal digits; a 40-digit input
silently overflows. There is also no enforcement of the schema's precision —
a `Decimal(18, 2)` schema will accept arbitrarily large inputs.

**Fix.**
1. Accept a `precision: int` parameter in addition to `scale`.
2. Track the number of significant digits seen (excluding leading zeros and
   the decimal point). If it exceeds `precision`, return `(0, false)`.
3. Independently guard the i128 multiply against overflow with the same
   threshold pattern as P0-2 (max i128 ≈ `1.7e38`).
4. Update all callers (`writer_helpers.odin` decimal-path) to pass
   `precision` from `FieldDefinition.precision`.

**Acceptance.**
- New test: `Decimal(5, 2)` field given `"99999.99"` succeeds, `"999999.99"`
  is rejected.
- New test: `Decimal(38, 10)` field given a 38-significant-digit input
  succeeds, 39 digits fails.

---

## P1 — Performance and core architectural claims

This is the bucket that brings the implementation in line with the README's
claims, or — where that's infeasible — corrects the README.

### P1-1. Make `next()` actually zero-copy

**File:** `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/FixatePartitionReader.scala`

**Method:** `next()` (around lines 641–662).

**Problem.** Despite the README's "Direct InternalRow mapping (Zero-Copy)"
claim, the current implementation allocates a fresh `Array[Byte]` per row,
copies the native bytes into it, then calls
`UnsafeRow.pointTo(byte[], int)`. This adds a per-row heap allocation and a
memcpy on the hottest path in the system.

**Fix.** Use the off-heap-capable overload:
`UnsafeRow.pointTo(Object baseObject, long baseOffset, int sizeInBytes)`.
Pass `null` for `baseObject` (signaling absolute addressing) and the raw
address from the `MemorySegment` as `baseOffset`. Spark's `UnsafeRow` reader
uses `Platform.getInt`/`getLong` etc., which handle the null-base + absolute-
address case via sun.misc.Unsafe natively.

Reuse a single `UnsafeRow(fieldCount)` instance across calls — allocate once
in the constructor, repoint each call. This eliminates the per-row Scala
allocation.

```scala
// In the class body (allocate once):
private val reusableRow = new UnsafeRow(fieldCount)

override def next(): Boolean = {
  val rowPtr = NativeLibLoader.fixate_next_row.invoke(engineHandle, outSizeSegment)
    .asInstanceOf[MemorySegment]
  val rowSize = outSizeSegment.get(ValueLayout.JAVA_INT, 0L)
  if (rowSize < 0) throw new SparkException("Fixate native parsing error")
  if (rowSize == 0 || rowPtr == null || rowPtr.address() == 0) return false
  reusableRow.pointTo(null, rowPtr.address(), rowSize)
  currentInternalRow = reusableRow
  recordsEmitted += 1
  true
}
```

**Critical lifetime caveat.** The native engine reuses one `row_buffer` per
engine and overwrites it on each `fixate_next_row` call (see
`main.odin:147–150` and `commit_output_slot` in `writer_helpers.odin`). A
zero-copy `UnsafeRow` is therefore valid *only until the next call to
`next()`*. Spark's `DataSourceV2` contract permits this — consumers must
either copy or finish using the row before calling `next()` again. Add a
clear comment on `next()` documenting this and verify with a test that uses
`.collect()` (which copies) versus an iterator-only path.

**Acceptance.**
- Allocation profile under JFR or async-profiler shows no per-row
  `Array[Byte]` or `UnsafeRow` allocation.
- All existing tests pass without modification.
- New test: read 100k rows; assert that `Runtime.getRuntime.totalMemory()`
  growth between the 1000th and 100000th row is bounded (no linear leak).

---

### P1-2. Move `InputFileBlockHolder.set` out of the hot loop

**File:** `FixatePartitionReader.scala`

**Method:** `next()` (line 642).

**Problem.** `InputFileBlockHolderAccessor.set(filePath, 0L, -1L)` is called
on every row. This is per-thread-local state that only needs to be set once
per partition.

**Fix.** Move the call to the constructor (or the first call of `next()`,
gated by a `var inputFileSet = false`). Pair it with the existing
`InputFileBlockHolderAccessor.unset()` already in `close()`.

**Acceptance.**
- Profiling shows `InputFileBlockHolderAccessor.set` called once per
  partition.
- The `Support input_file_name() built-in function` test still passes.

---

### P1-3. Cache CPU feature detection

**File:** `fixate-core/src/char_search.odin`

**Procedure:** `char_search_dispatch` (lines 67–74).

**Problem.** `info.cpu_features()` is invoked on every dispatch call. The
feature set is invariant for the lifetime of the process.

**Fix.** Resolve the dispatch target once at engine init and store a function
pointer in `EngineInstance`. Two ways:

1. **Function pointer field.** Add
   `char_search_fn: proc(s: ^byte, c: u8, n: int) -> int` to
   `EngineInstance` and populate it in `fixate_initialize` after detecting
   features. Replace all current callers of `char_search_dispatch` with
   `engine.char_search_fn(...)`.
2. **Package-level once.** Use a `@(init)` proc and a package-level variable
   if you don't want to thread the engine pointer to every caller.

Also rename `char_search_sse2` to `char_search_portable` or
`char_search_simd128` — on ARM64 Odin's `simd.u8x16` compiles to NEON, so
the current name is misleading. If you want a true scalar fallback,
`char_search_scalar` already exists; have the dispatch logic actually use it
when neither AVX2 nor NEON-equivalent is present.

**Acceptance.**
- A microbenchmark scanning a 1 MiB buffer shows no measurable per-call
  overhead from feature detection.
- `objdump -d libfixate_core.so` shows AVX2 instructions only inside the
  AVX2-tagged function.

---

### P1-4. Fix memory ordering on the SPSC ring buffer

**Files:**
- `fixate-core/src/ring_buffer.odin`
- `fixate-core/src/parser_thread.odin`
- `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/FixatePartitionReader.scala` (around lines 575–624)

**Problem.** The producer (Scala thread) writes `write_ptr` then issues
`VarHandle.fullFence()`. The consumer (Odin thread) reads `write_ptr` with a
plain load on each loop iteration. No acquire fence on the consumer side, no
release fence on the producer side (only a full fence, which is more than
needed but in the wrong relative position to constitute a release-acquire
pair). On x86 this works by accident due to TSO; on ARM64 (a build target)
the consumer can observe a stale `write_ptr` after the data is written.

**Fix.** Convert the two cross-thread pointers to atomic loads/stores with
proper ordering on both sides.

**Scala side (producer of `write_ptr`, consumer of `read_ptr`).** Use
`MemorySegment` with `VarHandle` and `MemoryLayout.varHandle(...)`, or fall
back to `Unsafe.getLongVolatile`/`putLongOrdered`. The semantically correct
pattern:
- Write payload bytes into the data region (any order).
- Release-store `write_ptr` (`VarHandle.setRelease`).
- After consumer drains, acquire-load `read_ptr` (`VarHandle.getAcquire`)
  before computing free space.

**Odin side (producer of `read_ptr`, consumer of `write_ptr`).** Use
`intrinsics.atomic_load_explicit(&ptr, .Acquire)` and
`intrinsics.atomic_store_explicit(&ptr, val, .Release)`. Replace the raw
field accesses in `rb1_space_available`, `rb1_unread_data`, and the
`engine.rb1_header.read_ptr += ...` line in `parser_thread_decompress_chunk`.

Also: pad the header so `write_ptr` and `read_ptr` live on different cache
lines. Current layout puts them adjacent. Insert 56 bytes of padding between
them and 56 after `read_ptr`, so each owns a 64-byte cache line. Update
`RingBuffer1HeaderLayout` in `Layouts.scala` and the corresponding offsets
in `pushChunksToRingBuffer` (currently hardcoded `8` and `16`).

**Acceptance.**
- ThreadSanitizer (compile Odin engine with `-sanitize:thread` if supported,
  or run under `helgrind`) reports no data races on RB1 pointers.
- Existing `Backpressure and Queue blocking under stress` test still passes.
- A new stress test reads a 100 MB file with `rb1_size=4096` and validates
  row-count and checksum against the same file read with default rb1_size.

---

### P1-5. Replace producer backoff spin with proper signaling

**File:** `FixatePartitionReader.scala`

**Method:** `pushChunksToRingBuffer` (lines 575–624).

**Problem.** When RB1 is full, the producer parks for 100 µs and re-polls.
The consumer has no way to wake the producer when it drains space. Under
load this wastes 100 µs per stall × stall count.

**Fix.** Add a second semaphore (or `Object.wait/notify`, or
`ManagedBlocker`) signaled by the consumer whenever it advances `read_ptr`
past a meaningful threshold.

Simplest correct pattern using an Odin-side semaphore mirroring the existing
`rb1_sem`:

1. In `main.odin`'s `EngineInstance`, add `rb1_space_sem: sync.Sema`.
2. Export `fixate_wait_for_space :: proc "c" (engine_ptr, timeout_ns) -> i32`
   that does `sync.sema_wait(&engine.rb1_space_sem)` with timeout.
3. In `parser_thread_decompress_chunk`, after advancing `read_ptr`, call
   `sync.sema_post(&engine.rb1_space_sem)` if the buffer was previously
   close to full.
4. On the Scala side, replace the `LockSupport.parkNanos` poll loop with a
   downcall to `fixate_wait_for_space` with a sensible timeout (e.g. 10 ms).

Document the timeout fallback (it covers the case where the consumer exited
without posting, e.g. due to error).

**Acceptance.**
- Under the existing backpressure test, `rb1_full_stalls_time_ms` drops
  significantly compared to baseline.
- A new test verifies the producer wakes within 1 ms of the consumer
  draining space (not the current 100 µs poll interval).

---

### P1-6. Hadoop FS-aware partition planning

**File:** `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/DataSource.scala`

**Method:** `FixateBatch.planInputPartitions` (lines 202–209).

**Problem.** Always emits one `FixateInputPartition(path)`. Three issues:
1. A directory path or a glob is not expanded — the engine treats it as a
   single file.
2. A large uncompressed fixed-width file cannot be split across executors.
3. GZIP is correctly unsplittable, but the implementation does not even
   distinguish.

**Fix.**

1. Resolve `path` through `FileSystem.globStatus` to a list of files.
2. For each file, decide splittability:
   - GZIP (`.gz`): one partition per file.
   - Plain fixed-width with `recordLength > 0`: split into N partitions of
     `floor(fileSize / partitionSize)` records each, aligned to
     `recordLength` boundaries. Use Hadoop's default `mapreduce.input.fileinputformat.split.maxsize`
     as the target partition size with a sensible default (e.g. 128 MB).
   - Delimited text without a record length: one partition per file for
     now. (Splitting delimited text requires the partition reader to scan
     forward to the next record boundary, which is doable but bigger
     scope — file a follow-up issue.)
3. Extend `FixateInputPartition` to carry `(path, startByte, endByte)` and
   thread these into `FixatePartitionReader`'s `startBackgroundReader` so
   the reader seeks and bounds its read.

**Acceptance.**
- New test: directory containing two files yields two partitions.
- New test: glob `"*.dat"` resolves correctly.
- New test: a 256 MB plain fixed-width file with default config yields ≥ 2
  partitions and the union of rows equals reading it with one partition.
- Existing tests unchanged.

---

## P2 — Code quality and engineering hygiene

### P2-1. Remove committed binary build artifacts

**Files to delete from the repo:**
- `fixate-core/fixate_core.dll`
- `fixate-core/fixate_core.obj`
- `fixate-core/fixate_core_win64.o`
- `fixate-core/libfixate_core.so`
- The duplicates in `fixate-spark/src/main/resources/natives/linux_x64/`
  and `fixate-spark/src/main/resources/natives/windows_x64/` should also
  be removed *from version control* — they are build outputs generated by
  the root `Makefile`'s `build-native` target.

**Update `.gitignore`** to exclude:
```
*.so
*.dll
*.dylib
*.o
*.obj
fixate-core/zlib-ng/
fixate-spark/src/main/resources/natives/
```

(The `natives/` directory is repopulated by `make build-native` before
packaging — confirm the Maven build picks up the freshly built artifacts
via `pom.xml`.)

**Acceptance.**
- `find . -name '*.dll' -o -name '*.so' -o -name '*.o' -o -name '*.obj'`
  returns nothing under version control (`git ls-files | grep ...`).
- A clean clone followed by `make build` reproduces a working JAR.

---

### P2-2. macOS support: ship a dylib or remove the branch

**File:** `NativeLibLoader.scala` (lines 21–24).

**Problem.** The OS detection branches for macOS and looks for
`libfixate_core.dylib` under `osx_arm64`/`osx_x64`, but no such file exists
in `src/main/resources/natives/`, and the Makefile has no rule to build it.

**Fix — choose one.**

**Option A (preferred): build for macOS.** Add a target to
`fixate-core/Makefile`:

```makefile
libfixate_core_macos_arm64.dylib: src/*.odin
    @if [ "$(shell uname)" = "Darwin" ]; then \
        odin build src -build-mode:shared -target:darwin_arm64 \
            -out:libfixate_core.dylib -o:speed \
            -extra-linker-flags:"$(ZLIB_STATIC) -lpthread"; \
    else \
        echo "Skipping macOS build (not on Darwin)"; \
    fi
```

Cross-compilation from Linux to macOS is nontrivial; document that macOS
builds must run on a Mac and add a CI matrix entry.

**Option B: explicitly unsupport.** Replace the macOS branch with
`throw new UnsupportedOperationException("macOS not supported; build from source — see docs/build.md")`
and update the README's platform matrix.

**Acceptance.**
- Either a dylib ships in the JAR for at least one macOS arch, or the README
  no longer claims macOS support and the loader fails fast with a useful
  message.

---

### P2-3. Replace magic type codes with a shared enum

**Files:**
- `fixate-core/src/blueprint.odin` (lines 7, 89–103 — the `type_code`
  comments and `switch def.type_code` ladder)
- `fixate-core/src/writer_helpers.odin` (multiple `switch ... case 0/1/2/3/4/5/6` sites)
- `fixate-spark/src/main/scala/io/codeberg/hectormiguel/spark/fixate/FixatePartitionReader.scala`
  (`compileDataType`, lines 110–227)

**Problem.** The mapping `0=String, 1=Int, 2=Long, 3=Struct, 4=Array, 5=Decimal, 6=Boolean`
is duplicated as bare numeric literals across three files. Adding a new type
(e.g. Double — see P3-1) means hunting for every `case 6` and bumping
adjacent cases.

**Fix.**

1. Define an `enum u8` in Odin:
   ```odin
   FieldType :: enum u8 {
       String  = 0,
       Int     = 1,
       Long    = 2,
       Struct  = 3,
       Array   = 4,
       Decimal = 5,
       Boolean = 6,
   }
   ```
   Change `FieldDefinition.type_code` to `type_code: FieldType`. Update all
   switches to use the enum.
2. On the Scala side, add `FixateFieldType.scala`:
   ```scala
   object FixateFieldType {
     final val String  : Byte = 0
     final val Int     : Byte = 1
     final val Long    : Byte = 2
     final val Struct  : Byte = 3
     final val Array   : Byte = 4
     final val Decimal : Byte = 5
     final val Boolean : Byte = 6
   }
   ```
   Replace literal `0.toByte`/`1.toByte`/etc. in `compileDataType` with
   these constants.

**Acceptance.**
- `grep -E "[^a-zA-Z_]([0-6])\.toByte" fixate-spark/src/main/scala` returns
  only references in `FixateFieldType.scala`.
- The `Zero-Copy Panama Layout Assertions: Struct Sizes` test still passes
  (byte sizes of all structs are unchanged).

---

### P2-4. Replace magic field-name detection with user-controlled options

**Files:**
- `FixatePartitionReader.scala` (`compileSchema` lines 236–259, `parseConfig` lines 265–337)
- `fixate-core/src/main.odin` (`EngineConfig`, lines 9–26)
- `Layouts.scala` (`EngineConfigLayout`, lines 27–47)
- README and `docs/api_design.md`

**Problem.** The current implementation makes two undocumented assumptions:

1. The struct field holding the header schema must be named `"header"`
   and the trailer struct field must be named `"trailer"`
   (`FixatePartitionReader.scala:241, 251`). Any user-defined column
   with these names collides.
2. The record-type indicator is a single byte (`u8` in
   `EngineConfig.header_indicator` / `trailer_indicator` /
   `data_indicator`). Real fixed-width feeds frequently use multi-byte
   tags like `HDR` / `TRL` / `DAT` or numeric codes like `01` / `99`.

The existing option names are also inconsistent
(`recordtypecolumn`, `headerindicator`, `columnnameofcorruptrecord`,
`skipheaderlines`) — a mix of all-lowercase and concatenated tokens
with no separator.

**Fix.** Introduce a coherent option surface and deprecate the magic
defaults.

#### New option surface

All options accept the existing camelCase forms for backward compat
(see "Migration" below) but the canonical names are snake_case:

| Option | Purpose | Default |
|---|---|---|
| `record_type_column` | Schema column name carrying the record-type tag | `record_type` |
| `record_header_value` | Tag value marking a header row | `H` |
| `record_trailer_value` | Tag value marking a trailer row | `T` |
| `record_data_value` | Tag value marking a data row | `D` |
| `header_schema_field` | Struct field name in the schema holding the header sub-schema | `header` |
| `trailer_schema_field` | Struct field name in the schema holding the trailer sub-schema | `trailer` |
| `corrupt_record_column` | Schema column receiving the raw record for malformed rows | `_corrupt_record` |
| `skip_header_lines` | Number of leading lines to discard | `0` |
| `skip_trailer_lines` | Number of trailing lines to discard | `0` |
| `record_length` | Record byte length for delimiter-less files | `0` (delimited) |
| `line_delimiter` | Record delimiter character (single byte) | `\n` |
| `null_guard` | Sentinel string treated as null | (empty) |
| `blank_as_null` | Treat all-whitespace fields as null | `true` |
| `zero_numerics_as_null` | Treat all-zero numeric fields as null | `false` |
| `encoding` | Input encoding (`UTF-8`, `US-ASCII`, `ISO-8859-1`) | `UTF-8` |
| `io_buffer_size` | Reader thread buffer size (bytes) | `4194304` (4 MiB after T1-6) |
| `rb1_size` | Ring buffer 1 capacity (bytes) | `1048576` (1 MiB after T1-6) |
| `mode` | Parse mode (`FAILFAST`, `PERMISSIVE`, `DROPMALFORMED`) | `FAILFAST` |

All option lookups go through a single `getOption(canonical, legacy)`
helper that returns the canonical name's value if present, falls back
to the legacy name with a one-time deprecation `logWarning`, and
finally falls back to the default.

#### Multi-character record-type values

Replace the three `u8` indicator fields in `EngineConfig` with three
length-prefixed byte slices:

```odin
EngineConfig :: struct {
    // ... existing fields ...
    header_value_ptr:   [^]u8,
    header_value_len:   i32,
    trailer_value_ptr:  [^]u8,
    trailer_value_len:  i32,
    data_value_ptr:     [^]u8,
    data_value_len:     i32,
}
```

The engine's record-type classification logic compares the slice at
`record[record_type_col_offset .. +record_type_col_length]` (after
trimming if `blank_as_null`) against each of the three configured
values. The slice match is byte-exact; case sensitivity is not
applied (document this).

Update `Layouts.scala`'s `EngineConfigLayout` accordingly and re-derive
the offsets — the struct grows by 18 bytes (three (ptr, len) pairs
replacing three u8s plus alignment).

#### Schema-field selection

Replace the literal name lookups in `compileSchema` with:

```scala
private val headerSchemaFieldName = getOption("header_schema_field", "headerSchemaField", "header")
private val trailerSchemaFieldName = getOption("trailer_schema_field", "trailerSchemaField", "trailer")

val headerFieldIdx = schema.fieldNames.indexOf(headerSchemaFieldName)
if (headerFieldIdx >= 0 && schema.fields(headerFieldIdx).dataType.isInstanceOf[StructType]) {
  // ... compile header blueprint
}
```

Do the same for trailer. Document in `docs/api_design.md` that:
- The header/trailer struct fields must be `StructType` to be picked up.
- If `header_schema_field` is set but no matching `StructType` field
  exists, log a warning and proceed without header handling.

#### Migration

Add `LegacyOptionMap` keyed by canonical name → legacy name:

```scala
private val LegacyOptionMap = Map(
  "record_type_column"      -> "recordtypecolumn",
  "record_header_value"     -> "headerindicator",
  "record_trailer_value"    -> "trailerindicator",
  "record_data_value"       -> "dataindicator",
  "corrupt_record_column"   -> "columnnameofcorruptrecord",
  "skip_header_lines"       -> "skipheaderlines",
  "skip_trailer_lines"      -> "skiptrailerlines",
  "record_length"           -> "recordlength",
  "line_delimiter"          -> "linedelimiter",
  "null_guard"              -> "nullguard",
  "blank_as_null"           -> "blankasnull",
  "zero_numerics_as_null"   -> "zeronumericsasnull",
  "io_buffer_size"          -> "io_buffer_size", // already snake-ish
  // ... etc
)
```

On reader construction, scan the options map for any legacy key and
log a deprecation warning recommending the canonical name. Remove the
legacy fallback in the next major version.

**Acceptance.**
- New test: schema with a regular column literally named `"header"` is
  not mistakenly treated as the header sub-schema when
  `header_schema_field` is unset and no `StructType` field of that name
  exists.
- New test: a feed with `HDR`/`DAT`/`TRL` indicators in a 3-char
  column parses correctly with `record_header_value=HDR` etc.
- New test: legacy option names still work but emit a single
  deprecation warning per option per JVM.
- Existing header/trailer tests in `FixateSpec` updated to use the
  canonical option names; all pass.
- Documentation table in `docs/api_design.md` and the README options
  section list every option with its default and canonical name.

---

### P2-5. Fail loudly on missing schema field metadata

**File:** `FixatePartitionReader.scala`

**Method:** `compileDataType` for `StructType` (around lines 184–200).

**Problem.** If a child field name is not present in `originalFieldsMap`,
the code silently substitutes `(0, 0)`. The field is then parsed as a
zero-length string starting at offset 0 — almost always wrong.

**Fix.** Replace the silent fallback with:
```scala
val (childOffset, childLength) =
  if (originalFieldsMap.containsKey(child.name)) originalFieldsMap.get(child.name)
  else throw new IllegalArgumentException(
    s"Field '${child.name}' has no 'offset'/'length' metadata and is not " +
    s"in the parent schema. Provide both via StructField metadata or via " +
    s"the 'col.<name>.length' option."
  )
```

**Acceptance.**
- New test: schema with a missing-length field throws on read with the
  message above.
- Existing tests, which all provide complete metadata, are unaffected.

---

### P2-6. Use Spark's logger for telemetry

**File:** `FixatePartitionReader.scala` (lines 737–778, the `println` block
in `close()`).

**Problem.** `println` writes to stdout. On a real Spark cluster this lands
in executor stdout files that operators usually don't tail. It also can't
be filtered by log level.

**Fix.** Mix in `org.apache.spark.internal.Logging` (or use SLF4J directly)
and replace every `println(...)` with `logInfo(...)`. Telemetry should be
INFO level; consider making the column-cycle dump DEBUG.

```scala
class FixatePartitionReader(...) extends PartitionReader[InternalRow]
    with org.apache.spark.internal.Logging {
  ...
  logInfo(s"[Fixate Telemetry] Path: $filePath")
  logInfo(f"  -> Total records emitted: $totalEmittedRecords")
  ...
}
```

Note that `org.apache.spark.internal.Logging` is `private[spark]`; if you
hit the access restriction, either use SLF4J via
`org.slf4j.LoggerFactory.getLogger(...)` directly, or move the class into a
package Spark exposes the trait to. Prefer SLF4J for portability.

**Acceptance.**
- `grep -n "println" fixate-spark/src/main/scala/` returns nothing in
  production code.
- Telemetry appears in the configured log output at INFO level.

---

### P2-7. Close the reader-thread / arena race

**File:** `FixatePartitionReader.scala`

**Method:** `close()` (lines 708–800).

**Problem.** `readerThread.join(2000)` can time out (e.g. blocked in
`InputStream.read` on an FS implementation that ignores interrupts).
Execution falls through to `arena.close()`, after which any access to the
ring buffer from the still-alive reader thread is a use-after-free.

**Fix.** Tighten the shutdown handshake:

1. Before joining, close `inputStream` from the close() side. Most Hadoop
   `InputStream` impls unblock pending `read()` calls when closed from
   another thread. Track the stream in a field so `close()` can access it.
2. Increase the join timeout to something more forgiving (e.g. 30 s) and
   loop with progressively more aggressive escalations: interrupt → close
   stream → second interrupt → log a warning and refuse to release the
   arena.
3. If the reader thread is still alive after the escalation window, do
   **not** call `arena.close()`. Log an error, leave the arena leaked, and
   keep `engineHandle` non-null so any stray access still hits valid
   memory. This leaks memory but avoids SIGSEGV.

Sketch:

```scala
override def close(): Unit = synchronized {
  if (isClosed) return
  isClosed = true
  destroyRequested = true

  // Try to unblock a blocked read()
  try {
    if (currentInputStream != null) currentInputStream.close()
  } catch { case _: Throwable => () }

  if (readerThread != null) {
    readerThread.interrupt()
    readerThread.join(5000)
    if (readerThread.isAlive) {
      readerThread.interrupt()
      readerThread.join(5000)
    }
  }

  if (readerThread != null && readerThread.isAlive) {
    logError(s"Fixate reader thread for $filePath did not stop; leaking arena to avoid SIGSEGV")
    return // do not close arena
  }

  // ... existing telemetry, fixate_destroy, arena.close()
}
```

**Acceptance.**
- A unit test that forces the reader thread to block on a slow FS (simulate
  with a custom `FSDataInputStream` that blocks until released) confirms
  `close()` returns within a bounded window and does not segfault.

---

## P3 — Functional gaps

### P3-1. Add Double, Float, Short, Byte, Date, Timestamp, Binary types

**Scope.** Each new type requires:
- A new `FieldType` enum value (see P2-3).
- A `case` branch in `FixatePartitionReader.compileDataType`.
- A parse routine in `writer_helpers.odin` (fast-path that skips whitespace).
- A `row_writer_write_*` procedure in `unsafe_row.odin`.
- A dispatch entry in `parse_recursive_field` / `parse_array_element` in
  `writer_helpers.odin`.
- New tests in `FixateSpec.scala`.

**Type-specific notes.**

- **`DoubleType` / `FloatType`.** Parse using a strtod-equivalent. Odin's
  `strconv.parse_f64` exists; it's acceptable to start with it and replace
  with a faster Ryu/Grisu implementation later. Spark stores doubles
  inline as i64 in `UnsafeRow`'s fixed slot — use a bitwise reinterpret,
  not a cast.
- **`ShortType` / `ByteType`.** Same fast-path as int, with i16/i8
  overflow check. UnsafeRow still uses an 8-byte slot for both —
  zero-extend to i64.
- **`DateType`.** Spark stores days since epoch as Int. Parse a configurable
  date format (option `dateformat`, default ISO `yyyy-MM-dd`). Provide a
  fast path for the default format that doesn't allocate.
- **`TimestampType`.** Microseconds since epoch as Long. Option
  `timestampformat`, default ISO 8601.
- **`BinaryType`.** Optional but easy: passes bytes through unchanged to
  the variable section, no encoding translation.

**Acceptance.**
- One test per new type covering: a valid value, a malformed value (FAILFAST
  vs PERMISSIVE), a null-guard hit, and a whitespace-padded value.

---

### P3-2. Use HALF_UP rounding for decimal beyond scale

**File:** `fixate-core/src/decimal_parser.odin`

**Procedure:** `parse_decimal_fast`.

**Problem.** Decimals with more fractional digits than `scale` are
truncated. Spark's default rounding mode for `DecimalType` is HALF_UP.

**Fix.** After consuming `scale` digits past the decimal point, peek at the
next digit. If it is ≥ 5, increment the accumulator by 1 (taking sign into
account: for negative values, "HALF_UP" rounds away from zero, so the same
+1 applies). Continue consuming further digits without adding them.
Re-check overflow after the rounding bump.

Add an option in `EngineConfig` for `decimal_rounding_mode` (0 = HALF_UP,
1 = HALF_EVEN, 2 = DOWN/truncate) and thread it through from the Scala side
via a `decimalRoundingMode` reader option. Default to HALF_UP for Spark
parity.

**Acceptance.**
- New test: `Decimal(5, 2)` field given `"123.456"` returns `123.46` under
  default config and `123.45` when `option("decimalRoundingMode", "DOWN")`.

---

### P3-3. Broaden filter pushdown beyond String/Int/Long

**Files:**
- `DataSource.scala` (`isAttributeSupported`, line 120)
- `FixatePartitionReader.scala` (`buildPushedFilter`, lines 367–392)
- `fixate-core/src/blueprint.odin` (`FilterDefinition`, lines 153–161)
- `fixate-core/src/record_parser.odin` (filter evaluation)

**Problem.** Pushdown is limited to `StringType`, `IntegerType`, `LongType`.
Decimals, doubles, dates, timestamps, and booleans are all unsupported, so
they always run through Spark's post-scan filter — defeating the point of
pushdown for those columns.

**Fix.**

1. Extend `FilterDefinition` with a `val_double: f64`, `val_decimal_unscaled: i128`,
   `val_decimal_scale: u8`, and a discriminant. Pad to maintain 8-byte
   struct alignment; update `Layouts.scala` and the struct-size assertion test.
2. Extend `buildPushedFilter` to translate Spark filter literals for the
   new types.
3. Update `isAttributeSupported` to whitelist the new types.
4. Implement comparison routines in the native engine that read the
   parsed field value (already available after the per-row parse) and
   apply the comparison without re-parsing.

**Acceptance.**
- Tests for each filter type × each supported data type (EqualTo,
  LessThan, etc. on DecimalType, DoubleType, BooleanType, DateType).
- `pushedFilters()` returns the filter; `unsupported` array is empty for
  the newly-supported combinations.

---

### P3-4. Add `IsNull`, `IsNotNull`, and `In` pushdown — raw-byte evaluation

**Files:**
- `DataSource.scala` (`isFilterSupported` lines 109–118,
  `isAttributeSupported` lines 120–125)
- `FixatePartitionReader.scala` (`parsePushedFilters`, `buildPushedFilter`,
  filter wire encoding around lines 339–392 and 433–458)
- `fixate-core/src/blueprint.odin` (`FilterType` enum and
  `FilterDefinition` struct, lines 145–161)
- `fixate-core/src/main.odin` (filter ingestion in `fixate_initialize`,
  lines 289–304)
- New: `fixate-core/src/null_detect.odin` (see perf doc T2-4)
- `Layouts.scala` (`FilterDefinitionLayout` lines 82–93)

**Problem.** Three of the most common filters are unsupported today:

- `IsNull` and `IsNotNull` are generated by `NOT NULL` constraint
  propagation, by left-anti joins, and explicitly by user predicates.
- `In` is generated by `df.filter(col.isin(...))` and — more importantly
  — injected automatically by Spark's broadcast hash joins via
  runtime filtering. For partition reads this is often the difference
  between scanning the whole file and scanning a few percent of it.

**Architectural note (read this before implementing).** This engine
uses the filter-first parsing model (see perf doc T2-4). In that model
the output `UnsafeRow` does not exist at filter-eval time, so the
"check the null bitset" approach is **wrong** — there is no bitset
yet. Null evaluation must operate on the raw input bytes of the
record, using the same null-detection modes that the full parser would
use later. The remediation steps below assume the filter-first
architecture is being implemented in parallel.

#### `IsNull` / `IsNotNull` — raw-byte evaluation

Build a per-field `NullPredicate` (see perf doc T2-4 for the type) at
init from the active `EngineConfig` modes:

| Mode | When the predicate returns true |
|---|---|
| `blank_as_null` | All bytes in the field slice are whitespace |
| `null_guard` | Trimmed slice byte-equals the sentinel |
| `zero_numerics_as_null` (numeric only) | All bytes are `'0'`, whitespace, or — for decimals — `'.'` |

Combine modes by short-circuit OR, cheapest first. `IsNotNull` is the
boolean negation. Neither requires invoking the type-specific
parser. The Scala-side `isAttributeSupported` should allow `IsNull` and
`IsNotNull` for **every** column type, not just String/Int/Long —
the predicate doesn't care about the value type.

#### `In` — wire format and evaluation

Spark's `sources.In(attr, values: Array[Any])` carries a variable-length
list. The current `FilterDefinition` is a flat fixed-size struct with
one value slot — extend it.

**Approach: sidecar payload.** Keep `FilterDefinition` fixed-size and
add a new op `InList = 5` plus a pointer to a payload allocated in the
same arena:

```odin
FilterType :: enum u8 {
    EqualTo            = 0,
    LessThan           = 1,
    LessThanOrEqual    = 2,
    GreaterThan        = 3,
    GreaterThanOrEqual = 4,
    InList             = 5,
    IsNull             = 6,
    IsNotNull          = 7,
}

InListPayload :: struct {
    type_code:    FieldType,
    count:        i32,
    // Exactly one of these is populated based on type_code:
    int_values:   [^]i32,    // Int
    long_values:  [^]i64,    // Long
    dec_unscaled: [^]i128,   // Decimal (scale stored separately)
    str_offsets:  [^]i32,    // String: offsets into str_blob
    str_lengths:  [^]i32,    // String: lengths matching offsets
    str_blob:     [^]u8,     // String: contiguous concatenated bytes
}
```

The Scala side allocates the payload in the same `Arena` used for the
filter array, encodes the literals once at construction, and stores
the pointer in `FilterDefinition.val_str_ptr` (repurposed) with
`val_str_len` holding the payload size for sanity-checking.

For `IsNull` / `IsNotNull`, `val_str_ptr` is null and only `field_idx`
and `op` are read.

#### Scala-side encoding

Extend `buildPushedFilter` to handle the new cases:

```scala
case sources.IsNull(attr)    => buildNullFilter(attr, isNot = false)
case sources.IsNotNull(attr) => buildNullFilter(attr, isNot = true)
case sources.In(attr, vals)  => buildInListFilter(attr, vals)
```

For `In` on strings, allocate the concatenated blob and the
offset/length arrays in `arena` once per partition. For ints/longs/
decimals, lay them out as packed arrays. Skip the literal `null`
values in the IN list with a logged note (Spark normalizes
`x IN (1, NULL)` to `x IN (1) OR x IS NULL` upstream, so this
shouldn't happen in practice but defend against it).

`isAttributeSupported` becomes:

```scala
private def isAttributeSupported(attr: String, op: String): Boolean = {
  val fieldIdx = schema.fieldNames.indexOf(attr)
  if (fieldIdx < 0) return false
  val dt = schema.fields(fieldIdx).dataType
  op match {
    case "IsNull" | "IsNotNull" => true   // all types
    case "In"                   => dt match {
      case StringType | IntegerType | LongType | _: DecimalType | BooleanType => true
      case _ => false
    }
    case _ => dt == StringType || dt == IntegerType || dt == LongType
  }
}
```

(Update the signature and callers in `isFilterSupported`.)

#### Native-side evaluation

In the filter-first loop (perf doc T2-4), after extracting the raw
field slice:

```odin
switch filter.op {
case .IsNull:     return engine.null_predicates[filter.field_idx](slice, &engine.config)
case .IsNotNull:  return !engine.null_predicates[filter.field_idx](slice, &engine.config)
case .InList:     return eval_in_list(slice, filter, &engine.config)
case .EqualTo:    // existing
// ...
}
```

`eval_in_list` parses the slice once (using the cache pass-through from
T2-4) and walks the payload. For lists of 8+ values, dispatch to the
SIMD path described in perf doc T3-1.

#### Spark integration: `SupportsRuntimeFiltering`

Once `In` pushdown lands, also implement `SupportsRuntimeFiltering` on
`FixateScan` so Spark can inject IN-list filters from broadcast hash
joins after the initial plan. This is where the biggest real-world
wins come from — partition reads against a dimension table become
near-free.

```scala
class FixateScan(...) extends Scan
    with SupportsRuntimeFiltering {
  override def filterAttributes(): Array[NamedReference] = {
    // Allowlist columns we can filter on at runtime
    schema.fields.collect {
      case f if isAttributeSupported(f.name, "In") => FieldReference(f.name)
    }
  }
  override def filter(filters: Array[Filter]): Unit = {
    // Stash for the partition reader factory to pick up
    runtimeFilters = filters
  }
}
```

The injected filters arrive after `planInputPartitions` but before
`createReaderFactory`, so the factory must close over a mutable
reference and re-read it lazily.

**Acceptance.**
- `df.filter(col("x").isNull)` pushes down for every supported type.
  Test for at least String, Int, Long, Decimal, Boolean, Date.
- `df.filter(col("x").isNotNull)` same.
- `df.filter(col("x").isin(1, 2, 3))` pushes down for Int/Long/String/
  Decimal/Boolean. Test for each.
- A test that exercises the `null_guard` mode confirms the
  raw-byte predicate matches the guard sentinel, not just blanks.
- A test that exercises `zero_numerics_as_null` confirms IsNull
  matches `"00000"` in an Int column.
- A test exercising `SupportsRuntimeFiltering` confirms broadcast-join
  dynamic filters land in the engine and reduce row count.
- The existing comparison-filter tests still pass with the new wire
  format.

---

## P4 — Documentation realignment

The README's `High-Level Architecture` diagrams describe a different system
than the one in the source tree. Pick one direction.

### P4-1. Reconcile README architecture with implementation

**File:** `README.md`

**Problem.** The diagrams show a separate parser thread, two ring buffers
(RB1 raw + RB2 output row queue), and "InternalRow mapping (Zero-Copy)".
The current implementation has:
- One ring buffer (RB1). RB2 was removed (see `FixateMemoryEstimator.scala`
  comment: "Obsolete after thread merge, kept for compatibility").
- The parser runs synchronously on the Spark task thread, not on a
  separate Odin thread (`fixate_next_row` is a blocking pull, not a queue read).
- Row delivery is not zero-copy until P1-1 lands.

**Fix.**

If P1-1 lands and `next()` truly avoids the per-row heap copy:
- Update the diagrams to remove RB2 and the separate parser thread.
- Keep the "Zero-Copy" labeling.
- Add a note that the engine runs synchronously, not asynchronously, in
  the current version.

If P1-1 is deferred:
- Update the diagrams as above.
- Remove "Zero-Copy" from the label; replace with "Bulk copy via Panama".

In both cases, update `docs/component_architecture.md` to match. Diff the
existing `docs/design.md` against `FixateMemoryEstimator.scala` and remove
references to `rb2_slots` outside of "obsolete API compatibility" notes.

**Acceptance.** A reviewer reading the README understands the actual code
path without surprise.

---

### P4-2. Rename or recharacterize "Zero-Trim"

**File:** `README.md`, "Zero-Trim Parsing" section.

**Problem.** The pitch is "Trimming and null checks are only executed as a
fallback if the parser fails." In practice `parse_int_fast` always skips
leading whitespace inside its main loop. The actual optimization is
"trim is folded into parse, not a separate scan" — which is standard, not
novel.

**Fix.** Either rename the feature (e.g. "Fused Whitespace-Skip Parser") and
describe what it actually does, or implement the documented behavior:
attempt parsing on the raw slice with no whitespace handling, and only
fall back to a trim+parse path on failure. The latter saves nothing in the
common case where padding is on one side, and is a slight pessimization
when padding is consistent — recommendation is to rename and rewrite the
section.

**Acceptance.** README description matches code behavior.

---

## Verification checklist for the agent

Before declaring the work complete:

1. `make build` succeeds on Linux x64 with no committed binaries.
2. `make test-native` passes.
3. `make test-scala` passes — all 24+ tests in `FixateSpec.scala`.
4. `grep -r "hectorr\|/home/" .` returns no source-code matches.
5. `grep -nE "println\(" fixate-spark/src/main` returns nothing.
6. `git ls-files | grep -E '\.(so|dll|dylib|o|obj)$'` returns nothing.
7. All struct-size assertions in `FixateSpec.scala` still pass.
8. README diagrams either match code or have been updated.
9. New tests have been added for every P0 and P1 fix.
10. A `CHANGELOG.md` entry summarizes the changes by priority.

## Out of scope for this pass

The following are real issues but require larger design discussions:

- Splittable parsing of unbounded delimited text (record boundary scan).
- Schema inference from sample rows.
- Vectorized row reader (`ColumnarBatch`) instead of row-at-a-time.
- Write path (sink) — currently read-only.
- Support for non-UTF-8/non-Latin-1 encodings (EBCDIC, Shift-JIS, etc.).

File these as separate issues with `enhancement` labels.
