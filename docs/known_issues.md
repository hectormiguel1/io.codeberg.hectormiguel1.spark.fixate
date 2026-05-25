# Fixate: Known Issues & Progress Tracker

A living log of identified bugs, behavioral gaps, and test-coverage gaps, with status. Each item has a stable ID so commits, tests, and discussions can reference it. When a fix lands, mark it ✅ and link the test(s) that lock the behavior in.

**Status legend:** 🔴 open · 🟡 in progress · ✅ fixed (with regression test) · 🔵 by-design / accepted

Last reviewed: 2026-05-24 (multi-agent correctness + test-coverage review; lower-priority follow-ups landed: M5, L7, native filter tests, M2 tz tokens; M6/L10 documented; L9 corrected — `row_writer_clear_null` is live not dead; ENH-005 extended filter ops; ENH-006 decimal SUM decline rationale; ENH-007 PERMISSIVE null-all contract; ENH-008 oversize parse mode).

---

## Correctness bugs

| ID | Sev | Area | Issue | Status |
|---|---|---|---|---|
| FIX-001 | HIGH | native datetime | Calendar dates were validated only as `month 1..12, day 1..31` — impossible dates (`2021-02-30`, non-leap `2023-02-29`, `2021-04-31`) parsed "successfully" and silently rolled over. Now validated against actual days-in-month with leap-year rules. | ✅ (datetime_test `test_parse_date_validation`; Scala `DateTimeFormatSpec` invalid-date PERMISSIVE/FAILFAST) |
| FIX-002 | HIGH | Scala pushdown | `pushFilters` reported a filter as pushed (so Spark stopped applying it) even when the compiler could not build it: a `DateType` value that isn't `Date`/`LocalDate`/`Number` was dropped from *both* sides, and an unparseable numeric literal compiled to `== 0`. Fixed: `pushFilters` now reports as pushed only filters that actually compile (via `compileOne`); value coercions return `Option` and propagate `None` to post-scan. | ✅ (`FilterPushdownEdgeSpec` FIX-002 cases) |
| FIX-003 | HIGH | concurrency | Potential lost-wakeup in the `-2` stall handshake between `fixate_next_rows` / `fixate_wait_for_data` (consumer) and `fixate_notify_pushed` / `fixate_signal_eof` (producer). Correctness depends on the native semaphore re-checking the predicate and waking at EOF; a missed notify on the last chunk could hang the task. **Audit result:** `rb1_sem` is a *counting* futex semaphore (`sync.Sema`) so a post can never be lost (it is consumed by the next wait), and the producer *always* posts at EOF from its `finally`, so a permanent lost-wakeup hang is impossible. The only real hazard was memory visibility: `eof_signaled` was a plain `bool`, so on a weak memory model the consumer's stall-decision read could observe a stale `false` and spin an extra `-2`/wait cycle. Fixed: `eof_signaled` is now written with Release (`fixate_signal_eof`) and read with Acquire (`eof_is_signaled`) at every consumer decision site; contract documented on `fixate_signal_eof`. | ✅ (main_test `test_fix003_eof_wakes_stalled_consumer`) |
| FIX-004 | MED | native writer | Latin-1 (`encoding=ISO-8859-1`) strings can expand up to 2× to UTF-8, but max-row var-space was reserved at raw field width → silent null in the batch path. Fixed: String var-space reserves worst-case 2× (`blueprint.odin`). | ✅ (native build; existing Latin-1 spec) |
| FIX-005 | MED | native parser | Trailer-window records (`skip_trailer_lines > 0`) longer than the 64 KiB pool slot were silently truncated. Fixed: over-long records route to `handle_malformed_record`. | ✅ |
| FIX-006 | MED | metrics | Task input bytes double-counted (`InputMetrics.incBytesRead` + `FileSystem.Statistics`). Fixed: dropped the explicit `incBytesRead`; `FileSystem.Statistics` is the single source. | ✅ |
| FIX-007 | MED | Scala layout | RB1 header: the Scala producer was writing stall counters at offsets **32/40** (inside `_pad1`), while the Odin struct and native `fixate_get_metrics` read them at **136/144** — counters never reached the reader. Fixed: Scala writes at 136/144; `Layouts` comment corrected to 152 bytes. | ✅ |
| FIX-008 | MED | Scala config | Numeric options other than `rb1_size` threw opaque `NumberFormatException` and accepted `0`/negatives. Fixed: routed through validating helpers with friendly errors + positivity checks. | ✅ (`OptionValidationSpec`) |
| FIX-009 | LOW | native | `parse_time_part` accepted `ss == 60`. Fixed: reject `> 59`. | ✅ (datetime_test `test_parse_timestamp_clock_validation`) |
| FIX-010 | LOW | native | `EngineConfig` had no size/offset `#assert`. Fixed: added `#assert(size_of == 64)` + `offset_of(compressed) == 6`. | ✅ (compile-time) |
| FIX-011 | LOW | native | Date epoch-day `0` treated inconsistently under `zero_numerics_as_null`. Fixed: `check_date_filter` now nulls day 0 like the full-parse path. | ✅ |
| FIX-012 | LOW | Scala | `NativeLibLoader` leaks temp `.so` (`deleteOnExit` never fires for long-lived executors) and prints to stdout instead of the logger. Fixed: on POSIX the extracted `.so` is `Files.deleteIfExists`-unlinked immediately after `System.load`/`libraryLookup` (the mapping stays valid; `deleteOnExit` retained only as the Windows fallback where the DLL stays locked); the stdout `println` is replaced by an slf4j logger. | ✅ |
| FIX-013 | LOW | concurrency | `destroyNativeEngine` runs after a `join(5000)` *timeout*, not a guaranteed thread exit — a slow `fixate_signal_eof` could race `fixate_destroy` on a freed handle. Fixed: `close()` skips `arena.close()`/`destroy` when the background reader is still alive after `stop()`'s join (leak instead of use-after-free); added `FixateBackgroundReader.isAlive`. | ✅ (guarded in `FixatePartitionReader.close`) |
| FIX-014 | MED | aggregate semantics | The aggregate accumulator fast-path treats a malformed field as null (PERMISSIVE-like) and never drops a record, so it cannot honor DROPMALFORMED's row-drop semantics. Resolved by **declining aggregate pushdown when `mode == DROPMALFORMED`** (Spark does the full parse + drop + aggregate). FAILFAST/PERMISSIVE push normally. | ✅ (`AggregatePushdownEdgeSpec` TEST-012) |
| FIX-015 (NaN) | HIGH | Scala filter | A NaN / ±Infinity Double/Float filter literal was reported as pushed, but the native comparator uses raw IEEE compares (`NaN != NaN`), diverging from Spark's NaN ordering → silent wrong rows. Fixed: `buildDoubleVal` returns `None` for non-finite literals so the filter falls back to Spark. | ✅ (`FilterPushdownEdgeSpec` NaN-not-pushed / finite-pushed) |
| M3 | MED | build | Cross-compile Makefile targets depended only on `src/*.odin`, so subpackage changes didn't rebuild the arm64/windows/macOS libs → stale JAR natives. Fixed: added `src/*/*.odin` to the cross targets. | ✅ (build; commit `e9723d5`) |
| M5 | MED | native aggregate | Decimal SUM `state.acc_i128 += val` wrapped silently on i128 overflow; Spark returns NULL on decimal SUM overflow. Fixed: checked add (sign-compare) sets `AggState.overflowed`, and `agg_emit_partial` writes NULL for an overflowed decimal SUM. | ✅ (main_test `test_agg_sum_decimal_overflow` / `_negative` / `_no_overflow`) |
| L7 | LOW | native datetime | A fractional-seconds `S`-run of ≥10 digits overflowed the i32 used to read it before scaling to micros. Fixed: read at most the first 6 digits into the i32 value and consume (ignore) the rest, so a long `S...` run can't overflow. | ✅ (datetime_test `test_parse_timestamp_long_fraction`) |
| M6 | MED | aggregate semantics | **Known limitation (by-design, documented).** Pushed aggregates in **FAILFAST** mode do NOT throw on a malformed record — the accumulator treats a malformed/unparseable field as null (PERMISSIVE-like) and folds the row, unlike the full-parse FAILFAST path which raises. So a query that would fail under a non-pushed FAILFAST scan may instead silently produce an aggregate over the well-formed subset. (DROPMALFORMED already declines pushdown, see FIX-014; FAILFAST still pushes.) A future fix would have the native agg path flag `error_flagged` on a parse failure under FAILFAST. | 🔵 |
| L10 | LOW | Scala filter | **Known limitation.** `epochDaysOf` for a `java.sql.Date` filter literal converts via `Date.toLocalDate`, which uses the JVM **default timezone** — an off-by-one epoch-day risk in a non-UTC JVM. In practice Spark 3.x passes a `LocalDate` (tz-independent) for Date literals, so the `java.sql.Date` branch rarely fires. | 🔵 |
| L9 | LOW | native | **Correction: `row_writer_clear_null` is live, not dead.** It is called by `write_nested_struct_flat` and `write_nested_array_flat` in `writer_helpers.odin` to clear the parent slot before writing the nested-container pointer, so it is required for correct nested-type output. Do **not** remove it. NB: also do **not** remove `fixate_wait_for_space` — it is bound by `NativeLibLoader` and removing it breaks the FFI load. | 🔵 |

## Behavioral gaps / enhancements

| ID | Sev | Area | Item | Status |
|---|---|---|---|---|
| ENH-001 | — | native datetime | Generalize date/timestamp parsing to support **any valid pattern** (`yyyy`/`uuuu`/`yy`, `MM`/`M`, `dd`/`d`, `HH`/`H`, `mm`, `ss`, `SSS`, arbitrary separators + quoted literals, compact `yyyyMMdd`/`yyyyMM`/`uuuuMMdd`/`uuuuMM`, etc.) instead of a fixed allow-list. Missing day defaults to 1; missing time defaults to 00:00:00. | ✅ (datetime_test general-format procs; Scala `DateTimeFormatSpec`) |
| ENH-002 | — | native datetime | Per-column `timezone` metadata + in-value offset tokens (`X`/`XX`/`XXX`) for `TimestampType`. Resolution: offset token in value (per-row, DST-correct) → fixed `timezone` metadata offset (conveyed via a `\x00TZ<secs>` suffix on the format bytes, no struct change) → UTC default. DST-bearing IANA zones in metadata are rejected with a clear error. | ✅ (datetime_test offset/suffix procs; Scala `DateTimeFormatSpec` TZ tests) |
| ENH-003 | — | aggregate | `COUNT(col)` pushdown now also covers `StringType` (counts non-null), since the native CountCol path only needs null detection. | ✅ (`AggregatePushdownEdgeSpec` TEST-008) |
| ENH-004 | — | filter | Filter pushdown extended to `FloatType` / `DoubleType` (f64 comparand in `val_long`, Float at f32) and `DecimalType` (field + literal parsed to the same unscaled precision/scale) for all five comparison ops — within the 48-byte `FilterDefinition` ABI (named the 6/7 padding `precision`/`scale`). Timestamp still post-scan (tz parity). | ✅ (`FilterPushdownEdgeSpec` TEST-007) |
| ENH-005 | — | filter | Extended pushdown ops: `IsNull`, `IsNotNull`, `In` (for `Int`/`Long`/`Short`/`Byte`/`String` columns; element count in `val_int`, value-set blob in `val_str_ptr/val_str_len`), and `StringStartsWith` (prefix in `val_str`). Out-of-range Int/Short/Byte literals are NOT pushed; `-0.0` Float/Double literals are normalized to `+0.0`; filter windows exceeding `record_length` are not pushed. These reuse the existing 48-byte `FilterDefinition` ABI (opcodes 5–8 in `FilterType`). | ✅ (`FilterCompilerEdgeSpec`; `FilterPushdownEdgeSpec`) |
| ENH-006 | — | aggregate | **By-design: Decimal SUM is intentionally declined by the Scala aggregate compiler.** Spark 3.5's V2 SUM rewrite always casts the pushed partial column back to the original `Sum.child` type (`Decimal(p,s)`) before re-summing; a per-partition partial that exceeds precision `p` overflows to NULL. No partial type choice survives, so `FixateAggregateCompiler.sumType` returns `None` for `DecimalType` and Spark computes decimal SUM itself (with its own lossless widening to `Decimal(p+10,s)`). MIN/MAX/COUNT over Decimal still push. The native i128 accumulator overflow guard (M5) protects the non-Decimal integral/float accumulator path, which is separate from this Scala-side decline decision. | 🔵 |
| ENH-007 | — | parse mode | **By-design: PERMISSIVE on a short/malformed fixed-width record nulls ALL fields and routes raw bytes to `_corrupt_record`.** In fixed-width framing, a record that fails bounds validation cannot have trusted field boundaries — a "present" leading field may be a truncation artifact. Unlike Spark CSV PERMISSIVE (which salvages parsed tokens), the contract here is to null every field and write the raw record bytes to `_corrupt_record`. The per-field parse-failure path (`handle_corrupt_record_fields`) still preserves successfully-parsed leading fields; this null-all behavior is specific to the short-record / bounds-failure path (`write_corrupt_row`). Verified in `ParseModeEdgeSpec` (Gap#3 test). | 🔵 |
| ENH-008 | — | parse mode | **By-design: oversize records (> the decode buffer, ~1 MiB) honor the configured parse mode** rather than always raising a hard error. Under DROPMALFORMED the record is silently dropped; under PERMISSIVE the buffered prefix is routed to `_corrupt_record` and the remainder drained; under FAILFAST the engine sets `error_flagged`. Previously, oversize records always aborted the task regardless of mode. | ✅ (`ParseModeEdgeSpec` E2/BUG-004 tests) |

---

## Test-coverage gaps

Highest-value missing tests identified in the coverage audit. Each should land as a named regression test (Odin `*_test.odin` and/or Scala `*Spec.scala`).

| ID | Pri | Area | Missing test | Status |
|---|---|---|---|---|
| TEST-001 | HIGH | decimal | Odin: HALF_EVEN tie-break (`1.225`→1.22, `1.235`→1.24) and DOWN truncation | 🟡 |
| TEST-002 | HIGH | decimal | Odin: precision/accumulator overflow rejection (value exceeding declared precision; 39-digit i128 overflow) | 🟡 |
| TEST-003 | HIGH | aggregate | Float/Double SUM/MIN/MAX (declared pushable, zero tests) — Odin + Scala | 🟡 |
| TEST-004 | HIGH | filter | Date filter integer-epoch fallback (empty `format`); Scala plan assertion | 🟡 |
| TEST-005 | HIGH | ring buffer | RB1 wrap-around with a record straddling the capacity boundary | 🟡 |
| TEST-006 | HIGH | writer | Null-bitset write-exactly-once regression (alternating null/non-null fixed-width row) | 🟡 |
| TEST-007 | MED | filter | Op matrix (`=`/`<`/`<=`/`>`/`>=`) per type; explicit Timestamp/Float/Decimal/nested → Spark fallback assertions. Native comparator unit tests added (Float f32-narrowing, Decimal i128 p>18, null/OOB short-circuit, Boolean EqualTo-only). | 🟡 (native: main_test `test_filter_*`) |
| TEST-008 | MED | aggregate | SUM/MIN/MAX over Byte/Short/Long; COUNT(col) over String; Date/Timestamp integer-epoch fallback; null_guard parity; zero-as-null × MIN | 🟡 |
| TEST-009 | MED | decimal | i128 BigInteger sign-extension edge (large positive with high bit set; large negative); decimal SUM with p+10 > 18 (large emit path) | 🟡 |
| TEST-010 | MED | SIMD | char_search delimiter exactly at vector boundary (15/16, 31/32, 63/64) and in the scalar tail | 🟡 |
| TEST-011 | MED | encoding | UTF-8 multi-byte string round-trip (default encoding path) | 🟡 |
| TEST-012 | MED | parse modes | DROPMALFORMED / PERMISSIVE interaction with pushed aggregates | 🟡 |
| TEST-013 | LOW | float | `parse_f64_fast` NaN/Inf and empty-after-sign inputs in the parity sweep | 🟡 |

---

## Verified correct (no action)

Recorded so future reviews don't re-litigate:

- SWAR integer parser: 8-byte word reads guarded; `≤18`-digit fast path can't overflow i64; fold constants (2561, 6553601, `0x271000000001`) are standard/correct.
- SIMD `char_search`: only full chunks vectorized, scalar tail handles remainder — no OOB.
- Decimal i64/i128 dispatch and `i128_to_biginteger_bytes` (MIN/zero/sign-trim) sound.
- Null-bitset write-once invariant holds on all live (flat) write paths.
- Ring-buffer wrap in `io_thread_copy_chunk` / `io_thread_setup_stream_inputs`; `read_ptr` advances only by `consumed`.
- Aggregate null parity (`is_field_null` + per-column sentinel + zero-as-null) matches the full-parse path; COUNT(*) counts all rows; MIN/MAX/SUM emit NULL when unseen.
- Manual Panama offsets for `EngineConfig` / `FilterDefinition` / `FixateAggDef` match their layouts; agg strings live in the reader arena that outlives the engine; col-cycles segment sized to the full data schema.
- `close()` idempotent + registered as `TaskCompletionListener`; `isTrivial` downcall only receives arena segments.
