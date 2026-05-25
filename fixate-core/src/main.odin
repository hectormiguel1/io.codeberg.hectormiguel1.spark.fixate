package fixate

import "base:runtime"
import "base:intrinsics"
import "core:mem"
import "core:sync"
import "core:time"
import "core:sys/info"

import bp "./blueprint"
import rb "./ring_buffer"
import zb "./zlib"
import sh "./search"
import dec "./decimal"
import eng "./engine"
import wr "./writer"
import ps "./parser"
import ag "./aggregate"

// C-ABI boundary (@(export) proc "c"). Computes the total number of bytes the Scala
// caller must allocate for the engine's single bump arena, summing the engine struct,
// optional null_guard copy, ring buffer 1 (+ its wrap-around temp buffer), the output
// row buffer, batch buffer, flat parse schedule, trailer pool, filter copies, per-column
// cycle counters, and zlib-ng inflate state. The result is passed back as arena_size to
// fixate_initialize. Does not allocate; runs under the default context.
//
// Returns:
//   The required arena size in bytes.
@(export)
fixate_get_required_memory_size :: proc "c" (
    blueprint: ^bp.FieldDefinition,
    header_blueprint: ^bp.FieldDefinition,
    trailer_blueprint: ^bp.FieldDefinition,
    config: ^eng.EngineConfig,
    rb1_size: int,
    limit: i32,
    filter_count: i32,
    filters: ^bp.FilterDefinition,
    decode_buf_size: int,
) -> int {
    context = runtime.default_context()
    total_size := 0
    total_size += size_of(eng.EngineInstance) + 64
    
    if config != nil && config.null_guard_len > 0 {
        total_size += int(config.null_guard_len) + 64
    }
    total_size += size_of(rb.RingBuffer1Header) + rb1_size + 64

    // Must mirror engine_row_buffer_init exactly: base row size + the _corrupt_record reserve
    // (derived from the known record length) + 64 KiB slack. Under-counting here would let
    // fixate_initialize over-run the caller-provided arena.
    record_len := 0
    corrupt_idx := i32(-1)
    if config != nil {
        record_len = int(config.record_length)
        corrupt_idx = config.corrupt_field_idx
    }
    corrupt_reserve, _ := bp.calculate_corrupt_reserve(blueprint, record_len, corrupt_idx)
    max_row_size := bp.calculate_max_row_size(blueprint) + corrupt_reserve + 65536
    total_size += max_row_size + 64
    
    // Add space for batch row buffer (4 MB) and parse schedule instructions
    total_size += 4 * 1024 * 1024 + 64
    total_size += int(blueprint.field_count * 4) * size_of(bp.ParseInstruction) + 65536
    
    if config != nil {
        T := int(config.skip_trailer_lines)
        if T > 0 {
            // E3: each trailer-window slot is sized to the decode buffer (see
            // init_trailer_pool), so reserve T * decode_buf_size here (min 64 KiB/slot).
            slot_size := decode_buf_size
            if slot_size < 65536 do slot_size = 65536
            total_size += T * size_of([]u8) + 64
            total_size += T * size_of(int) + 64
            total_size += T * (slot_size + 64)
        }
    }
    total_size += decode_buf_size + 64 // local_buf (decode output buffer)
    total_size += 128 * 1024
    if filter_count > 0 {
        total_size += int(filter_count) * size_of(bp.FilterDefinition) + 64
        // R2: each filter's comparison value (the In value-set blob, a string comparand, a
        // StringStartsWith prefix, or a Decimal literal) is deep-copied into the arena at
        // init_filters. A flat 16 KiB slack under-counts a large In / runtime-DPP key set and
        // would over-run the caller arena, so sum the ACTUAL per-filter val_str_len here.
        if filters != nil {
            fs := ([^]bp.FilterDefinition)(filters)
            for i in 0..<filter_count {
                total_size += int(fs[i].val_str_len) + 16
            }
        }
        total_size += 4096 // small fixed slack
    }
    // V2 predicate tree: reserve the bounded node array (set post-init via
    // fixate_set_predicate_nodes, copied into the arena). MAX_PREDICATE_NODES caps it.
    total_size += eng.MAX_PREDICATE_NODES * size_of(bp.FilterNode) + 64
    total_size += int(blueprint.field_count) * size_of(u64) + 64
    // zlib-ng inflate state + 32KB window now allocate from the arena (custom zalloc).
    total_size += 256 * 1024
    return total_size
}

// Deep-copies the caller's pushed-down filter definitions into engine-owned memory,
// including each filter's string comparison value, so the engine does not retain pointers
// into caller memory. When filter_count <= 0 the engine's filter list is cleared.
//
// Parameters:
//   engine_inst: The engine being initialized.
//   filter_count: Number of filters in the caller's array.
//   filters: Pointer to the caller's FilterDefinition array (may be nil).
//
// Allocator behavior:
//   Allocates the engine-owned filter array and string copies via the engine allocator.
init_filters :: proc(engine_inst: ^eng.EngineInstance, filter_count: i32, filters: ^bp.FilterDefinition) {
    if filter_count > 0 && filters != nil {
        engine_inst.filter_count = filter_count
        engine_inst.filters = make([]bp.FilterDefinition, filter_count, engine_inst.allocator)
        for i in 0..<filter_count {
            src := &(([^]bp.FilterDefinition)(filters))[i]
            dst := &engine_inst.filters[i]
            dst^ = src^
            if src.val_str_len > 0 && src.val_str_ptr != nil {
                str_mem := make([]u8, src.val_str_len, engine_inst.allocator)
                mem.copy(raw_data(str_mem), src.val_str_ptr, int(src.val_str_len))
                dst.val_str_ptr = transmute([^]u8)raw_data(str_mem)
            } else {
                dst.val_str_ptr = nil
            }
        }
    } else {
        engine_inst.filter_count = 0
        engine_inst.filters = nil
    }
}

// Allocates the fixed-capacity pool of raw-record buffers used to defer the last
// skip_trailer_lines records (so trailing lines can be emitted as trailer rows at EOF
// rather than parsed as data). A no-op when skip_trailer_lines is 0.
//
// Parameters:
//   engine_inst: The engine being initialized (config must already be set).
//
// Allocator behavior:
//   Allocates the pending pool slices and per-slot 64 KiB buffers via the engine allocator.
init_trailer_pool :: proc(engine_inst: ^eng.EngineInstance, decode_buf_size: int) {
    T := int(engine_inst.config.skip_trailer_lines)
    if T > 0 {
        // E3: each trailer-window slot must hold any record the engine can otherwise parse
        // as plain data — i.e. up to the full decode buffer (~1 MiB), not a hard-coded
        // 64 KiB. Sizing slots smaller silently lowered the max record size for the last T
        // records, routing a perfectly valid >64 KiB trailer-window record to the malformed
        // path. Size each slot to the decode buffer so the two paths have parity.
        slot_size := decode_buf_size
        if slot_size < 65536 do slot_size = 65536
        engine_inst.pending_raw_pool = make([][]u8, T, engine_inst.allocator)
        engine_inst.pending_raw_lens = make([]int, T, engine_inst.allocator)
        for i in 0..<T {
            engine_inst.pending_raw_pool[i], _ = mem.alloc_bytes(slot_size, 8, engine_inst.allocator)
        }
    }
}

// compute_fixed_bounds_safe returns true when, in fixed-width mode, every field in the
// flat schedule is statically contained within record_length. When true, the per-record
// and per-field bounds checks are redundant (len(record) == record_length is enforced
// by validate_record_bounds) and can be skipped on the hot path.
compute_fixed_bounds_safe :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    if engine_inst.config.record_length <= 0 do return false
    insts := engine_inst.schedule.instructions
    if len(insts) == 0 do return false
    rl := u32(engine_inst.config.record_length)
    for &inst in insts {
        if inst.type_code == .Struct || inst.type_code == .Array {
            if inst.src_offset > rl do return false
        } else {
            if inst.src_offset + inst.src_length > rl do return false
        }
    }
    return true
}

// compute_max_required_len returns the largest src_offset+src_length over the top-level
// scalar (non-Struct/Array) instructions — the smallest record length at which every scalar
// top-level field is guaranteed in-bounds. Struct/Array top-level fields are never bounds-
// checked by validate_record_bounds, so they are excluded here. The corrupt/header/trailer
// columns ARE included (they are skipped by the loop); including them can only make the
// fast-accept threshold larger, which is conservative — it never produces a false accept.
compute_max_required_len :: proc(engine_inst: ^eng.EngineInstance) -> int {
    insts := engine_inst.schedule.instructions
    n := int(engine_inst.schedule.top_level_count)
    max_len := 0
    for i in 0..<n {
        inst := &insts[i]
        if inst.type_code == .Struct || inst.type_code == .Array do continue
        req := int(inst.src_offset) + int(inst.src_length)
        if req > max_len do max_len = req
    }
    return max_len
}

// Initializes the per-row layout constants (null bitset size, initial var offset,
// fixed_bounds_safe), the 1 MiB local decode buffer and per-column cycle counters, resets
// the run-time cursors/flags, selects the SIMD char-search implementation, and — only when
// the input is compressed — initializes the zlib decompressor (its state lives in the arena).
//
// Parameters:
//   engine_inst: The engine being initialized.
//   blueprint: The top-level data-record schema (for field_count and bounds analysis).
//
// Allocator behavior:
//   Allocates local_buf and col_parse_cycles via the engine allocator; the decompressor,
//   when initialized, allocates its inflate state from the engine arena.
init_buffers_and_dec :: proc(engine_inst: ^eng.EngineInstance, blueprint: ^bp.FieldDefinition, decode_buf_size: int) {
    engine_inst.null_bitset_size = int((blueprint.field_count + 63) / 64) * 8
    engine_inst.initial_var_offset = engine_inst.null_bitset_size + int(blueprint.field_count) * 8
    engine_inst.fixed_bounds_safe = compute_fixed_bounds_safe(engine_inst)
    engine_inst.max_required_len = compute_max_required_len(engine_inst)

    // Hoist record-level constants (see EngineInstance docs). These are pure functions of
    // the immutable config and are read on every field/record, so resolve them once here.
    engine_inst.has_null_rules = engine_inst.config.blank_as_null || engine_inst.config.null_guard_len > 0
    engine_inst.has_special_cols = engine_inst.config.corrupt_field_idx >= 0 ||
                                   engine_inst.config.header_field_idx >= 0 ||
                                   engine_inst.config.trailer_field_idx >= 0
    // Every record is Data only when there is no record-type discriminator column AND no
    // header-skipping is configured (skip_header_lines drives determine_record_type's
    // fallback branch). When both are absent determine_record_type always returns .Data.
    engine_inst.is_plain_data_stream = engine_inst.config.record_type_col_idx < 0 &&
                                       engine_inst.config.skip_header_lines == 0

    // Set when any compiled instruction carries a per-column null sentinel. When no column
    // does, the per-field null check can skip the per-instruction sentinel flag read.
    engine_inst.has_per_col_sentinels = false
    for &inst in engine_inst.schedule.instructions {
        if .HasNullSentinel in inst.flags {
            engine_inst.has_per_col_sentinels = true
            break
        }
    }

    engine_inst.local_buf = make([]u8, decode_buf_size, engine_inst.allocator)
    engine_inst.col_parse_cycles = make([]u64, blueprint.field_count, engine_inst.allocator)
    engine_inst.local_read_offset = 0
    engine_inst.local_write_offset = 0
    engine_inst.pending_read_idx = 0
    engine_inst.draining_oversize = false
    engine_inst.row_ready = false
    engine_inst.last_row_size = 0
    engine_inst.empty_stalls_count = 0
    engine_inst.empty_stalls_time_ns = 0
    engine_inst.uncompressed_bytes = 0
    // Resolve the scan/parse kernels once and store them in the dispatch table; the parse
    // hot loops invoke through engine.dispatch rather than re-selecting per field/call.
    engine_inst.dispatch = eng.Dispatch{
        char_search   = sh.char_search_select(),
        parse_long    = wr.parse_long_fast,
        parse_f64     = wr.parse_f64_fast,
        parse_decimal = dec.parse_decimal_fast,
    }

    // Plaintext input is copied verbatim (see io_thread_copy_chunk), so the zlib
    // decompressor is only initialized when the stream is actually compressed.
    if engine_inst.config.compressed {
        if zb.decompressor_init(&engine_inst.dec, 47, &engine_inst.arena) {
            engine_inst.dec_initialized = true
        } else {
            engine_inst.error_flagged = true
        }
    }
}

// CPU feature bit positions packed into EngineCapabilities.cpu_features on amd64. Stable across
// versions; the Scala side decodes them for the optimization-level log line.
CPU_FEAT_SSE2     :: u64(1) << 0
CPU_FEAT_AVX2     :: u64(1) << 1
CPU_FEAT_AVX512F  :: u64(1) << 2
CPU_FEAT_AVX512BW :: u64(1) << 3
CPU_FEAT_AVX512VL :: u64(1) << 4
CPU_FEAT_BMI2     :: u64(1) << 5
CPU_FEAT_FMA      :: u64(1) << 6
CPU_FEAT_POPCNT   :: u64(1) << 7

// write_fixed_str copies up to len(dst)-1 bytes of src into dst, leaving the rest zero so the
// JVM reader can treat dst as a null-terminated label.
write_fixed_str :: proc(dst: []u8, src: string) {
    n := min(len(src), len(dst) - 1)
    for i in 0..<n do dst[i] = src[i]
}

// populate_capabilities fills engine.caps once at init with the runtime optimization tier the
// engine resolved for this host: the SIMD level backing the delimiter scan, the build profile,
// the compression path, and the CPU feature bits. Surfaced to the JVM via fixate_get_capabilities
// so clients can log the optimization level actually in effect.
//
// Allocator behavior: writes into the inline caps struct; does not allocate.
populate_capabilities :: proc(engine_inst: ^eng.EngineInstance) {
    caps := &engine_inst.caps
    caps^ = {}
    caps.abi_version = eng.CAPABILITIES_ABI_VERSION
    caps.simd_tier = u8(sh.char_search_tier())
    caps.compressed = engine_inst.config.compressed ? 1 : 0
    when ODIN_DEBUG {
        caps.optimized_build = 0
    } else {
        caps.optimized_build = 1
    }
    write_fixed_str(caps.simd_name[:], sh.char_search_tier_name())

    feats: u64 = 0
    when ODIN_ARCH == .amd64 {
        caps.arch = 0
        write_fixed_str(caps.arch_name[:], "amd64")
        f := info.cpu_features()
        if .sse2 in f     do feats |= CPU_FEAT_SSE2
        if .avx2 in f     do feats |= CPU_FEAT_AVX2
        if .avx512f in f  do feats |= CPU_FEAT_AVX512F
        if .avx512bw in f do feats |= CPU_FEAT_AVX512BW
        if .avx512vl in f do feats |= CPU_FEAT_AVX512VL
        if .bmi2 in f     do feats |= CPU_FEAT_BMI2
        if .fma in f      do feats |= CPU_FEAT_FMA
        if .popcnt in f   do feats |= CPU_FEAT_POPCNT
    } else when ODIN_ARCH == .arm64 {
        caps.arch = 1
        write_fixed_str(caps.arch_name[:], "arm64")
    } else {
        caps.arch = 2
        write_fixed_str(caps.arch_name[:], "other")
    }
    caps.cpu_features = feats
}

// C-ABI boundary (@(export) proc "c"). Constructs an engine inside the caller-provided
// arena region (arena_ptr/arena_size, sized by fixate_get_required_memory_size): it inits
// a bump arena, allocates the EngineInstance from it, then moves the arena into the engine
// so a single live arena backs every allocation for the engine's lifetime. Compiles the
// blueprints, copies config/filters, sets up the trailer pool, ring buffer, output buffers,
// and (if compressed) the decompressor, optionally pre-touching the arena pages.
//
// Returns:
//   An opaque pointer to the initialized EngineInstance, or nil on allocation failure.
@(export)
fixate_initialize :: proc "c" (
    blueprint: ^bp.FieldDefinition,
    header_blueprint: ^bp.FieldDefinition,
    trailer_blueprint: ^bp.FieldDefinition,
    config: ^eng.EngineConfig,
    rb1_size: int,
    delimiter: u8,
    arena_ptr: rawptr,
    arena_size: int,
    limit: i32,
    filter_count: i32,
    filters: ^bp.FilterDefinition,
    decode_buf_size: int,
) -> rawptr {
    context = runtime.default_context()
    temp_arena: mem.Arena
    mem.arena_init(&temp_arena, ([^]u8)(arena_ptr)[:arena_size])
    allocator := mem.arena_allocator(&temp_arena)
    
    engine_inst, err := new(eng.EngineInstance, allocator)
    if err != nil || engine_inst == nil do return nil

    // Move the arena into the engine and re-derive the allocator from the engine-owned
    // copy, so a SINGLE live arena backs every allocation for the engine's lifetime.
    // (Previously engine_inst.allocator pointed at the stack-local temp_arena, which is
    // dead after this proc returns — using it later reads reclaimed stack and writes to
    // a wild pointer.) temp_arena is not referenced after this point.
    engine_inst.arena = temp_arena
    engine_inst.allocator = mem.arena_allocator(&engine_inst.arena)
    // Initialization allocates from the engine arena. Point temp_allocator at it too so any
    // transient stdlib allocation during setup stays in the arena rather than the global
    // heap-backed scratch — the steady-state FFI procs then switch both to the panic allocator
    // so the parse path can never allocate (see fixate_next_row / fixate_next_rows).
    context.allocator = engine_inst.allocator
    context.temp_allocator = engine_inst.allocator

    eng.engine_blueprint_init(engine_inst, blueprint, header_blueprint, trailer_blueprint)
    eng.engine_config_init(engine_inst, config)

    engine_inst.delimiter = delimiter
    engine_inst.eof_signaled = false
    engine_inst.destroy_requested = false
    engine_inst.error_flagged = false
    engine_inst.lines_parsed = 0
    engine_inst.pending_count = 0
    engine_inst.limit = limit
    engine_inst.emitted_count = 0

    init_filters(engine_inst, filter_count, filters)
    init_trailer_pool(engine_inst, decode_buf_size)
    eng.engine_queues_init(engine_inst, rb1_size)
    eng.engine_row_buffer_init(engine_inst)
    init_buffers_and_dec(engine_inst, blueprint, decode_buf_size)
    populate_capabilities(engine_inst)

    if engine_inst.config.pre_touch_arena {
        eng.pre_touch_arena(arena_ptr, arena_size)
    }

    return engine_inst
}

// C-ABI boundary (@(export) proc "c"). Tears down the engine's zlib decompressor (freeing
// its inflate state). The arena memory itself is owned and freed by the Scala caller, so
// this only releases the C-library inflate resources. Safe to call with a nil pointer.
@(export)
fixate_destroy :: proc "c" (engine_ptr: rawptr) {
    if engine_ptr == nil do return
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst.dec_initialized {
        zb.decompressor_destroy(&engine_inst.dec)
    }
}

// C-ABI boundary (@(export) proc "c"). Returns the address of Ring Buffer 1's header so
// the Scala background reader can write input bytes and read/advance the shared pointers.
//
// Returns:
//   The RB1 header address, or 0 if the engine is nil.
@(export)
fixate_get_raw_buffer_address :: proc "c" (engine_ptr: rawptr) -> uintptr {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        return uintptr(engine_inst.rb1_header)
    }
    return 0
}

// eof_is_signaled reads engine.eof_signaled with Acquire ordering. The producer thread sets
// the flag with Release ordering in fixate_signal_eof; the consumer reads it here on the
// stall-decision path (fixate_next_rows / fixate_next_row_loop_step). See the FIX-003 contract
// note on fixate_signal_eof for why this ordering matters.
@(private)
eof_is_signaled :: #force_inline proc "contextless" (engine_inst: ^eng.EngineInstance) -> bool {
    return intrinsics.atomic_load_explicit(&engine_inst.eof_signaled, .Acquire)
}

// C-ABI boundary (@(export) proc "c"). Posts the RB1 data semaphore to wake a parser
// thread that may be blocked waiting for input, after the reader has pushed bytes into RB1.
@(export)
fixate_notify_pushed :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        sync.sema_post(&engine_inst.rb1_sem)
    }
}

// C-ABI boundary (@(export) proc "c"). Signals that the input stream has reached EOF and
// wakes any thread waiting on RB1 data, so the engine drains remaining buffered bytes and
// emits any deferred trailer / aggregate rows.
//
// FIX-003 — stall-handshake contract (audited). The consumer (fixate_next_rows) returns -2
// when it finds RB1 empty and EOF not yet signaled; the Scala reader then blocks in
// fixate_wait_for_data on rb1_sem and retries. Correctness rests on two guarantees:
//   1. rb1_sem is a COUNTING semaphore (sync.Sema, futex-backed): a post that lands before a
//      wait is not lost — it is consumed by the next wait. So a notify on the last chunk can
//      never be "missed".
//   2. The producer ALWAYS posts here at EOF (the reader calls fixate_signal_eof from its
//      finally block), so there is always a terminal wake even if no data post is pending.
// Together these make a permanent lost-wakeup hang impossible. The remaining hazard was purely
// a memory-visibility one: eof_signaled was a plain bool, so on a weak memory model the
// consumer's stall-decision read could observe a stale `false` and spin an extra -2/wait cycle.
// We close that by writing the flag with Release here and reading it with Acquire
// (eof_is_signaled); the rb1_sem post/wait already pair Release/Acquire, so the EOF state and
// all bytes written before it are visible to the consumer once it returns from the wait.
@(export)
fixate_signal_eof :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        intrinsics.atomic_store_explicit(&engine_inst.eof_signaled, true, .Release)
        sync.sema_post(&engine_inst.rb1_sem)
    }
}

// C-ABI boundary (@(export) proc "c"). Returns the base address of the single-row output
// buffer, into which fixate_next_row writes each emitted UnsafeRow.
//
// Returns:
//   The row_buffer base address, or 0 if the engine is nil.
@(export)
fixate_get_output_buffer_address :: proc "c" (engine_ptr: rawptr) -> uintptr {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        return uintptr(raw_data(engine_inst.row_buffer))
    }
    return 0
}

// Handles the case where RB1 has no unread bytes: at EOF it drains the tail via
// handle_eof_and_skip_lines; otherwise it blocks (with stall accounting) on the RB1 data
// semaphore until the reader pushes more input.
//
// Parameters:
//   engine_inst: The active engine.
//
// Returns:
//   True if the loop should continue, false if EOF processing produced a final result
//   (or no further progress is possible).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
handle_zero_unread :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    if eof_is_signaled(engine_inst) {
        return handle_eof_and_skip_lines(engine_inst)
    }
    start_time := time.now()
    engine_inst.empty_stalls_count += 1
    sync.sema_wait(&engine_inst.rb1_sem)
    duration := time.since(start_time)
    engine_inst.empty_stalls_time_ns += i64(duration)
    return true
}

// Drives end-of-stream finalization, one step per call: first parses/flushes any record
// still in the decode buffer, then emits the deferred trailer rows one at a time, and
// finally — in aggregate mode — emits the single partial-aggregate row. Designed to be
// called repeatedly until it returns false.
//
// Parameters:
//   engine_inst: The active engine.
//
// Returns:
//   True if more EOF work remains (call again), false when a row is ready or finalization
//   is complete.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
handle_eof_and_skip_lines :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    if engine_inst.local_write_offset > engine_inst.local_read_offset {
        if ps.parse_next_record(engine_inst) do return true
        ps.io_thread_handle_eof(engine_inst, engine_inst.local_buf[:], engine_inst.local_read_offset, engine_inst.local_write_offset)
        engine_inst.local_read_offset = 0
        engine_inst.local_write_offset = 0
        if engine_inst.row_ready do return false
    }
    T := int(engine_inst.config.skip_trailer_lines)
    if T > 0 && engine_inst.pending_read_idx < engine_inst.pending_count {
        if engine_inst.config.trailer_field_idx >= 0 {
            idx := engine_inst.pending_read_idx
            record := engine_inst.pending_raw_pool[idx][:engine_inst.pending_raw_lens[idx]]
            wr.write_trailer_row(engine_inst, record)
        }
        engine_inst.pending_read_idx += 1
        return !engine_inst.row_ready
    }
    // In aggregate mode, emit the one partial result row at EOF.
    if engine_inst.agg_mode && !engine_inst.agg_emitted {
        ag.agg_emit_partial(engine_inst)
        return false  // row_ready is now true; caller will see it
    }
    return false
}

// Performs one iteration of the parse loop: try to parse a record already in the decode
// buffer; if none is available, either wait for / drain at EOF when RB1 is empty, or make
// buffer space and pull more input from RB1 — inflating it (compressed) or copying it
// verbatim (plaintext) into the decode buffer.
//
// Parameters:
//   engine_inst: The active engine.
//
// Returns:
//   True if the loop should continue, false to stop (row ready, EOF, batch boundary, or error).
//
// Allocator behavior:
//   This procedure does not itself allocate; variable-width row writes may grow the row
//   buffer via the engine allocator.
fixate_next_row_loop_step :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    // D1: a per-file LIMIT sets destroy_requested once the DATA-row limit is hit. The limit
    // only bounds data rows — header/trailer rows (and the EOF trailer flush) must still be
    // processed. The data-row limit is already enforced inside parse_normal_record (records
    // past the limit are skipped without emitting), so short-circuiting the whole loop here
    // would silently drop buffered trailer rows that follow the limit-reaching data row.
    // When the schema has NO header/trailer routing (the common case), the early stop is a
    // valid optimization; when it does, keep draining so trailers still flow.
    if engine_inst.destroy_requested {
        has_trailer_routing := engine_inst.config.record_type_col_idx >= 0 ||
                               engine_inst.config.skip_trailer_lines > 0 ||
                               engine_inst.config.trailer_field_idx >= 0 ||
                               engine_inst.config.header_field_idx >= 0
        if !has_trailer_routing do return false
    }
    // E2/BUG-004: while draining an oversize record, skip buffered bytes up to its next
    // delimiter before attempting to parse (so the record's tail is not parsed as a row).
    // io_thread_drain_oversize returns true while the delimiter has not been seen yet (the
    // buffer is now empty and more input must be pulled); false once the boundary is
    // consumed and normal parsing can resume.
    if engine_inst.draining_oversize && ps.io_thread_drain_oversize(engine_inst) {
        unread := rb.rb1_unread_data(engine_inst.rb1_header)
        if unread == 0 {
            if engine_inst.is_batching && !eof_is_signaled(engine_inst) {
                return false
            }
            return handle_zero_unread(engine_inst)
        }
        if engine_inst.config.compressed {
            return ps.io_thread_decompress_chunk(engine_inst, &engine_inst.dec, engine_inst.local_buf[:], &engine_inst.local_write_offset)
        }
        return ps.io_thread_copy_chunk(engine_inst, engine_inst.local_buf[:], &engine_inst.local_write_offset)
    }
    if ps.parse_next_record(engine_inst) do return true

    unread := rb.rb1_unread_data(engine_inst.rb1_header)
    if unread == 0 {
        if engine_inst.is_batching && !eof_is_signaled(engine_inst) {
            return false
        }
        return handle_zero_unread(engine_inst)
    }

    if !ps.io_thread_ensure_buffer_space(engine_inst, engine_inst.local_buf[:], &engine_inst.local_read_offset, &engine_inst.local_write_offset) {
        return false
    }
    if engine_inst.config.compressed {
        if !ps.io_thread_decompress_chunk(engine_inst, &engine_inst.dec, engine_inst.local_buf[:], &engine_inst.local_write_offset) {
            return false
        }
    } else {
        if !ps.io_thread_copy_chunk(engine_inst, engine_inst.local_buf[:], &engine_inst.local_write_offset) {
            return false
        }
    }
    return !engine_inst.error_flagged
}

// C-ABI boundary (@(export) proc "c"). Drives the parse loop until one output row is ready
// and returns a pointer to it in the single-row output buffer, writing its byte size to
// out_size. On error out_size is set to -1 and nil is returned; at EOF with no more rows
// out_size is 0 and nil is returned.
//
// Parameters:
//   engine_ptr: The opaque engine pointer.
//   out_size: Out-parameter receiving the row size, -1 on error, or 0 at EOF.
//
// Returns:
//   A pointer to the emitted UnsafeRow, or nil on error/EOF.
@(export)
fixate_next_row :: proc "c" (engine_ptr: rawptr, out_size: ^i32) -> rawptr {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil || engine_inst.error_flagged {
        if out_size != nil do out_size^ = -1
        return nil
    }
    // The steady-state parse path is allocation-free by construction (arena pre-sized in
    // fixate_get_required_memory_size, every buffer allocated at init, the corrupt-record
    // write clamped so the row buffer never grows). Install the panic allocator for BOTH
    // context.allocator and context.temp_allocator so any unexpected allocation aborts loudly
    // instead of silently using the engine arena or the global heap-backed temp scratch.
    context.allocator = runtime.panic_allocator()
    context.temp_allocator = runtime.panic_allocator()
    engine_inst.row_ready = false
    
    for !engine_inst.row_ready {
        if !fixate_next_row_loop_step(engine_inst) do break
    }
    
    if engine_inst.error_flagged {
        if out_size != nil do out_size^ = -1
        return nil
    }
    if engine_inst.row_ready {
        if out_size != nil do out_size^ = engine_inst.last_row_size
        return raw_data(engine_inst.row_buffer)
    }
    if out_size != nil do out_size^ = 0
    return nil
}

// C-ABI boundary (@(export) proc "c"). The batched hot path: parses up to max_rows records
// into the contiguous batch_row_buffer, filling out_row_ptrs/out_row_sizes with each row's
// address and size. Stops early when the batch buffer can't fit another max-size row or at
// EOF. Marked trivial in the Scala downcall, so it must not block indefinitely.
//
// Parameters:
//   engine_ptr: The opaque engine pointer.
//   max_rows: Maximum number of rows to produce this call.
//   out_row_ptrs: Out-array receiving each row's address.
//   out_row_sizes: Out-array receiving each row's byte size.
//
// Returns:
//   The number of rows produced (0 at EOF), -1 on parse error, or -2 when stalled with no
//   rows yet (the caller should wait for data and retry).
@(export)
fixate_next_rows :: proc "c" (
    engine_ptr: rawptr,
    max_rows: i32,
    out_row_ptrs: [^]uintptr,
    out_row_sizes: [^]i32,
) -> i32 {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil || engine_inst.error_flagged {
        return -1
    }
    // See fixate_next_row: the batched parse path must not allocate. Assert via the panic
    // allocator for both the value and temp allocators so a regression that introduces a hot-
    // path allocation fails fast rather than silently consuming the arena / global scratch.
    context.allocator = runtime.panic_allocator()
    context.temp_allocator = runtime.panic_allocator()

    engine_inst.is_batching = true
    engine_inst.batch_write_offset = 0
    
    rows_parsed: i32 = 0
    
    for rows_parsed < max_rows {
        if len(engine_inst.batch_row_buffer) - engine_inst.batch_write_offset < engine_inst.max_row_size {
            break
        }
        
        engine_inst.row_ready = false
        for !engine_inst.row_ready {
            if !fixate_next_row_loop_step(engine_inst) do break
        }
        
        if engine_inst.error_flagged {
            engine_inst.is_batching = false
            return -1
        }
        
        if engine_inst.row_ready {
            row_size := engine_inst.last_row_size
            out_row_ptrs[rows_parsed] = uintptr(raw_data(engine_inst.batch_row_buffer)) + uintptr(engine_inst.batch_write_offset)
            out_row_sizes[rows_parsed] = row_size
            
            rows_parsed += 1
            engine_inst.batch_write_offset += (int(row_size) + 7) & ~int(7)
        } else {
            // EOF or stalled. If stalled and rows_parsed is 0, return -2 to wait. The Acquire
            // read pairs with the Release in fixate_signal_eof so we never decide to wait on a
            // stale `false` after the producer has signaled EOF (FIX-003).
            if rows_parsed == 0 && !eof_is_signaled(engine_inst) {
                engine_inst.is_batching = false
                return -2
            }
            break
        }
    }
    
    engine_inst.is_batching = false
    return rows_parsed
}

// C-ABI boundary (@(export) proc "c"). Fills the caller's MetricsStruct with the engine's
// stall counters: RB1 full stalls and the parser input-wait (empty) stalls.
@(export)
fixate_get_metrics :: proc "c" (engine_ptr: rawptr, out: ^eng.MetricsStruct) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil && out != nil {
        out.rb1_full_stalls_count = engine_inst.rb1_header.full_stalls_count
        out.rb1_full_stalls_time_ns = engine_inst.rb1_header.full_stalls_time_ns
        out.empty_stalls_count = engine_inst.empty_stalls_count
        out.empty_stalls_time_ns = engine_inst.empty_stalls_time_ns
        out.uncompressed_bytes = engine_inst.uncompressed_bytes
    }
}

// C-ABI boundary (@(export) proc "c"). Copies the engine's resolved runtime optimization
// capabilities (SIMD tier, build profile, compression path, CPU feature bits) into the caller's
// EngineCapabilities struct so the JVM client can log the optimization level in effect. The
// struct is populated once at init and never mutated afterward, so this is lock-free.
@(export)
fixate_get_capabilities :: proc "c" (engine_ptr: rawptr, out: ^eng.EngineCapabilities) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil && out != nil {
        out^ = engine_inst.caps
    }
}

// C-ABI boundary (@(export) proc "c"). Copies the per-column parse-cycle counters (one u64
// per blueprint field) into the caller's buffer for the telemetry report. Counters are only
// non-zero when the engine was built with -define:FIXATE_PROFILE=true.
@(export)
fixate_get_column_cycles :: proc "c" (engine_ptr: rawptr, out_cycles: ^u64) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil && out_cycles != nil {
        count := int(engine_inst.blueprint.field_count)
        if count > 0 {
            mem.copy(out_cycles, raw_data(engine_inst.col_parse_cycles), count * size_of(u64))
        }
    }
}

// C-ABI boundary (@(export) proc "c"). Blocks the calling (reader) thread on the RB1 space
// semaphore until the parser frees room in Ring Buffer 1.
@(export)
fixate_wait_for_space :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        sync.sema_wait(&engine_inst.rb1_space_sem)
    }
}

// C-ABI boundary (@(export) proc "c"). Blocks the calling (consumer) thread on the RB1 data
// semaphore until the reader pushes more input; used by the Scala reader after fixate_next_rows
// returns -2 (stalled).
@(export)
fixate_wait_for_data :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        sync.sema_wait(&engine_inst.rb1_sem)
    }
}

// fixate_set_aggregates configures aggregate mode on an already-initialized engine.
// Must be called AFTER fixate_initialize and BEFORE the first fixate_next_rows call.
// agg_defs points to an array of agg_count FixateAggDef (each exactly 48 bytes).
// When agg_count == 0 the call is a no-op and agg_mode remains false.
@(export)
fixate_set_aggregates :: proc "c" (engine_ptr: rawptr, agg_count: i32, agg_defs: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil || agg_count <= 0 || agg_defs == nil do return

    // No allocation: agg_defs/agg_states live inline in EngineInstance (part of the
    // one-shot arena allocation). Copy the caller-owned defs into the inline array
    // and zero the accumulators. Clamp to MAX_AGGS for safety.
    n := int(agg_count)
    if n > eng.MAX_AGGS do n = eng.MAX_AGGS

    mem.copy(&engine_inst.agg_defs[0], agg_defs, n * size_of(eng.FixateAggDef))
    for i in 0..<n {
        engine_inst.agg_states[i] = {}
    }

    engine_inst.agg_count = i32(n)
    engine_inst.agg_mode = true
    engine_inst.agg_emitted = false
}

// C-ABI boundary (@(export) proc "c"). Installs the V2 predicate TREE (AND/OR/NOT over the leaf
// filters passed to fixate_initialize) on an already-initialized engine. Must be called AFTER
// fixate_initialize and BEFORE the first fixate_next_rows. node_count == 0 is a no-op — the
// engine keeps flat-AND over the leaves (pure-conjunction parity). nodes points to an array of
// node_count FilterNode (12 bytes each); the root is the LAST node. The nodes are copied into
// the engine arena (reserved by MAX_PREDICATE_NODES in fixate_get_required_memory_size), so no
// hot-path allocation occurs during parsing.
@(export)
fixate_set_predicate_nodes :: proc "c" (engine_ptr: rawptr, node_count: i32, nodes: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil || node_count <= 0 || nodes == nil do return
    // Allocate from the engine arena (the reserve covers up to MAX_PREDICATE_NODES nodes).
    context.allocator = engine_inst.allocator

    n := int(node_count)
    if n > eng.MAX_PREDICATE_NODES do n = eng.MAX_PREDICATE_NODES
    engine_inst.nodes = make([]bp.FilterNode, n, engine_inst.allocator)
    mem.copy(raw_data(engine_inst.nodes), nodes, n * size_of(bp.FilterNode))
    engine_inst.node_count = i32(n)
}

// C-ABI boundary (@(export) proc "c"). Configures pushed-down TABLESAMPLE (Proposal 01) on an
// already-initialized engine: an approximate, deterministic, seed-respecting Bernoulli sample
// where a non-selected data row skips the field parse. rate is the keep fraction; values <= 0 or
// >= 1 disable sampling (no-op / keep-all). Must be called before the first fixate_next_rows.
@(export)
fixate_set_sample :: proc "c" (engine_ptr: rawptr, rate: f64, seed: i64) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil do return
    if rate <= 0.0 || rate >= 1.0 {
        engine_inst.sample_active = false
        return
    }
    engine_inst.sample_active = true
    engine_inst.sample_seed = u64(seed)
    // Keep a row when splitmix64(seed+ordinal) < threshold; threshold = rate * 2^64.
    engine_inst.sample_threshold = u64(rate * 18446744073709551616.0)
    engine_inst.sample_ordinal = 0
}

// C-ABI boundary (@(export) proc "c"). Enables partition short-circuit (Proposal 04): the caller
// asserts every pushed filter is on columns constant per file, so the engine decides the whole
// file from its first data record (aborting non-matching files without parsing them). Opt-in;
// the Scala side enables it only when all pushed predicates reference the declared partition set.
@(export)
fixate_set_partition_short_circuit :: proc "c" (engine_ptr: rawptr, enabled: bool) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        engine_inst.partition_short_circuit = enabled
    }
}
