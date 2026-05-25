package search

import "core:simd"
import "core:sys/info"
import "base:intrinsics"

// CharSearchProc is the signature for a byte-search routine: find the first occurrence of
// byte c within the first n bytes at s, returning its index or -1. The engine stores the
// best implementation for the host CPU (selected by char_search_select) and calls it to
// locate the record delimiter.
CharSearchProc :: #type proc(s: ^byte, c: u8, n: int) -> int

// AVX2 implementation of the byte search: scans 32 bytes per iteration with a vector compare
// and trailing-zero scan, falling back to a scalar tail. Requires the avx2 target feature.
//
// Parameters:
//   s: Pointer to the bytes to search.
//   c: The byte to find.
//   n: Number of bytes to scan.
//
// Returns:
//   The index of the first match, or -1 if c is not present.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
// The AVX2 and AVX-512 paths exist only on amd64 (their @(enable_target_feature) procs are
// invalid for other build targets, e.g. the arm64 cross-compile).
when ODIN_ARCH == .amd64 {

@(enable_target_feature = "avx2")
char_search_avx2 :: proc(s: ^byte, c: u8, n: int) -> int {
    i := 0
    c_vec: simd.u8x32 = c
    
    for i + 32 <= n {
        slice := ([^]u8)(s)[i : i + 32]
        chunk := simd.from_slice(simd.u8x32, slice)
        cmp := simd.lanes_eq(chunk, c_vec)
        mask := simd.extract_msbs(cmp)
        val := transmute(u32)mask
        if val != 0 {
            return i + int(intrinsics.count_trailing_zeros(val))
        }
        i += 32
    }
    
    for i < n {
        if ([^]u8)(s)[i] == c {
            return i
        }
        i += 1
    }
    return -1
}

// AVX-512 implementation of the byte search: scans 64 bytes per iteration with a vector compare
// and trailing-zero scan over the 64-bit lane mask, falling back to a scalar tail. Requires the
// avx512f + avx512bw + avx512vl target features. avx512bw provides the byte-granular
// compare; avx512vl is required because the 64-lane compare legalizes through 256-bit
// masked compares (v32i1) which only exist with the vector-length extensions.
//
// Parameters:
//   s: Pointer to the bytes to search.
//   c: The byte to find.
//   n: Number of bytes to scan.
//
// Returns:
//   The index of the first match, or -1 if c is not present.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
@(enable_target_feature = "avx512f,avx512bw,avx512vl")
char_search_avx512 :: proc(s: ^byte, c: u8, n: int) -> int {
    i := 0
    c_vec: simd.u8x64 = c

    for i + 64 <= n {
        slice := ([^]u8)(s)[i : i + 64]
        chunk := simd.from_slice(simd.u8x64, slice)
        cmp := simd.lanes_eq(chunk, c_vec)
        mask := simd.extract_msbs(cmp)
        val := transmute(u64)mask
        if val != 0 {
            return i + int(intrinsics.count_trailing_zeros(val))
        }
        i += 64
    }

    for i < n {
        if ([^]u8)(s)[i] == c {
            return i
        }
        i += 1
    }
    return -1
}

} // when ODIN_ARCH == .amd64 (char_search_avx2 / char_search_avx512)

// 128-bit SIMD implementation of the byte search: scans 16 bytes per iteration with a vector
// compare and trailing-zero scan, falling back to a scalar tail. Used on SSE2 (x86) and arm64.
//
// Parameters:
//   s: Pointer to the bytes to search.
//   c: The byte to find.
//   n: Number of bytes to scan.
//
// Returns:
//   The index of the first match, or -1 if c is not present.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
char_search_simd128 :: proc(s: ^byte, c: u8, n: int) -> int {
    i := 0
    c_vec: simd.u8x16 = c
    
    for i + 16 <= n {
        slice := ([^]u8)(s)[i : i + 16]
        chunk := simd.from_slice(simd.u8x16, slice)
        cmp := simd.lanes_eq(chunk, c_vec)
        mask := simd.extract_msbs(cmp)
        val := transmute(u16)mask
        if val != 0 {
            return i + int(intrinsics.count_trailing_zeros(val))
        }
        i += 16
    }
    
    for i < n {
        if ([^]u8)(s)[i] == c {
            return i
        }
        i += 1
    }
    return -1
}

// Scalar byte-by-byte fallback search, used when no SIMD path is available.
//
// Parameters:
//   s: Pointer to the bytes to search.
//   c: The byte to find.
//   n: Number of bytes to scan.
//
// Returns:
//   The index of the first match, or -1 if c is not present.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
char_search_scalar :: proc(s: ^byte, c: u8, n: int) -> int {
    for i in 0..<n {
        if ([^]u8)(s)[i] == c {
            return i
        }
    }
    return -1
}

// Picks the fastest byte-search implementation for the host CPU at runtime: AVX2 or SSE2 on
// amd64, the 128-bit SIMD path on arm64, else the scalar fallback. Called once at engine init.
//
// Returns:
//   A CharSearchProc suitable for the current architecture/features.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
char_search_select :: proc() -> CharSearchProc {
    features := info.cpu_features()
    when ODIN_ARCH == .amd64 {
        if .avx512f in features && .avx512bw in features && .avx512vl in features {
            return char_search_avx512
        }
        if .avx2 in features {
            return char_search_avx2
        }
        if .sse2 in features {
            return char_search_simd128
        }
    } else when ODIN_ARCH == .arm64 {
        return char_search_simd128
    }
    return char_search_scalar
}

// SimdTier names the SIMD level backing the hot delimiter scan that char_search_select chose
// for this host. Reported through EngineCapabilities so clients can see the optimization level
// actually in effect at runtime. The integer values are part of the FFI contract.
SimdTier :: enum u8 {
    Scalar  = 0, // no vector path
    Simd128 = 1, // 16-byte: SSE2 on x86, NEON on arm64
    Avx2    = 2, // 32-byte
    Avx512  = 3, // 64-byte (avx512f+bw+vl)
}

// char_search_tier returns the SimdTier char_search_select resolves for the host CPU, using the
// exact same feature checks so the reported tier matches the kernel actually installed.
char_search_tier :: proc() -> SimdTier {
    features := info.cpu_features()
    when ODIN_ARCH == .amd64 {
        if .avx512f in features && .avx512bw in features && .avx512vl in features do return .Avx512
        if .avx2 in features do return .Avx2
        if .sse2 in features do return .Simd128
    } else when ODIN_ARCH == .arm64 {
        return .Simd128
    }
    return .Scalar
}

// char_search_tier_name returns a short human-readable label for the resolved SIMD tier.
char_search_tier_name :: proc() -> string {
    switch char_search_tier() {
    case .Avx512:  return "avx512"
    case .Avx2:    return "avx2"
    case .Simd128: return ODIN_ARCH == .arm64 ? "neon" : "sse2"
    case .Scalar:  return "scalar"
    }
    return "scalar"
}

// Convenience byte search that picks AVX2 or 128-bit SIMD per call by querying CPU features
// inline (unlike char_search_select, which resolves the implementation once). Returns the
// index of the first occurrence of c within the first n bytes at s, or -1.
//
// Parameters:
//   s: Pointer to the bytes to search.
//   c: The byte to find.
//   n: Number of bytes to scan.
//
// Returns:
//   The index of the first match, or -1 if c is not present.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
char_search_dispatch :: proc(s: ^byte, c: u8, n: int) -> int {
    when ODIN_ARCH == .amd64 {
        features := info.cpu_features()
        if .avx512f in features && .avx512bw in features && .avx512vl in features {
            return char_search_avx512(s, c, n)
        } else if .avx2 in features {
            return char_search_avx2(s, c, n)
        }
    }
    return char_search_simd128(s, c, n)
}
