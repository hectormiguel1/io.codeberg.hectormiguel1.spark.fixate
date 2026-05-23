package fixate

import "core:simd"
import "core:sys/info"
import "base:intrinsics"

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

char_search_sse2 :: proc(s: ^byte, c: u8, n: int) -> int {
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

char_search_scalar :: proc(s: ^byte, c: u8, n: int) -> int {
    for i in 0..<n {
        if ([^]u8)(s)[i] == c {
            return i
        }
    }
    return -1
}

char_search_dispatch :: proc(s: ^byte, c: u8, n: int) -> int {
    features := info.cpu_features()
    if .avx2 in features {
        return char_search_avx2(s, c, n)
    } else {
        return char_search_sse2(s, c, n)
    }
}
