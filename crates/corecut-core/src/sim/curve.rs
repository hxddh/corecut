//! Space-filling curve keys over per-column ranks (computed in Rust because
//! DuckDB core has no Hilbert / Z-order function; spec §0.1 #5).

/// Bits per dimension for `dims` dimensions so that the key fits in a `u64`.
pub fn bits_for(dims: usize) -> u32 {
    if dims == 0 {
        0
    } else {
        (64 / dims as u32).min(32)
    }
}

/// Morton (Z-order) key: interleave the low `bits` bits of every coordinate,
/// most significant bit first, dimension 0 first.
pub fn morton(coords: &[u32], bits: u32) -> u64 {
    let mut key = 0u64;
    for b in (0..bits).rev() {
        for c in coords {
            key = (key << 1) | u64::from((c >> b) & 1);
        }
    }
    key
}

/// Hilbert key (Skilling, "Programming the Hilbert curve", 2004): transform
/// the axes into the transposed Hilbert index, then interleave like Morton.
pub fn hilbert(coords: &[u32], bits: u32) -> u64 {
    let n = coords.len();
    if n == 0 || bits == 0 {
        return 0;
    }
    let mut x: Vec<u32> = coords
        .iter()
        .map(|c| c & ((1u64 << bits) - 1) as u32)
        .collect();
    let m: u32 = 1 << (bits - 1);
    // Inverse undo excess work.
    let mut q = m;
    while q > 1 {
        let p = q - 1;
        for i in 0..n {
            if x[i] & q != 0 {
                x[0] ^= p;
            } else {
                let t = (x[0] ^ x[i]) & p;
                x[0] ^= t;
                x[i] ^= t;
            }
        }
        q >>= 1;
    }
    // Gray encode.
    for i in 1..n {
        x[i] ^= x[i - 1];
    }
    let mut t = 0u32;
    let mut q = m;
    while q > 1 {
        if x[n - 1] & q != 0 {
            t ^= q - 1;
        }
        q >>= 1;
    }
    for v in &mut x {
        *v ^= t;
    }
    morton(&x, bits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn morton_interleaves() {
        assert_eq!(morton(&[0b10, 0b01], 2), 0b1001);
        assert_eq!(morton(&[3, 3], 2), 0b1111);
        assert_eq!(bits_for(3), 21);
        assert_eq!(bits_for(1), 32);
    }

    #[test]
    fn hilbert_is_a_continuous_bijection_in_2d_and_3d() {
        for (dims, bits) in [(2usize, 4u32), (3, 3)] {
            let side = 1u32 << bits;
            let total = side.pow(dims as u32) as usize;
            let mut by_key = vec![None; total];
            let mut idx = vec![0u32; dims];
            for _ in 0..total {
                let k = hilbert(&idx, bits) as usize;
                assert!(by_key[k].is_none(), "duplicate key");
                by_key[k] = Some(idx.clone());
                for v in idx.iter_mut() {
                    *v += 1;
                    if *v < side {
                        break;
                    }
                    *v = 0;
                }
            }
            // Consecutive keys are neighbours (Manhattan distance 1).
            for w in by_key.windows(2) {
                let (a, b) = (w[0].as_ref().unwrap(), w[1].as_ref().unwrap());
                let dist: u32 = a.iter().zip(b).map(|(x, y)| x.abs_diff(*y)).sum();
                assert_eq!(dist, 1, "{a:?} -> {b:?}");
            }
        }
    }
}
