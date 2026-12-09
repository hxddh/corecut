//! Order-preserving byte encoding of statistic bounds (spec §4.1).
//!
//! Every key starts with a one-byte kind tag so keys of different kinds never
//! compare as equal. Within a kind, `a < b` as values iff `enc(a) < enc(b)`
//! as bytes.

use serde::{Deserialize, Serialize};

/// What a column's sort keys represent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyKind {
    Bool,
    Int,
    UInt,
    Float,
    Decimal,
    Temporal,
    Bytes,
    /// No order-preserving encoding (INT96, intervals, nested, variant, …).
    Unsupported,
}

impl KeyKind {
    fn tag(self) -> u8 {
        match self {
            Self::Bool => 0x01,
            Self::Int => 0x02,
            Self::UInt => 0x03,
            Self::Float => 0x04,
            Self::Decimal => 0x05,
            Self::Temporal => 0x06,
            Self::Bytes => 0x07,
            Self::Unsupported => 0xff,
        }
    }
}

/// Maximum number of value bytes kept for string/binary keys.
/// Long enough for keys that share a prefix (URLs, object paths, tenant
/// ids): Parquet writers truncate statistics at 64 bytes by default.
pub const BYTES_PREFIX: usize = 128;

/// Boolean.
pub fn bool_key(v: bool) -> Vec<u8> {
    vec![KeyKind::Bool.tag(), u8::from(v)]
}

/// Signed integer (also used for dates/timestamps with [`KeyKind::Temporal`]).
pub fn int_key(kind: KeyKind, v: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(kind.tag());
    out.extend_from_slice(&((v as u64) ^ (1 << 63)).to_be_bytes());
    out
}

/// Unsigned integer.
pub fn uint_key(v: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(KeyKind::UInt.tag());
    out.extend_from_slice(&v.to_be_bytes());
    out
}

/// IEEE-754 double. `NaN` has no key; `-0.0` is folded into `+0.0`.
pub fn float_key(v: f64) -> Option<Vec<u8>> {
    if v.is_nan() {
        return None;
    }
    let v = if v == 0.0 { 0.0 } else { v };
    let bits = v.to_bits();
    let ordered = if bits & (1 << 63) != 0 {
        !bits
    } else {
        bits | (1 << 63)
    };
    let mut out = Vec::with_capacity(9);
    out.push(KeyKind::Float.tag());
    out.extend_from_slice(&ordered.to_be_bytes());
    Some(out)
}

/// Fixed-point value `unscaled × 10^-scale`, rescaled to `target_scale`.
/// Returns `None` if rescaling overflows `i128`.
pub fn decimal_key(unscaled: i128, scale: i32, target_scale: i32) -> Option<Vec<u8>> {
    let diff = target_scale.checked_sub(scale)?;
    let v = if diff >= 0 {
        unscaled.checked_mul(10i128.checked_pow(diff as u32)?)?
    } else {
        // Truncation towards −∞ keeps the order (not strictness) of bounds.
        unscaled.div_euclid(10i128.checked_pow(diff.unsigned_abs())?)
    };
    let mut out = Vec::with_capacity(17);
    out.push(KeyKind::Decimal.tag());
    out.extend_from_slice(&((v as u128) ^ (1 << 127)).to_be_bytes());
    Some(out)
}

/// Re-encode a [`decimal_key`] written at `scale` for `target_scale`, so
/// keys from files whose decimal scale evolved compare by value. `None` if
/// the key is not a decimal key or rescaling overflows `i128`.
pub fn rescale_decimal_key(key: &[u8], scale: i32, target_scale: i32) -> Option<Vec<u8>> {
    if key.len() != 17 || key[0] != KeyKind::Decimal.tag() {
        return None;
    }
    let mut b = [0u8; 16];
    b.copy_from_slice(&key[1..]);
    let v = (u128::from_be_bytes(b) ^ (1 << 127)) as i128;
    decimal_key(v, scale, target_scale)
}

/// String/binary prefix. A truncated upper bound gets a trailing `0xFF` so the
/// interval still contains the real value.
pub fn bytes_key(v: &[u8], is_max: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(BYTES_PREFIX + 2);
    out.push(KeyKind::Bytes.tag());
    if v.len() > BYTES_PREFIX {
        out.extend_from_slice(&v[..BYTES_PREFIX]);
        if is_max {
            out.push(0xff);
        }
    } else {
        out.extend_from_slice(v);
    }
    out
}

/// An upper bound for a string max a writer truncated (marked inexact):
/// the prefix followed by `0xFF`, which sorts after every value it
/// starts.
pub fn bytes_key_open_max(v: &[u8]) -> Vec<u8> {
    let n = v.len().min(BYTES_PREFIX);
    let mut out = Vec::with_capacity(n + 2);
    out.push(KeyKind::Bytes.tag());
    out.extend_from_slice(&v[..n]);
    out.push(0xff);
    out
}

/// Sign-extend a big-endian two's complement integer (Parquet/Iceberg decimals).
pub fn be_twos_complement_to_i128(b: &[u8]) -> Option<i128> {
    if b.is_empty() || b.len() > 16 {
        return None;
    }
    let neg = b[0] & 0x80 != 0;
    let mut buf = if neg { [0xffu8; 16] } else { [0u8; 16] };
    buf[16 - b.len()..].copy_from_slice(b);
    Some(i128::from_be_bytes(buf))
}

/// Shorten a display value for `safe` mode: 16 characters plus an ellipsis.
pub fn safe_display(s: &str) -> String {
    const MAX: usize = 16;
    if s.chars().count() > MAX {
        let mut t: String = s.chars().take(MAX).collect();
        t.push('…');
        t
    } else {
        s.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sorted<T: Clone, K: Ord>(v: &[T], key: impl Fn(&T) -> K) -> bool {
        v.windows(2).all(|w| key(&w[0]) < key(&w[1]))
    }

    #[test]
    fn ints_preserve_order() {
        let v = [i64::MIN, -5, -1, 0, 1, 7, i64::MAX];
        assert!(sorted(&v, |x| int_key(KeyKind::Int, *x)));
        let u = [0u64, 1, 255, u64::MAX];
        assert!(sorted(&u, |x| uint_key(*x)));
    }

    #[test]
    fn floats_preserve_order_and_fold_zero() {
        let v = [
            f64::NEG_INFINITY,
            -1e300,
            -1.0,
            -f64::MIN_POSITIVE,
            0.0,
            1e-300,
            2.5,
            f64::INFINITY,
        ];
        assert!(sorted(&v, |x| float_key(*x).unwrap()));
        assert_eq!(float_key(-0.0), float_key(0.0));
        assert_eq!(float_key(f64::NAN), None);
    }

    #[test]
    fn decimals_rescale_and_order() {
        // 1.5 (scale 1) vs 1.25 (scale 2) at target scale 2
        let a = decimal_key(15, 1, 2).unwrap();
        let b = decimal_key(125, 2, 2).unwrap();
        let c = decimal_key(-1, 0, 2).unwrap();
        assert!(c < b && b < a);
        assert_eq!(be_twos_complement_to_i128(&[0xff, 0x38]), Some(-200));
        assert_eq!(be_twos_complement_to_i128(&[0x01, 0x00]), Some(256));
    }

    #[test]
    fn bytes_prefix_bounds_contain_value() {
        let long = vec![b'a'; BYTES_PREFIX + 8];
        let max = bytes_key(&long, true);
        let real = {
            let mut k = vec![KeyKind::Bytes.tag()];
            k.extend_from_slice(&long);
            k
        };
        assert!(max > real);
        assert!(bytes_key(&long, false) <= real);
    }

    #[test]
    fn kinds_do_not_collide() {
        assert_ne!(int_key(KeyKind::Int, 0)[0], uint_key(0)[0]);
    }

    #[test]
    fn display_truncation() {
        assert_eq!(safe_display("short"), "short");
        assert_eq!(
            safe_display("abcdefghijklmnopqrstuvwxyz"),
            "abcdefghijklmnop…"
        );
    }
}
