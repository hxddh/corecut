//! A small generic Thrift *compact protocol* reader/writer.
//!
//! Corecut uses it to look at footer fields that `parquet` does not expose
//! without its `encryption` feature (`FileMetaData.encryption_algorithm`), and
//! the test corpus uses it to rewrite footers (dropping `encoding_stats`)
//! byte-exactly.

use crate::error::{CoreError, Result};

/// A decoded compact-protocol value.
#[derive(Debug, Clone, PartialEq)]
pub enum TValue {
    Bool(bool),
    I8(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    Double(f64),
    Binary(Vec<u8>),
    List(u8, Vec<TValue>),
    Set(u8, Vec<TValue>),
    Map(u8, u8, Vec<(TValue, TValue)>),
    Struct(Vec<(i16, TValue)>),
}

const T_TRUE: u8 = 1;
const T_FALSE: u8 = 2;
const T_I8: u8 = 3;
const T_I16: u8 = 4;
const T_I32: u8 = 5;
const T_I64: u8 = 6;
const T_DOUBLE: u8 = 7;
const T_BINARY: u8 = 8;
const T_LIST: u8 = 9;
const T_SET: u8 = 10;
const T_MAP: u8 = 11;
const T_STRUCT: u8 = 12;

const MAX_DEPTH: usize = 64;

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

fn err(msg: &str) -> CoreError {
    CoreError::corrupt("thrift", "<footer>", msg)
}

impl Reader<'_> {
    fn byte(&mut self) -> Result<u8> {
        let b = *self
            .buf
            .get(self.pos)
            .ok_or_else(|| err("unexpected end"))?;
        self.pos += 1;
        Ok(b)
    }
    fn varint(&mut self) -> Result<u64> {
        let mut out = 0u64;
        for shift in (0..70).step_by(7) {
            let b = self.byte()?;
            out |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(out);
            }
        }
        Err(err("varint too long"))
    }
    fn zigzag(&mut self) -> Result<i64> {
        let v = self.varint()?;
        Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
    }
    fn bytes(&mut self, n: usize) -> Result<&[u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| err("length overflow"))?;
        let s = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| err("unexpected end"))?;
        self.pos = end;
        Ok(s)
    }

    fn value(&mut self, ty: u8, depth: usize) -> Result<TValue> {
        if depth > MAX_DEPTH {
            return Err(err("nesting too deep"));
        }
        Ok(match ty {
            T_TRUE => TValue::Bool(true),
            T_FALSE => TValue::Bool(false),
            T_I8 => TValue::I8(self.byte()? as i8),
            T_I16 => TValue::I16(self.zigzag()? as i16),
            T_I32 => TValue::I32(self.zigzag()? as i32),
            T_I64 => TValue::I64(self.zigzag()?),
            T_DOUBLE => {
                let b: [u8; 8] = self.bytes(8)?.try_into().map_err(|_| err("double"))?;
                TValue::Double(f64::from_le_bytes(b))
            }
            T_BINARY => {
                let n = usize::try_from(self.varint()?).map_err(|_| err("binary too large"))?;
                TValue::Binary(self.bytes(n)?.to_vec())
            }
            T_LIST | T_SET => {
                let h = self.byte()?;
                let et = h & 0x0f;
                let n = if h >> 4 == 0x0f {
                    usize::try_from(self.varint()?).map_err(|_| err("collection too large"))?
                } else {
                    (h >> 4) as usize
                };
                if n > self.buf.len() {
                    return Err(err("collection too large"));
                }
                let mut items = Vec::with_capacity(n.min(1024));
                for _ in 0..n {
                    items.push(self.elem(et, depth + 1)?);
                }
                if ty == T_LIST {
                    TValue::List(et, items)
                } else {
                    TValue::Set(et, items)
                }
            }
            T_MAP => {
                let n = usize::try_from(self.varint()?).map_err(|_| err("map too large"))?;
                if n > self.buf.len() {
                    return Err(err("map too large"));
                }
                if n == 0 {
                    return Ok(TValue::Map(0, 0, Vec::new()));
                }
                let kv = self.byte()?;
                let (kt, vt) = (kv >> 4, kv & 0x0f);
                let mut items = Vec::with_capacity(n.min(1024));
                for _ in 0..n {
                    let k = self.elem(kt, depth + 1)?;
                    let v = self.elem(vt, depth + 1)?;
                    items.push((k, v));
                }
                TValue::Map(kt, vt, items)
            }
            T_STRUCT => TValue::Struct(self.struct_body(depth + 1)?),
            other => return Err(err(&format!("unknown type {other}"))),
        })
    }

    /// Collection elements: booleans are a full byte (0x01 true, 0x00 false).
    fn elem(&mut self, ty: u8, depth: usize) -> Result<TValue> {
        if ty == T_TRUE || ty == T_FALSE {
            return Ok(TValue::Bool(self.byte()? == T_TRUE));
        }
        self.value(ty, depth)
    }

    fn skip_elem(&mut self, ty: u8, depth: usize) -> Result<()> {
        if ty == T_TRUE || ty == T_FALSE {
            let _ = self.byte()?;
            return Ok(());
        }
        self.skip_value(ty, depth)
    }

    fn skip_value(&mut self, ty: u8, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(err("thrift nesting too deep"));
        }
        match ty {
            T_TRUE | T_FALSE => Ok(()),
            T_I8 => {
                let _ = self.byte()?;
                Ok(())
            }
            T_I16 | T_I32 | T_I64 => {
                let _ = self.zigzag()?;
                Ok(())
            }
            T_DOUBLE => {
                let _ = self.bytes(8)?;
                Ok(())
            }
            T_BINARY => {
                let n = usize::try_from(self.varint()?).map_err(|_| err("binary too large"))?;
                let _ = self.bytes(n)?;
                Ok(())
            }
            T_LIST | T_SET => {
                let h = self.byte()?;
                let et = h & 0x0f;
                let n = if h >> 4 == 0x0f {
                    usize::try_from(self.varint()?).map_err(|_| err("collection too large"))?
                } else {
                    (h >> 4) as usize
                };
                if n > self.buf.len() {
                    return Err(err("collection too large"));
                }
                for _ in 0..n {
                    self.skip_elem(et, depth + 1)?;
                }
                Ok(())
            }
            T_MAP => {
                let n = usize::try_from(self.varint()?).map_err(|_| err("map too large"))?;
                if n > self.buf.len() {
                    return Err(err("map too large"));
                }
                if n == 0 {
                    return Ok(());
                }
                let kv = self.byte()?;
                let (kt, vt) = (kv >> 4, kv & 0x0f);
                for _ in 0..n {
                    self.skip_elem(kt, depth + 1)?;
                    self.skip_elem(vt, depth + 1)?;
                }
                Ok(())
            }
            T_STRUCT => {
                let mut last: i16 = 0;
                loop {
                    let h = self.byte()?;
                    if h == 0 {
                        return Ok(());
                    }
                    let ty = h & 0x0f;
                    let delta = h >> 4;
                    last = if delta == 0 {
                        self.zigzag()? as i16
                    } else {
                        last.checked_add(i16::from(delta))
                            .ok_or_else(|| err("field id overflow"))?
                    };
                    self.skip_value(ty, depth + 1)?;
                }
            }
            other => Err(err(&format!("unknown type {other}"))),
        }
    }

    fn struct_body(&mut self, depth: usize) -> Result<Vec<(i16, TValue)>> {
        let mut fields = Vec::new();
        let mut last: i16 = 0;
        loop {
            let h = self.byte()?;
            if h == 0 {
                return Ok(fields);
            }
            let ty = h & 0x0f;
            let delta = h >> 4;
            let id = if delta == 0 {
                self.zigzag()? as i16
            } else {
                last.checked_add(i16::from(delta))
                    .ok_or_else(|| err("field id overflow"))?
            };
            last = id;
            fields.push((id, self.value(ty, depth)?));
        }
    }
}

/// Zero-allocation check for whether a top-level field `target` exists in a
/// Thrift Compact struct at `buf[0]`.
pub fn has_field(buf: &[u8], target: i16) -> Result<bool> {
    let mut r = Reader { buf, pos: 0 };
    let mut last: i16 = 0;
    loop {
        let h = r.byte()?;
        if h == 0 {
            return Ok(false);
        }
        let ty = h & 0x0f;
        let delta = h >> 4;
        let id = if delta == 0 {
            r.zigzag()? as i16
        } else {
            last.checked_add(i16::from(delta))
                .ok_or_else(|| err("field id overflow"))?
        };
        if id == target {
            return Ok(true);
        }
        last = id;
        r.skip_value(ty, 0)?;
    }
}

/// The bytes of top-level field `target`'s value in a Thrift Compact struct
/// at `buf[0]`, without decoding anything (fields before it are skipped,
/// fields after it are not read).
pub fn field_span(buf: &[u8], target: i16) -> Result<Option<std::ops::Range<usize>>> {
    let mut r = Reader { buf, pos: 0 };
    let mut last: i16 = 0;
    loop {
        let h = r.byte()?;
        if h == 0 {
            return Ok(None);
        }
        let ty = h & 0x0f;
        let delta = h >> 4;
        let id = if delta == 0 {
            r.zigzag()? as i16
        } else {
            last.checked_add(i16::from(delta))
                .ok_or_else(|| err("field id overflow"))?
        };
        let start = r.pos;
        r.skip_value(ty, 0)?;
        if id == target {
            return Ok(Some(start..r.pos));
        }
        last = id;
    }
}

/// Decode a struct starting at `buf[0]`. Returns the fields and the number of bytes consumed.
pub fn decode_struct(buf: &[u8]) -> Result<(Vec<(i16, TValue)>, usize)> {
    let mut r = Reader { buf, pos: 0 };
    let fields = r.struct_body(0)?;
    Ok((fields, r.pos))
}

fn type_of(v: &TValue) -> u8 {
    match v {
        TValue::Bool(true) => T_TRUE,
        TValue::Bool(false) => T_FALSE,
        TValue::I8(_) => T_I8,
        TValue::I16(_) => T_I16,
        TValue::I32(_) => T_I32,
        TValue::I64(_) => T_I64,
        TValue::Double(_) => T_DOUBLE,
        TValue::Binary(_) => T_BINARY,
        TValue::List(..) => T_LIST,
        TValue::Set(..) => T_SET,
        TValue::Map(..) => T_MAP,
        TValue::Struct(_) => T_STRUCT,
    }
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_zigzag(out: &mut Vec<u8>, v: i64) {
    put_varint(out, ((v << 1) ^ (v >> 63)) as u64);
}

fn put_value(out: &mut Vec<u8>, v: &TValue) {
    match v {
        TValue::Bool(_) => {}
        TValue::I8(x) => out.push(*x as u8),
        TValue::I16(x) => put_zigzag(out, i64::from(*x)),
        TValue::I32(x) => put_zigzag(out, i64::from(*x)),
        TValue::I64(x) => put_zigzag(out, *x),
        TValue::Double(x) => out.extend_from_slice(&x.to_le_bytes()),
        TValue::Binary(b) => {
            put_varint(out, b.len() as u64);
            out.extend_from_slice(b);
        }
        TValue::List(et, items) | TValue::Set(et, items) => {
            if items.len() < 15 {
                out.push(((items.len() as u8) << 4) | et);
            } else {
                out.push(0xf0 | et);
                put_varint(out, items.len() as u64);
            }
            for i in items {
                put_elem(out, i);
            }
        }
        TValue::Map(kt, vt, items) => {
            put_varint(out, items.len() as u64);
            if !items.is_empty() {
                out.push((kt << 4) | vt);
                for (k, v) in items {
                    put_elem(out, k);
                    put_elem(out, v);
                }
            }
        }
        TValue::Struct(fields) => put_struct(out, fields),
    }
}

fn put_elem(out: &mut Vec<u8>, v: &TValue) {
    match v {
        TValue::Bool(b) => out.push(if *b { 0x01 } else { 0x00 }),
        other => put_value(out, other),
    }
}

/// Encode a struct body (fields followed by the stop byte).
pub fn put_struct(out: &mut Vec<u8>, fields: &[(i16, TValue)]) {
    let mut last: i16 = 0;
    for (id, v) in fields {
        let ty = type_of(v);
        let delta = id.wrapping_sub(last);
        if delta > 0 && delta <= 15 {
            out.push(((delta as u8) << 4) | ty);
        } else {
            out.push(ty);
            put_zigzag(out, i64::from(*id));
        }
        last = *id;
        put_value(out, v);
    }
    out.push(0);
}

/// Encode a struct to a fresh buffer.
pub fn encode_struct(fields: &[(i16, TValue)]) -> Vec<u8> {
    let mut out = Vec::new();
    put_struct(&mut out, fields);
    out
}

/// Field lookup helper.
pub fn field(fields: &[(i16, TValue)], id: i16) -> Option<&TValue> {
    fields.iter().find(|(i, _)| *i == id).map(|(_, v)| v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_all_types() {
        let s = vec![
            (1, TValue::Bool(true)),
            (2, TValue::I8(-3)),
            (3, TValue::I16(-300)),
            (4, TValue::I32(123_456)),
            (40, TValue::I64(-9_000_000_000)),
            (41, TValue::Double(1.5)),
            (42, TValue::Binary(b"hello".to_vec())),
            (43, TValue::List(T_I32, (0..20).map(TValue::I32).collect())),
            (
                44,
                TValue::List(T_TRUE, vec![TValue::Bool(true), TValue::Bool(false)]),
            ),
            (
                45,
                TValue::Map(
                    T_BINARY,
                    T_I64,
                    vec![(TValue::Binary(b"k".to_vec()), TValue::I64(7))],
                ),
            ),
            (
                46,
                TValue::Struct(vec![(1, TValue::Bool(false)), (300, TValue::I32(1))]),
            ),
            (47, TValue::Map(0, 0, vec![])),
        ];
        let bytes = encode_struct(&s);
        let (back, used) = decode_struct(&bytes).unwrap();
        assert_eq!(used, bytes.len());
        assert_eq!(back, s);
    }

    #[test]
    fn truncated_input_is_an_error() {
        let bytes = encode_struct(&[(1, TValue::Binary(vec![0; 10]))]);
        assert!(decode_struct(&bytes[..5]).is_err());
    }
}
