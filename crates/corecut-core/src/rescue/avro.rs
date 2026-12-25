//! Avro container files, written with the header entries of the file they
//! replace: Iceberg readers find columns by the `field-id`s of the header's
//! schema, which a re-serialised schema may lose.

use apache_avro::Schema;
use apache_avro::types::Value;
use apache_avro::writer::datum::GenericDatumWriter;

use crate::error::{CoreError, Result};

const MAGIC: &[u8] = b"Obj\x01";

/// A container's header entries, in file order.
pub type Header = Vec<(String, Vec<u8>)>;

fn long(b: &mut &[u8]) -> Option<i64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let (first, rest) = b.split_first()?;
        *b = rest;
        n |= u64::from(first & 0x7f) << shift;
        if first & 0x80 == 0 {
            return Some((n >> 1) as i64 ^ -((n & 1) as i64));
        }
    }
    None
}

fn put_long(out: &mut Vec<u8>, v: i64) {
    let mut n = ((v << 1) ^ (v >> 63)) as u64;
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_long(out, b.len() as i64);
    out.extend_from_slice(b);
}

fn chunk<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = usize::try_from(long(b)?).ok()?;
    let v = b.get(..n)?;
    *b = &b[n..];
    Some(v)
}

/// The header entries of a container file.
pub fn header(bytes: &[u8]) -> Option<Header> {
    let mut b = bytes.strip_prefix(MAGIC)?;
    let mut out = Vec::new();
    loop {
        let mut n = long(&mut b)?;
        if n == 0 {
            return Some(out);
        }
        if n < 0 {
            n = n.checked_neg()?;
            long(&mut b)?;
        }
        for _ in 0..n {
            let k = std::str::from_utf8(chunk(&mut b)?).ok()?.to_string();
            out.push((k, chunk(&mut b)?.to_vec()));
        }
    }
}

/// A header entry as text.
pub fn text<'a>(h: &'a Header, key: &str) -> Option<&'a str> {
    let (_, v) = h.iter().find(|(k, _)| k == key)?;
    std::str::from_utf8(v).ok()
}

/// Write `records` under `header`, whose `avro.schema` they follow.
pub fn write(header: &Header, records: &[Value]) -> Result<Vec<u8>> {
    let err = |e: &dyn std::fmt::Display| CoreError::corrupt("iceberg", "new metadata", e);
    let schema = text(header, "avro.schema").ok_or_else(|| err(&"no schema"))?;
    let schema = Schema::parse_str(schema).map_err(|e| err(&e))?;
    let writer = GenericDatumWriter::builder(&schema)
        .build()
        .map_err(|e| err(&e))?;
    let mut out = MAGIC.to_vec();
    let kept: Vec<_> = header.iter().filter(|(k, _)| k != "avro.codec").collect();
    put_long(&mut out, kept.len() as i64 + 1);
    for (k, v) in kept {
        put_bytes(&mut out, k.as_bytes());
        put_bytes(&mut out, v);
    }
    put_bytes(&mut out, b"avro.codec");
    put_bytes(&mut out, b"deflate");
    put_long(&mut out, 0);
    let mut sync = [0u8; 16];
    getrandom::fill(&mut sync).map_err(|e| CoreError::io("random", e))?;
    out.extend_from_slice(&sync);
    for block in records.chunks(1000) {
        let mut z = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        for r in block {
            writer.write_value_ref(&mut z, r).map_err(|e| err(&e))?;
        }
        put_long(&mut out, block.len() as i64);
        put_bytes(&mut out, &z.finish().map_err(|e| err(&e))?);
        out.extend_from_slice(&sync);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_container_round_trips_with_its_header() {
        let schema = r#"{"type":"record","name":"r","fields":[{"name":"a","type":"long","field-id":7},{"name":"b","type":["null","string"],"field-id":8}]}"#;
        let h: Header = vec![
            ("avro.schema".into(), schema.into()),
            ("format-version".into(), b"2".to_vec()),
        ];
        let rows: Vec<Value> = (0..2500)
            .map(|i| {
                Value::Record(vec![
                    ("a".into(), Value::Long(i - 9)),
                    (
                        "b".into(),
                        Value::Union(1, Box::new(Value::String(format!("v{i}")))),
                    ),
                ])
            })
            .collect();
        let bytes = write(&h, &rows).unwrap();
        let back = header(&bytes).unwrap();
        assert_eq!(text(&back, "avro.schema"), Some(schema));
        assert_eq!(text(&back, "format-version"), Some("2"));
        let read: Vec<Value> = apache_avro::Reader::new(&bytes[..])
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(read, rows);
        assert!(header(b"PAR1").is_none());
        assert!(header(&bytes[..9]).is_none());
    }
}
