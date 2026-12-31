//! Minimal Apache Avro Object Container File (`Obj\x01`) writer for Iceberg manifests.
//!
//! Values are encoded positionally (the caller builds them in schema field order); the
//! writer emits the header (magic, `avro.schema` / `avro.codec = null` / user metadata,
//! 16-byte sync marker) followed by one data block terminated by the sync marker.

/// OCF magic.
pub const MAGIC: &[u8; 4] = b"Obj\x01";

/// An Avro datum (the subset Iceberg manifests use).
#[derive(Debug, Clone, PartialEq)]
pub enum Datum {
    /// `null`.
    Null,
    /// `boolean`.
    Boolean(bool),
    /// `int`.
    Int(i32),
    /// `long`.
    Long(i64),
    /// `string`.
    String(String),
    /// `bytes`.
    Bytes(Vec<u8>),
    /// `record` (fields in schema order).
    Record(Vec<Datum>),
    /// `array`.
    Array(Vec<Datum>),
    /// Union branch index + value.
    Union(u32, Box<Datum>),
}

impl Datum {
    /// `["null", T]` with a value.
    pub fn some(v: Datum) -> Datum {
        Datum::Union(1, Box::new(v))
    }

    /// `["null", T]` without a value.
    pub fn none() -> Datum {
        Datum::Union(0, Box::new(Datum::Null))
    }
}

fn write_long(out: &mut Vec<u8>, v: i64) {
    let mut z = ((v << 1) ^ (v >> 63)) as u64;
    while z >= 0x80 {
        out.push((z as u8 & 0x7f) | 0x80);
        z >>= 7;
    }
    out.push(z as u8);
}

fn write_bytes(out: &mut Vec<u8>, b: &[u8]) {
    write_long(out, b.len() as i64);
    out.extend_from_slice(b);
}

/// Binary-encode one datum.
pub fn encode(d: &Datum, out: &mut Vec<u8>) {
    match d {
        Datum::Null => {}
        Datum::Boolean(b) => out.push(u8::from(*b)),
        Datum::Int(v) => write_long(out, i64::from(*v)),
        Datum::Long(v) => write_long(out, *v),
        Datum::String(s) => write_bytes(out, s.as_bytes()),
        Datum::Bytes(b) => write_bytes(out, b),
        Datum::Record(fields) => fields.iter().for_each(|f| encode(f, out)),
        Datum::Array(items) => {
            if !items.is_empty() {
                write_long(out, items.len() as i64);
                items.iter().for_each(|i| encode(i, out));
            }
            write_long(out, 0);
        }
        Datum::Union(i, v) => {
            write_long(out, i64::from(*i));
            encode(v, out);
        }
    }
}

/// Write an OCF with `schema` (JSON text), user `metadata`, `records` and `sync`.
pub fn write_ocf(
    schema: &serde_json::Value,
    metadata: &[(&str, String)],
    records: &[Datum],
    sync: [u8; 16],
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    let schema_text = schema.to_string();
    let mut meta: Vec<(&str, &[u8])> = vec![
        ("avro.schema", schema_text.as_bytes()),
        ("avro.codec", b"null"),
    ];
    meta.extend(metadata.iter().map(|(k, v)| (*k, v.as_bytes())));
    write_long(&mut out, meta.len() as i64);
    for (k, v) in &meta {
        write_bytes(&mut out, k.as_bytes());
        write_bytes(&mut out, v);
    }
    write_long(&mut out, 0);
    out.extend_from_slice(&sync);
    let mut block = Vec::new();
    records.iter().for_each(|r| encode(r, &mut block));
    write_long(&mut out, records.len() as i64);
    write_long(&mut out, block.len() as i64);
    out.extend_from_slice(&block);
    out.extend_from_slice(&sync);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zigzag_and_layout() {
        let mut v = Vec::new();
        for n in [0i64, -1, 1, -64, 64] {
            write_long(&mut v, n);
        }
        assert_eq!(v, vec![0x00, 0x01, 0x02, 0x7f, 0x80, 0x01]);
        let sync = [7u8; 16];
        let f = write_ocf(
            &serde_json::json!({"type": "record", "name": "r", "fields": [{"name": "a", "type": "long"}]}),
            &[("k", "v".into())],
            &[Datum::Record(vec![Datum::Long(5)])],
            sync,
        );
        assert_eq!(&f[..4], MAGIC);
        assert_eq!(&f[f.len() - 16..], &sync);
        let text = String::from_utf8_lossy(&f);
        assert!(
            text.contains("avro.schema") && text.contains("avro.codec") && text.contains("null")
        );
        // block: count=1 (0x02), size=1 (0x02), datum long 5 (0x0a), sync
        let tail = &f[f.len() - 19..f.len() - 16];
        assert_eq!(tail, &[0x02, 0x02, 0x0a]);
    }
}
