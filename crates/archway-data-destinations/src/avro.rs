//! Minimal Apache Avro Object Container File (OCF) encoder / decoder, in safe Rust.
//!
//! Supports the subset Iceberg v2 manifests and manifest lists use: `null`, `boolean`,
//! `int`, `long`, `float`, `double`, `bytes`, `string`, `record`, `enum`, `array`, `map`,
//! `fixed` and unions, with the `null` codec only. A file is `Obj\x01`, then a metadata
//! map (`avro.schema`, `avro.codec`, user keys), then a 16-byte sync marker, then blocks
//! of `(count, byte size, data, sync)`. The decoder bounds every length against the
//! remaining input and verifies every sync marker.

use std::collections::BTreeMap;

use serde_json::Value as Json;

use crate::error::{DestinationError, Result};

/// OCF magic.
pub(crate) const MAGIC: &[u8; 4] = b"Obj\x01";
const MAX_DEPTH: usize = 32;
const MAX_ITEMS: u64 = 1 << 20;

fn bad(why: &str) -> DestinationError {
    DestinationError::Catalog(format!("invalid Avro data: {why}"))
}

/// Avro schema (the supported subset).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Schema {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Record(Vec<(String, Schema)>),
    Enum(Vec<String>),
    Array(Box<Schema>),
    Map(Box<Schema>),
    Union(Vec<Schema>),
    Fixed(usize),
}

impl Schema {
    /// Parse an Avro schema JSON document.
    pub(crate) fn parse(json: &Json) -> Result<Schema> {
        parse_schema(json, 0)
    }
}

fn parse_schema(json: &Json, depth: usize) -> Result<Schema> {
    if depth > MAX_DEPTH {
        return Err(bad("schema nesting too deep"));
    }
    match json {
        Json::String(name) => primitive(name).ok_or_else(|| bad("unknown or named type reference")),
        Json::Array(branches) => Ok(Schema::Union(
            branches
                .iter()
                .map(|b| parse_schema(b, depth + 1))
                .collect::<Result<Vec<_>>>()?,
        )),
        Json::Object(obj) => {
            let ty = obj
                .get("type")
                .ok_or_else(|| bad("schema object without type"))?;
            match ty.as_str() {
                Some("record") | Some("error") => {
                    let fields = obj
                        .get("fields")
                        .and_then(Json::as_array)
                        .ok_or_else(|| bad("record without fields"))?;
                    let mut out = Vec::with_capacity(fields.len());
                    for f in fields {
                        let name = f
                            .get("name")
                            .and_then(Json::as_str)
                            .ok_or_else(|| bad("field without name"))?;
                        let schema = parse_schema(
                            f.get("type").ok_or_else(|| bad("field without type"))?,
                            depth + 1,
                        )?;
                        out.push((name.to_string(), schema));
                    }
                    Ok(Schema::Record(out))
                }
                Some("enum") => {
                    let symbols = obj
                        .get("symbols")
                        .and_then(Json::as_array)
                        .ok_or_else(|| bad("enum without symbols"))?;
                    Ok(Schema::Enum(
                        symbols
                            .iter()
                            .map(|s| {
                                s.as_str()
                                    .map(str::to_string)
                                    .ok_or_else(|| bad("enum symbol"))
                            })
                            .collect::<Result<_>>()?,
                    ))
                }
                Some("array") => Ok(Schema::Array(Box::new(parse_schema(
                    obj.get("items").ok_or_else(|| bad("array without items"))?,
                    depth + 1,
                )?))),
                Some("map") => Ok(Schema::Map(Box::new(parse_schema(
                    obj.get("values").ok_or_else(|| bad("map without values"))?,
                    depth + 1,
                )?))),
                Some("fixed") => {
                    let size = obj
                        .get("size")
                        .and_then(Json::as_u64)
                        .ok_or_else(|| bad("fixed without size"))?;
                    Ok(Schema::Fixed(
                        usize::try_from(size).map_err(|_| bad("fixed size"))?,
                    ))
                }
                Some(other) => primitive(other).ok_or_else(|| bad("unknown type")),
                None => parse_schema(ty, depth + 1),
            }
        }
        _ => Err(bad("schema must be a string, array or object")),
    }
}

fn primitive(name: &str) -> Option<Schema> {
    Some(match name {
        "null" => Schema::Null,
        "boolean" => Schema::Boolean,
        "int" => Schema::Int,
        "long" => Schema::Long,
        "float" => Schema::Float,
        "double" => Schema::Double,
        "bytes" => Schema::Bytes,
        "string" => Schema::String,
        _ => return None,
    })
}

/// An Avro datum.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Null,
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Bytes(Vec<u8>),
    String(String),
    Record(Vec<(String, Value)>),
    Enum(u32),
    Array(Vec<Value>),
    Map(Vec<(String, Value)>),
    /// Union branch index and value.
    Union(u32, Box<Value>),
    Fixed(Vec<u8>),
}

impl Value {
    /// Record field by name (unwrapping a union around the record).
    pub(crate) fn field(&self, name: &str) -> Option<&Value> {
        match self {
            Value::Record(fields) => fields.iter().find(|(n, _)| n == name).map(|(_, v)| v),
            Value::Union(_, inner) => inner.field(name),
            _ => None,
        }
    }

    fn unwrap_union(&self) -> &Value {
        match self {
            Value::Union(_, inner) => inner.unwrap_union(),
            v => v,
        }
    }

    pub(crate) fn as_long(&self) -> Option<i64> {
        match self.unwrap_union() {
            Value::Long(v) => Some(*v),
            Value::Int(v) => Some(i64::from(*v)),
            _ => None,
        }
    }

    pub(crate) fn as_str(&self) -> Option<&str> {
        match self.unwrap_union() {
            Value::String(s) => Some(s),
            _ => None,
        }
    }
}

/// Required field accessors that fail closed (never default a missing value).
pub(crate) fn req_long(v: &Value, name: &str) -> Result<i64> {
    v.field(name).and_then(Value::as_long).ok_or_else(|| {
        DestinationError::Catalog(format!("Avro record lacks required field {name}"))
    })
}

pub(crate) fn req_str<'a>(v: &'a Value, name: &str) -> Result<&'a str> {
    v.field(name).and_then(Value::as_str).ok_or_else(|| {
        DestinationError::Catalog(format!("Avro record lacks required field {name}"))
    })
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

/// Encode `value` against `schema`, refusing any mismatch.
pub(crate) fn encode(schema: &Schema, value: &Value, out: &mut Vec<u8>) -> Result<()> {
    match (schema, value) {
        (Schema::Null, Value::Null) => {}
        (Schema::Boolean, Value::Boolean(b)) => out.push(u8::from(*b)),
        (Schema::Int, Value::Int(v)) => write_long(out, i64::from(*v)),
        (Schema::Long, Value::Long(v)) => write_long(out, *v),
        (Schema::Float, Value::Float(v)) => out.extend_from_slice(&v.to_le_bytes()),
        (Schema::Double, Value::Double(v)) => out.extend_from_slice(&v.to_le_bytes()),
        (Schema::Bytes, Value::Bytes(b)) => write_bytes(out, b),
        (Schema::String, Value::String(s)) => write_bytes(out, s.as_bytes()),
        (Schema::Fixed(n), Value::Fixed(b)) if b.len() == *n => out.extend_from_slice(b),
        (Schema::Enum(symbols), Value::Enum(i)) if (*i as usize) < symbols.len() => {
            write_long(out, i64::from(*i))
        }
        (Schema::Record(fields), Value::Record(values)) => {
            if fields.len() != values.len() {
                return Err(bad("record arity mismatch"));
            }
            for ((name, fs), (vn, v)) in fields.iter().zip(values) {
                if name != vn {
                    return Err(bad("record field order mismatch"));
                }
                encode(fs, v, out)?;
            }
        }
        (Schema::Array(item), Value::Array(items)) => {
            if !items.is_empty() {
                write_long(out, items.len() as i64);
                for v in items {
                    encode(item, v, out)?;
                }
            }
            write_long(out, 0);
        }
        (Schema::Map(vs), Value::Map(entries)) => {
            if !entries.is_empty() {
                write_long(out, entries.len() as i64);
                for (k, v) in entries {
                    write_bytes(out, k.as_bytes());
                    encode(vs, v, out)?;
                }
            }
            write_long(out, 0);
        }
        (Schema::Union(branches), Value::Union(i, v)) => {
            let branch = branches
                .get(*i as usize)
                .ok_or_else(|| bad("union branch out of range"))?;
            write_long(out, i64::from(*i));
            encode(branch, v, out)?;
        }
        _ => return Err(bad("value does not match schema")),
    }
    Ok(())
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.remaining() {
            return Err(bad("truncated input"));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn long(&mut self) -> Result<i64> {
        let mut z: u64 = 0;
        for shift in (0..64).step_by(7) {
            let b = self.take(1)?[0];
            z |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok((z >> 1) as i64 ^ -((z & 1) as i64));
            }
        }
        Err(bad("varint too long"))
    }

    fn len(&mut self) -> Result<usize> {
        let n = self.long()?;
        let n = usize::try_from(n).map_err(|_| bad("negative length"))?;
        if n > self.remaining() {
            return Err(bad("length exceeds input"));
        }
        Ok(n)
    }

    /// Block item count (negative counts carry a byte size, which is skipped).
    fn block_count(&mut self) -> Result<u64> {
        let n = self.long()?;
        if n < 0 {
            self.long()?;
            Ok(n.unsigned_abs())
        } else {
            Ok(n as u64)
        }
    }
}

fn decode(schema: &Schema, r: &mut Reader<'_>, depth: usize) -> Result<Value> {
    if depth > MAX_DEPTH {
        return Err(bad("datum nesting too deep"));
    }
    Ok(match schema {
        Schema::Null => Value::Null,
        Schema::Boolean => match r.take(1)?[0] {
            0 => Value::Boolean(false),
            1 => Value::Boolean(true),
            _ => return Err(bad("boolean byte")),
        },
        Schema::Int => Value::Int(i32::try_from(r.long()?).map_err(|_| bad("int out of range"))?),
        Schema::Long => Value::Long(r.long()?),
        Schema::Float => Value::Float(f32::from_le_bytes(
            r.take(4)?.try_into().map_err(|_| bad("float"))?,
        )),
        Schema::Double => Value::Double(f64::from_le_bytes(
            r.take(8)?.try_into().map_err(|_| bad("double"))?,
        )),
        Schema::Bytes => {
            let n = r.len()?;
            Value::Bytes(r.take(n)?.to_vec())
        }
        Schema::String => {
            let n = r.len()?;
            Value::String(
                String::from_utf8(r.take(n)?.to_vec()).map_err(|_| bad("string is not UTF-8"))?,
            )
        }
        Schema::Fixed(n) => Value::Fixed(r.take(*n)?.to_vec()),
        Schema::Enum(symbols) => {
            let i = u32::try_from(r.long()?).map_err(|_| bad("enum index"))?;
            if i as usize >= symbols.len() {
                return Err(bad("enum index out of range"));
            }
            Value::Enum(i)
        }
        Schema::Record(fields) => Value::Record(
            fields
                .iter()
                .map(|(n, s)| Ok((n.clone(), decode(s, r, depth + 1)?)))
                .collect::<Result<Vec<_>>>()?,
        ),
        Schema::Array(item) => {
            let mut items = Vec::new();
            loop {
                let n = r.block_count()?;
                if n == 0 {
                    break;
                }
                if items.len() as u64 + n > MAX_ITEMS {
                    return Err(bad("too many array items"));
                }
                for _ in 0..n {
                    items.push(decode(item, r, depth + 1)?);
                }
            }
            Value::Array(items)
        }
        Schema::Map(vs) => {
            let mut entries = Vec::new();
            loop {
                let n = r.block_count()?;
                if n == 0 {
                    break;
                }
                if entries.len() as u64 + n > MAX_ITEMS {
                    return Err(bad("too many map entries"));
                }
                for _ in 0..n {
                    let k = r.len()?;
                    let key = String::from_utf8(r.take(k)?.to_vec())
                        .map_err(|_| bad("map key is not UTF-8"))?;
                    entries.push((key, decode(vs, r, depth + 1)?));
                }
            }
            Value::Map(entries)
        }
        Schema::Union(branches) => {
            let i = u32::try_from(r.long()?).map_err(|_| bad("union index"))?;
            let branch = branches
                .get(i as usize)
                .ok_or_else(|| bad("union index out of range"))?;
            Value::Union(i, Box::new(decode(branch, r, depth + 1)?))
        }
    })
}

/// Write an OCF (null codec, one block) with `schema_json` and user metadata `meta`.
pub(crate) fn write_ocf(
    schema_json: &Json,
    meta: &[(&str, String)],
    records: &[Value],
    sync: [u8; 16],
) -> Result<Vec<u8>> {
    let schema = Schema::parse(schema_json)?;
    let schema_text =
        serde_json::to_string(schema_json).map_err(|_| bad("cannot encode schema"))?;
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    let mut entries: Vec<(&str, &[u8])> = vec![
        ("avro.schema", schema_text.as_bytes()),
        ("avro.codec", b"null"),
    ];
    entries.extend(meta.iter().map(|(k, v)| (*k, v.as_bytes())));
    write_long(&mut out, entries.len() as i64);
    for (k, v) in entries {
        write_bytes(&mut out, k.as_bytes());
        write_bytes(&mut out, v);
    }
    write_long(&mut out, 0);
    out.extend_from_slice(&sync);
    if !records.is_empty() {
        let mut block = Vec::new();
        for rec in records {
            encode(&schema, rec, &mut block)?;
        }
        write_long(&mut out, records.len() as i64);
        write_long(&mut out, block.len() as i64);
        out.extend_from_slice(&block);
        out.extend_from_slice(&sync);
    }
    Ok(out)
}

/// A decoded OCF.
#[derive(Debug, Clone)]
pub(crate) struct Ocf {
    /// Writer schema JSON from the header.
    pub schema_json: Json,
    /// Header metadata (including `avro.schema` / `avro.codec`).
    pub meta: BTreeMap<String, Vec<u8>>,
    /// Records in file order.
    pub records: Vec<Value>,
}

impl Ocf {
    /// UTF-8 metadata value.
    pub(crate) fn meta_str(&self, key: &str) -> Option<&str> {
        self.meta.get(key).and_then(|v| std::str::from_utf8(v).ok())
    }
}

/// Decode an OCF, verifying magic, codec, sync markers and that every byte is consumed.
pub(crate) fn read_ocf(bytes: &[u8]) -> Result<Ocf> {
    let mut r = Reader { buf: bytes, pos: 0 };
    if r.take(4)? != MAGIC {
        return Err(bad("missing Obj\\x01 magic"));
    }
    let mut meta = BTreeMap::new();
    loop {
        let n = r.block_count()?;
        if n == 0 {
            break;
        }
        if meta.len() as u64 + n > 1024 {
            return Err(bad("too many metadata entries"));
        }
        for _ in 0..n {
            let k = r.len()?;
            let key = String::from_utf8(r.take(k)?.to_vec()).map_err(|_| bad("metadata key"))?;
            let v = r.len()?;
            meta.insert(key, r.take(v)?.to_vec());
        }
    }
    let sync: [u8; 16] = r.take(16)?.try_into().map_err(|_| bad("sync marker"))?;
    match meta.get("avro.codec").map(Vec::as_slice) {
        None | Some(b"null") => {}
        Some(_) => return Err(bad("only the null codec is supported")),
    }
    let schema_bytes = meta
        .get("avro.schema")
        .ok_or_else(|| bad("header lacks avro.schema"))?;
    let schema_json: Json =
        serde_json::from_slice(schema_bytes).map_err(|_| bad("avro.schema is not JSON"))?;
    let schema = Schema::parse(&schema_json)?;
    let mut records = Vec::new();
    while r.remaining() > 0 {
        let count = r.long()?;
        let size = r.long()?;
        let count = u64::try_from(count).map_err(|_| bad("negative block count"))?;
        let size = usize::try_from(size).map_err(|_| bad("negative block size"))?;
        if records.len() as u64 + count > MAX_ITEMS {
            return Err(bad("too many records"));
        }
        let block = r.take(size)?;
        let mut br = Reader { buf: block, pos: 0 };
        for _ in 0..count {
            records.push(decode(&schema, &mut br, 0)?);
        }
        if br.remaining() != 0 {
            return Err(bad("block has trailing bytes"));
        }
        if r.take(16)? != sync {
            return Err(bad("sync marker mismatch"));
        }
    }
    Ok(Ocf {
        schema_json,
        meta,
        records,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_trips_and_rejects_damage() {
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": "long"},
            {"name": "b", "type": ["null", "string"]},
            {"name": "c", "type": {"type": "array", "items": "int"}},
            {"name": "d", "type": {"type": "record", "name": "empty", "fields": []}},
            {"name": "e", "type": {"type": "map", "values": "bytes"}},
            {"name": "f", "type": "boolean"},
            {"name": "g", "type": "double"},
        ]});
        let rec = |a: i64| {
            Value::Record(vec![
                ("a".into(), Value::Long(a)),
                (
                    "b".into(),
                    Value::Union(1, Box::new(Value::String("x".into()))),
                ),
                (
                    "c".into(),
                    Value::Array(vec![Value::Int(-1), Value::Int(300)]),
                ),
                ("d".into(), Value::Record(vec![])),
                (
                    "e".into(),
                    Value::Map(vec![("k".into(), Value::Bytes(vec![1, 2]))]),
                ),
                ("f".into(), Value::Boolean(true)),
                ("g".into(), Value::Double(1.5)),
            ])
        };
        let recs = vec![rec(i64::MIN), rec(0), rec(i64::MAX)];
        let bytes = write_ocf(&schema, &[("k", "v".into())], &recs, [7; 16]).unwrap();
        assert_eq!(&bytes[..4], b"Obj\x01");
        let ocf = read_ocf(&bytes).unwrap();
        assert_eq!(ocf.records, recs);
        assert_eq!(ocf.meta_str("k"), Some("v"));
        assert_eq!(ocf.meta_str("avro.codec"), Some("null"));
        assert_eq!(ocf.schema_json, schema);
        for cut in [3, 10, bytes.len() - 1, bytes.len() - 17] {
            assert!(read_ocf(&bytes[..cut]).is_err(), "truncated at {cut}");
        }
        let mut corrupt = bytes.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert!(read_ocf(&corrupt).is_err(), "sync mismatch");
        // Encoding refuses mismatched values.
        let s = Schema::parse(&schema).unwrap();
        assert!(encode(&s, &Value::Long(1), &mut Vec::new()).is_err());
        // Empty file (no blocks) is valid.
        assert!(
            read_ocf(&write_ocf(&schema, &[], &[], [1; 16]).unwrap())
                .unwrap()
                .records
                .is_empty()
        );
    }
}
