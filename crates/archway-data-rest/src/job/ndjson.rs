//! Parented and counted exports spool the full byte-bounded download before applying
//! `max_records` to roots. A child of an early root can appear on the last line.

use std::{
    collections::HashMap,
    fs::File,
    io::{BufWriter, Write},
    os::unix::fs::FileExt,
};

use serde_json::Value;

use crate::{
    ChildTableSpec,
    RestError::Response,
    RestStreamSpec, Result,
    http::{Download, decode_json},
    page::Reply,
    spec::field,
};

const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
const BATCH_SIZE: usize = 1_000;
const MAX_DEPTH: usize = 128;

// Charge each record for its metadata, parent slot, ID map entry and tree links.
// Encoded record and parent ID strings are charged separately.
const RECORD_INDEX_BYTES: usize = 160;
const MAX_BATCH_WEIGHT: usize = 128 * 1024 * 1024;

struct Record<'a> {
    offset: u64,
    len: usize,
    path: Option<&'a str>,
    weight: usize,
    children: Vec<usize>,
}

pub(super) struct Spool<'a> {
    parent_key: Option<&'a str>,
    tables: &'a [ChildTableSpec],
    file: BufWriter<File>,
    offset: u64,
    lines_left: usize,
    index_bytes_left: usize,
    // JSON spelling distinguishes numeric IDs from strings containing the same digits.
    // A repeated leaf ID is harmless until another record names it as its parent.
    ids: HashMap<String, Option<usize>>,
    parents: Vec<Option<String>>,
    records: Vec<Record<'a>>,
}

impl<'a> Spool<'a> {
    fn new(
        parent_key: Option<&'a str>,
        tables: &'a [ChildTableSpec],
        max_bytes: usize,
    ) -> Result<Self> {
        Ok(Self {
            parent_key,
            tables,
            file: BufWriter::new(tempfile::tempfile()?),
            offset: 0,
            lines_left: (max_bytes / 64).clamp(1_000_000, 16_000_000),
            // Four index bytes per download byte leave room for compact Shopify IDs.
            // Keep a 1 MiB allowance for small downloads and a 1 GiB absolute ceiling.
            index_bytes_left: max_bytes.saturating_mul(4).clamp(1 << 20, 1 << 30),
            ids: HashMap::new(),
            parents: Vec::new(),
            records: Vec::new(),
        })
    }

    fn push(&mut self, line: &[u8]) -> Result<()> {
        self.lines_left = self
            .lines_left
            .checked_sub(1)
            .ok_or(Response("NDJSON line count limit exceeded"))?;
        if line.trim_ascii().is_empty() {
            return Ok(());
        }
        let mut row = decode_json(line)?;
        if !row.is_object() {
            return Err(Response("expected record objects"));
        }
        let parent = self
            .parent_key
            .and_then(|key| field(&row, key, true))
            .map(|value| id(value).ok_or(Response("invalid NDJSON parent ID")))
            .transpose()?;
        let path = if parent.is_some() {
            route(self.tables, &row)
        } else {
            for table in self.tables {
                array(&mut row, &table.array_path)?;
            }
            None
        };

        let record_id = self.parent_key.and_then(|_| row.get("id")).and_then(id);
        let index_bytes = RECORD_INDEX_BYTES
            + parent.as_ref().map_or(0, String::len)
            + record_id.as_ref().map_or(0, String::len);
        self.index_bytes_left = self
            .index_bytes_left
            .checked_sub(index_bytes)
            .ok_or(Response("NDJSON record index exceeds byte limit"))?;
        if let Some(id) = record_id {
            self.ids
                .entry(id)
                .and_modify(|target| *target = None)
                .or_insert(Some(self.records.len()));
        }
        self.file.write_all(line)?;
        self.parents.push(parent);
        // Charge scalar payloads, decoded containers and the extra path created
        // in a parent for this child. This also bounds a single very wide tree.
        let path_weight = path.map_or(0, |p| p.len() + p.split('.').count() * NODE_WEIGHT);
        self.records.push(Record {
            offset: self.offset,
            len: line.len(),
            path,
            weight: line.len() + node_weight(&row) + path_weight,
            children: vec![],
        });
        self.offset += line.len() as u64;
        Ok(())
    }

    pub(super) async fn emit(
        mut self,
        max_records: Option<u64>,
        reply: &mut Reply,
        mut emit: impl AsyncFnMut(Vec<Value>) -> Result<()>,
        mut enrich: impl AsyncFnMut(&mut Value, usize) -> Result<usize>,
    ) -> Result<()> {
        let mut roots = Vec::new();
        for (index, parent) in self.parents.into_iter().enumerate() {
            if let Some(id) = parent {
                let target = self
                    .ids
                    .get(&id)
                    .ok_or(Response("unknown NDJSON parent"))?
                    .ok_or(Response("ambiguous NDJSON parent"))?;
                self.records[target].children.push(index);
            } else {
                roots.push((index, 0));
            }
        }
        drop(self.ids);
        // Each non-root has one resolved parent. Anything unreachable from the
        // roots belongs to a cycle or hangs from one. Check even truncated roots.
        let mut visited = 0;
        for (index, weight) in &mut roots {
            *weight = validate_tree(&self.records, *index, 1, &mut visited)?;
        }
        if visited != self.records.len() {
            return Err(Response("cycle in NDJSON parents"));
        }

        let file = self.file.into_inner().map_err(|err| err.into_error())?;
        let mut buffer = Vec::new();
        let mut batch_weight = 0;
        let limit = max_records.unwrap_or(u64::MAX);
        reply.truncated = roots.len() as u64 > limit;
        for (index, weight) in roots
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
        {
            if reply.records.len() == BATCH_SIZE || batch_weight + weight > MAX_BATCH_WEIGHT {
                emit(std::mem::take(&mut reply.records)).await?;
                batch_weight = 0;
            }
            let mut root = assemble(&self.records, index, &file, &mut buffer, self.tables)?;
            let added = enrich(&mut root, MAX_BATCH_WEIGHT - weight).await?;
            if batch_weight + weight + added > MAX_BATCH_WEIGHT {
                emit(std::mem::take(&mut reply.records)).await?;
                batch_weight = 0;
            }
            reply.records.push(root);
            batch_weight += weight + added;
        }
        Ok(())
    }
}

fn id(value: &Value) -> Option<String> {
    (value.is_string() || value.is_number()).then(|| value.to_string())
}

// Cover a Value, map entry, allocator overhead and spare container capacity.
// String contents are charged separately via the line length.
const NODE_WEIGHT: usize = 4 * size_of::<(String, Value, usize)>();

pub(super) fn node_weight(row: &Value) -> usize {
    NODE_WEIGHT
        + match row {
            Value::Array(array) => array.iter().map(node_weight).sum(),
            Value::Object(map) => map
                .iter()
                .map(|(key, value)| key.len() + node_weight(value))
                .sum(),
            _ => 0usize,
        }
}

fn validate_tree(
    records: &[Record],
    index: usize,
    depth: usize,
    visited: &mut usize,
) -> Result<usize> {
    if depth > MAX_DEPTH {
        return Err(Response("NDJSON nesting limit exceeded"));
    }
    *visited += 1;
    let record = &records[index];
    let mut weight = record.weight;
    for &child in &record.children {
        let path = records[child]
            .path
            .ok_or(Response("expected one matching NDJSON child table"))?;
        weight += validate_tree(records, child, depth + 1 + path.split('.').count(), visited)?;
        if weight > MAX_BATCH_WEIGHT {
            break;
        }
    }
    if weight > MAX_BATCH_WEIGHT {
        return Err(Response("NDJSON root exceeds memory limit"));
    }
    Ok(weight)
}

fn assemble(
    records: &[Record],
    index: usize,
    file: &File,
    buffer: &mut Vec<u8>,
    root_tables: &[ChildTableSpec],
) -> Result<Value> {
    let record = &records[index];
    buffer.resize(record.len, 0);
    file.read_exact_at(buffer, record.offset)?;
    let mut row = decode_json(buffer)?;
    for table in root_tables {
        array(&mut row, &table.array_path)?;
    }
    for &child in &record.children {
        let path = records[child]
            .path
            .ok_or(Response("expected one matching NDJSON child table"))?;
        let value = assemble(records, child, file, buffer, &[])?;
        array(&mut row, path)?.push(value);
    }
    Ok(row)
}

fn route<'a>(tables: &'a [ChildTableSpec], row: &Value) -> Option<&'a str> {
    let mut matches = tables.iter().filter(|table| {
        let prefix = table.ndjson_id_prefix.as_deref();
        let kind = table.ndjson_type_field.as_deref();
        (tables.len() == 1 || prefix.is_some() || kind.is_some())
            && prefix.is_none_or(|p| {
                row.get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id.starts_with(p))
            })
            && kind.is_none_or(|key| {
                field(row, key, true).and_then(Value::as_str) == table.ndjson_type_value.as_deref()
            })
    });
    match (matches.next(), matches.next()) {
        (Some(table), None) => Some(&table.array_path),
        _ => None,
    }
}

fn array<'a>(mut value: &'a mut Value, path: &str) -> Result<&'a mut Vec<Value>> {
    let invalid = || Response("invalid NDJSON child path");
    if path.split('.').count() > MAX_DEPTH {
        return Err(invalid());
    }
    let mut parts = path.split('.').peekable();
    while let Some(key) = parts.next() {
        let entry = value.as_object_mut().ok_or_else(invalid)?.entry(key);
        value = if parts.peek().is_none() {
            entry.or_insert_with(|| Value::Array(vec![]))
        } else {
            entry.or_insert_with(|| Value::Object(Default::default()))
        };
    }
    value.as_array_mut().ok_or_else(invalid)
}

pub(super) async fn read<'a>(
    mut download: Download,
    stream: &'a RestStreamSpec,
    counts: super::Counts,
    mut emit: impl AsyncFnMut(Vec<Value>) -> Result<()>,
) -> Result<(Reply, Option<Spool<'a>>)> {
    let parent = stream
        .async_job
        .as_ref()
        .and_then(|job| job.ndjson_parent_id_field.as_deref());
    // Counts must be checked before the first batch can reach a checkpoint.
    let mut spool = match parent {
        Some(key) => Some(Spool::new(
            Some(key),
            &stream.child_tables,
            download.remaining_bytes(),
        )?),
        None if counts != super::Counts::default() => {
            Some(Spool::new(None, &[], download.remaining_bytes())?)
        }
        None => None,
    };
    let mut reply = Reply::extract(Default::default(), Value::Array(vec![]), "", true)?;
    let mut line = Vec::new();
    let mut emitted = 0u64;
    loop {
        // Replaying a download after handing rows to the loader would duplicate them.
        let chunk = match download.chunk().await {
            Err(crate::RestError::Transport) if emitted > 0 => {
                return Err(Response("interrupted NDJSON download"));
            }
            chunk => chunk?,
        };
        // A final unterminated line follows the same limits and batching rules.
        let bytes = chunk.as_deref().unwrap_or(b"\n");
        let mut parts = bytes.split_inclusive(|b| *b == b'\n');
        while let Some(part) = parts.next() {
            let bytes = part.strip_suffix(b"\n").unwrap_or(part);
            if bytes.len() > MAX_LINE_BYTES - line.len() {
                return Err(Response("NDJSON line exceeds byte limit"));
            }
            line.extend_from_slice(bytes);
            if part.ends_with(b"\n") {
                if let Some(spool) = &mut spool {
                    if chunk.is_some() || !line.is_empty() {
                        spool.push(&line)?;
                    }
                } else if !line.trim_ascii().is_empty() {
                    let row = decode_json(&line)?;
                    if !row.is_object() {
                        return Err(Response("expected record objects"));
                    }
                    reply.records.push(row);
                    let count = emitted + reply.records.len() as u64;
                    if stream.max_records == Some(count) {
                        reply.truncated =
                            parts.next().is_some() || (chunk.is_some() && !download.at_known_end());
                        return Ok((reply, None));
                    }
                    if reply.records.len() == BATCH_SIZE {
                        emit(std::mem::take(&mut reply.records)).await?;
                        emitted = count;
                    }
                }
                line.clear();
            }
        }
        if chunk.is_none() {
            break;
        }
    }
    if let Some(spool) = &spool {
        let roots = spool.parents.iter().filter(|p| p.is_none()).count();
        counts.verify(spool.records.len() as u64, roots as u64)?;
    }
    Ok((reply, spool))
}
