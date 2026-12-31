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

// A depth-first export only needs the open ancestors. Close each child into
// its parent's array as soon as the next sibling or root arrives.
struct Roots<'a> {
    parent_id: Option<&'a str>,
    tables: &'a [ChildTableSpec],
    stack: Vec<(&'a str, Value)>,
}

impl<'a> Roots<'a> {
    fn push(&mut self, mut row: Value) -> Result<Option<Value>> {
        if !row.is_object() {
            return Err(Response("expected record objects"));
        }
        let Some(key) = self.parent_id else {
            return Ok(Some(row));
        };
        let Some(parent) = field(&row, key, true) else {
            let root = self.finish()?;
            for table in self.tables {
                array(&mut row, &table.array_path)?;
            }
            self.stack.push(("", row));
            return Ok(root);
        };
        if !parent.is_string() && !parent.is_number() {
            return Err(Response("invalid NDJSON parent ID"));
        }
        while let Some((_, last)) = self.stack.last() {
            if last.get("id") == Some(parent) {
                let path = route(self.tables, &row)?;
                let depth: usize = self
                    .stack
                    .iter()
                    .map(|(path, _)| path.split('.').count() + 1)
                    .sum();
                if depth + path.split('.').count() > MAX_DEPTH {
                    return Err(Response("NDJSON nesting limit exceeded"));
                }
                self.stack.push((path, row));
                return Ok(None);
            }
            self.close_child()?;
        }
        Err(Response("unknown NDJSON parent"))
    }

    fn close_child(&mut self) -> Result<()> {
        let missing = || Response("unknown NDJSON parent");
        let (path, row) = self.stack.pop().ok_or_else(missing)?;
        let (_, parent) = self.stack.last_mut().ok_or_else(missing)?;
        array(parent, path)?.push(row);
        Ok(())
    }

    fn finish(&mut self) -> Result<Option<Value>> {
        while self.stack.len() > 1 {
            self.close_child()?;
        }
        Ok(self.stack.pop().map(|(_, root)| root))
    }
}

fn route<'a>(tables: &'a [ChildTableSpec], row: &Value) -> Result<&'a str> {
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
        (Some(table), None) => Ok(&table.array_path),
        _ => Err(Response("expected one matching NDJSON child table")),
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

pub(super) async fn read(
    mut download: Download,
    stream: &RestStreamSpec,
    parent_id: Option<&str>,
    mut emit: impl AsyncFnMut(Vec<Value>) -> Result<()>,
) -> Result<Reply> {
    let mut roots = Roots {
        parent_id,
        tables: &stream.child_tables,
        stack: Vec::new(),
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
                if !line.trim_ascii().is_empty()
                    && let Some(root) = roots.push(decode_json(&line)?)?
                {
                    reply.records.push(root);
                    let count = emitted + reply.records.len() as u64;
                    if stream.max_records == Some(count) {
                        // A nested export needs the next root to close the previous one.
                        reply.truncated = !roots.stack.is_empty()
                            || parts.next().is_some()
                            || (chunk.is_some() && !download.at_known_end());
                        return Ok(reply);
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
    if let Some(root) = roots.finish()? {
        reply.records.push(root);
    }
    Ok(reply)
}
