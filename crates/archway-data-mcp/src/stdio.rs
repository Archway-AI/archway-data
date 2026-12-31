//! Newline-delimited JSON-RPC over any `BufRead` / `Write` pair (stdin/stdout in
//! production, in-memory buffers in tests).

use std::io::{BufRead, Write};

use crate::protocol::McpServer;
use crate::{MAX_REQUEST_BYTES, McpError, McpServerConfig};

enum Frame {
    Line,
    TooLarge,
    Eof,
}

/// Read one `\n`-terminated frame into `buf` without ever buffering more than
/// [`MAX_REQUEST_BYTES`]; an oversized line is drained and reported as `TooLarge`.
fn read_frame<R: BufRead>(reader: &mut R, buf: &mut Vec<u8>) -> std::io::Result<Frame> {
    buf.clear();
    let mut overflow = false;
    let mut seen_any = false;
    loop {
        let available = match reader.fill_buf() {
            Ok(a) => a,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if available.is_empty() {
            return Ok(match (seen_any, overflow) {
                (false, _) => Frame::Eof,
                (true, true) => Frame::TooLarge,
                (true, false) => Frame::Line,
            });
        }
        seen_any = true;
        let (chunk_len, consumed, done) = match available.iter().position(|&b| b == b'\n') {
            Some(i) => (i, i + 1, true),
            None => (available.len(), available.len(), false),
        };
        if !overflow {
            if buf.len() + chunk_len > MAX_REQUEST_BYTES {
                overflow = true;
                buf.clear();
            } else {
                buf.extend_from_slice(&available[..chunk_len]);
            }
        }
        reader.consume(consumed);
        if done {
            return Ok(if overflow {
                Frame::TooLarge
            } else {
                Frame::Line
            });
        }
    }
}

fn write_line<W: Write>(writer: &mut W, line: &str) -> Result<(), McpError> {
    writer
        .write_all(line.as_bytes())
        .and_then(|()| writer.write_all(b"\n"))
        .and_then(|()| writer.flush())
        .map_err(|e| McpError::io("cannot write MCP response", e))
}

/// Serve newline-delimited JSON-RPC until `reader` reaches EOF.
pub fn serve_stdio<R: BufRead, W: Write>(
    config: McpServerConfig,
    mut reader: R,
    mut writer: W,
) -> Result<(), McpError> {
    let server = McpServer::new(config)?;
    let mut buf = Vec::new();
    loop {
        match read_frame(&mut reader, &mut buf)
            .map_err(|e| McpError::io("cannot read MCP request", e))?
        {
            Frame::Eof => return Ok(()),
            Frame::TooLarge => write_line(&mut writer, &McpServer::too_large().to_string())?,
            Frame::Line => {
                if buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                if buf.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                if let Some(response) = server.handle_frame(&buf) {
                    write_line(&mut writer, &response)?;
                }
            }
        }
    }
}

/// Serve on the process's stdin/stdout.
pub fn run_stdio(config: McpServerConfig) -> Result<(), McpError> {
    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    serve_stdio(config, stdin.lock(), stdout.lock())
}
