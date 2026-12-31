//! Bounded NDJSON framing for `archway.worker-rpc/1`.

use tokio::io::{AsyncBufRead, AsyncBufReadExt};

/// Maximum size of one RPC frame (request or response), newline included.
pub const MAX_RPC_LINE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum LineError {
    /// The stream closed before a complete line.
    Eof,
    /// The line exceeded the cap; the stream is now unusable.
    TooLong,
    Io(String),
}

/// Read one `\n`-terminated line of at most `max` bytes (terminator excluded from the
/// result). Never buffers more than `max + 1` bytes.
pub async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max: usize,
) -> Result<Vec<u8>, LineError> {
    let mut line = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .await
            .map_err(|e| LineError::Io(e.to_string()))?;
        if available.is_empty() {
            return Err(LineError::Eof);
        }
        if let Some(pos) = available.iter().position(|b| *b == b'\n') {
            if line.len() + pos > max {
                return Err(LineError::TooLong);
            }
            line.extend_from_slice(&available[..pos]);
            reader.consume(pos + 1);
            return Ok(line);
        }
        let n = available.len();
        if line.len() + n > max {
            return Err(LineError::TooLong);
        }
        line.extend_from_slice(available);
        reader.consume(n);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    #[tokio::test]
    async fn bounded_line_reader_enforces_cap() {
        let data: &[u8] = b"{\"a\":1}\nsecond\n";
        let mut r = BufReader::new(data);
        assert_eq!(read_bounded_line(&mut r, 64).await.unwrap(), b"{\"a\":1}");
        assert_eq!(read_bounded_line(&mut r, 64).await.unwrap(), b"second");
        assert_eq!(read_bounded_line(&mut r, 64).await, Err(LineError::Eof));

        let long = [b'x'; 100];
        let mut r = BufReader::with_capacity(8, &long[..]);
        assert_eq!(read_bounded_line(&mut r, 50).await, Err(LineError::TooLong));

        let mut r = BufReader::new(&b"partial"[..]);
        assert_eq!(read_bounded_line(&mut r, 50).await, Err(LineError::Eof));
    }
}
