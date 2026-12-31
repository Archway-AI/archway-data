//! Child-process helpers: bounded output capture and process-group termination.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Child;
use tokio::task::JoinHandle;

/// Keeps the last `cap` bytes written to it.
#[derive(Debug)]
pub(crate) struct TailBuffer {
    buf: VecDeque<u8>,
    cap: usize,
    pub(crate) truncated: bool,
}

impl TailBuffer {
    pub(crate) fn new(cap: usize) -> Self {
        TailBuffer {
            buf: VecDeque::new(),
            cap,
            truncated: false,
        }
    }

    pub(crate) fn push(&mut self, data: &[u8]) {
        let data = if data.len() > self.cap {
            self.truncated = true;
            &data[data.len() - self.cap..]
        } else {
            data
        };
        let overflow = (self.buf.len() + data.len()).saturating_sub(self.cap);
        if overflow > 0 {
            self.truncated = true;
            self.buf.drain(..overflow);
        }
        self.buf.extend(data);
    }

    pub(crate) fn clear(&mut self) {
        self.buf.clear();
        self.truncated = false;
    }

    pub(crate) fn text(&self) -> String {
        let (a, b) = self.buf.as_slices();
        let mut bytes = Vec::with_capacity(a.len() + b.len());
        bytes.extend_from_slice(a);
        bytes.extend_from_slice(b);
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

pub(crate) type SharedTail = Arc<Mutex<TailBuffer>>;

pub(crate) fn shared_tail(cap: usize) -> SharedTail {
    Arc::new(Mutex::new(TailBuffer::new(cap)))
}

pub(crate) fn tail_text(tail: &SharedTail) -> String {
    tail.lock().map(|t| t.text()).unwrap_or_default()
}

/// The last `n` characters of `s` (char-boundary safe).
pub(crate) fn last_chars(s: &str, n: usize) -> &str {
    match s.char_indices().rev().nth(n.saturating_sub(1)) {
        Some((i, _)) if n > 0 => &s[i..],
        _ if n == 0 => "",
        _ => s,
    }
}

/// Continuously drain `reader` into `tail` so the child never blocks on a full pipe.
pub(crate) fn spawn_drain<R: AsyncRead + Unpin + Send + 'static>(
    mut reader: R,
    tail: SharedTail,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut chunk = vec![0u8; 16 * 1024];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if let Ok(mut t) = tail.lock() {
                        t.push(&chunk[..n]);
                    }
                }
            }
        }
    })
}

/// SIGKILL the child's whole process group (children are spawned as group leaders),
/// then the child itself, and reap it.
pub(crate) async fn kill_and_reap(child: &mut Child) {
    if let Some(pid) = child
        .id()
        .and_then(|p| i32::try_from(p).ok())
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
    }
    let _ = child.start_kill();
    let _ = child.wait().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_buffer_keeps_last_bytes() {
        let mut t = TailBuffer::new(5);
        t.push(b"abc");
        assert_eq!(t.text(), "abc");
        assert!(!t.truncated);
        t.push(b"defg");
        assert_eq!(t.text(), "cdefg");
        assert!(t.truncated);
        t.push(b"0123456789");
        assert_eq!(t.text(), "56789");
        assert_eq!(last_chars("héllo", 3), "llo");
        assert_eq!(last_chars("héllo", 4), "éllo");
        assert_eq!(last_chars("hé", 10), "hé");
        assert_eq!(last_chars("hé", 0), "");
    }
}
