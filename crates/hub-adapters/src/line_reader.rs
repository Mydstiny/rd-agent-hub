use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

/// Maximum line length for line-delimited JSON protocols (32 MiB, 04-adapters.md section 1).
pub const MAX_LINE_BYTES: usize = 32 * 1024 * 1024;
/// Maximum retained bytes for lossy stderr lines before discarding remaining bytes up to `\n`.
pub const MAX_LOSSY_LINE_BYTES: usize = 64 * 1024;

#[derive(Debug, Error)]
pub enum LineReadError {
    #[error("line exceeded maximum size of {max} bytes")]
    LineTooLong { max: usize },
    #[error("invalid utf-8 in line: {0}")]
    InvalidUtf8(#[from] std::string::FromUtf8Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Strictly splits ONLY on ASCII `\n` (0x0A), never on Unicode U+2028 or U+2029,
/// with a hard upper bound on line size.
pub struct LineReader<R> {
    inner: BufReader<R>,
    max_bytes: usize,
    buf: Vec<u8>,
}

impl<R: AsyncRead + Unpin> LineReader<R> {
    pub fn new(reader: R) -> Self {
        Self::with_max_bytes(reader, MAX_LINE_BYTES)
    }

    pub fn with_max_bytes(reader: R, max_bytes: usize) -> Self {
        Self {
            inner: BufReader::with_capacity(64 * 1024, reader),
            max_bytes,
            buf: Vec::with_capacity(4096),
        }
    }

    /// Reads the next `\n`-terminated line (stripping trailing `\n` and optional `\r`).
    /// Returns `Ok(None)` on clean EOF with no trailing bytes.
    pub async fn next_line(&mut self) -> Result<Option<String>, LineReadError> {
        self.buf.clear();
        loop {
            let chunk = self.inner.fill_buf().await?;
            if chunk.is_empty() {
                if self.buf.is_empty() {
                    return Ok(None);
                }
                break;
            }
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                if self.buf.len() + pos > self.max_bytes {
                    return Err(LineReadError::LineTooLong {
                        max: self.max_bytes,
                    });
                }
                self.buf.extend_from_slice(&chunk[..pos]);
                self.inner.consume(pos + 1);
                break;
            } else {
                let len = chunk.len();
                if self.buf.len() + len > self.max_bytes {
                    return Err(LineReadError::LineTooLong {
                        max: self.max_bytes,
                    });
                }
                self.buf.extend_from_slice(chunk);
                self.inner.consume(len);
            }
        }
        if self.buf.last() == Some(&b'\r') {
            self.buf.pop();
        }
        let s = String::from_utf8(std::mem::take(&mut self.buf))?;
        Ok(Some(s))
    }

    /// Reads the next `\n`-terminated line lossily for draining stderr pipes:
    /// - Never aborts on invalid UTF-8 (replaces invalid sequences with U+FFFD).
    /// - Never aborts on over-long lines (retains up to `min(max_bytes, MAX_LOSSY_LINE_BYTES)` and drains to `\n`).
    pub async fn next_line_lossy(&mut self) -> Result<Option<String>, std::io::Error> {
        let cap = self.max_bytes.min(MAX_LOSSY_LINE_BYTES);
        self.buf.clear();
        let mut saw_any = false;
        loop {
            let chunk = self.inner.fill_buf().await?;
            if chunk.is_empty() {
                if !saw_any {
                    return Ok(None);
                }
                break;
            }
            saw_any = true;
            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                let take = cap.saturating_sub(self.buf.len()).min(pos);
                if take > 0 {
                    self.buf.extend_from_slice(&chunk[..take]);
                }
                self.inner.consume(pos + 1);
                break;
            } else {
                let len = chunk.len();
                let take = cap.saturating_sub(self.buf.len()).min(len);
                if take > 0 {
                    self.buf.extend_from_slice(&chunk[..take]);
                }
                self.inner.consume(len);
            }
        }
        if self.buf.last() == Some(&b'\r') {
            self.buf.pop();
        }
        let s = String::from_utf8_lossy(&self.buf).into_owned();
        self.buf.clear();
        Ok(Some(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn preserves_unicode_line_separators_and_strips_crlf() {
        let input = "first\u{2028}still-first\u{2029}end\r\nsecond\n";
        let mut reader = LineReader::new(input.as_bytes());
        let l1 = reader.next_line().await.unwrap().unwrap();
        assert_eq!(l1, "first\u{2028}still-first\u{2029}end");
        let l2 = reader.next_line().await.unwrap().unwrap();
        assert_eq!(l2, "second");
        assert!(reader.next_line().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn enforces_max_line_size() {
        let input = b"0123456789abcdef\n";
        let mut reader = LineReader::with_max_bytes(&input[..], 8);
        let err = reader.next_line().await.unwrap_err();
        assert!(matches!(err, LineReadError::LineTooLong { max: 8 }));
    }

    #[tokio::test]
    async fn lossy_drains_invalid_utf8_and_oversized_lines_without_aborting() {
        let input = b"bad-\xff\xfe-utf8\n0123456789abcdef\nafter\n";
        let mut reader = LineReader::with_max_bytes(&input[..], 8);
        let l1 = reader.next_line_lossy().await.unwrap().unwrap();
        assert!(l1.starts_with("bad-"));
        assert!(l1.contains('\u{FFFD}'));
        let l2 = reader.next_line_lossy().await.unwrap().unwrap();
        assert_eq!(l2, "01234567");
        let l3 = reader.next_line_lossy().await.unwrap().unwrap();
        assert_eq!(l3, "after");
        assert!(reader.next_line_lossy().await.unwrap().is_none());
    }
}
