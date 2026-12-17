//! Input/output previews: the first bytes of a payload as display text.

use super::{MAX_PREVIEW_BYTES, Preview};
use serde_json::Value;
use std::io::{self, Write};

/// Preview of one payload.
///
/// A JSON string value is shown as the string itself; anything else as
/// compact JSON (`serde_json::to_string`). The text is cut to at most
/// [`MAX_PREVIEW_BYTES`] bytes at a UTF-8 char boundary, and `truncated`
/// says whether it was cut. `None` when the payload is null or absent.
///
/// Serialization stops shortly after the limit, so a payload of any size
/// costs at most a few hundred bytes of output.
pub fn make_preview(value: Option<&Value>) -> Option<Preview> {
    match value? {
        Value::Null => None,
        Value::String(text) => Some(cut(text)),
        other => Some(compact_json_preview(other)),
    }
}

/// Cuts `text` to the preview limit at a char boundary.
fn cut(text: &str) -> Preview {
    if text.len() <= MAX_PREVIEW_BYTES {
        return Preview {
            text: text.to_string(),
            truncated: false,
        };
    }
    let end = text.floor_char_boundary(MAX_PREVIEW_BYTES);
    Preview {
        text: text[..end].to_string(),
        truncated: true,
    }
}

/// Serializes a value as compact JSON into a buffer that refuses to grow
/// past the limit plus one character, then cuts it.
fn compact_json_preview(value: &Value) -> Preview {
    let mut writer = BoundedWriter {
        bytes: Vec::with_capacity(MAX_PREVIEW_BYTES + BOUNDED_SLACK),
    };
    // An error here only means the writer is full; what it holds is the
    // start of the serialization, which is all a preview needs.
    let _ = serde_json::to_writer(&mut writer, value);
    let text = String::from_utf8_lossy(&writer.bytes);
    cut(&text)
}

/// Bytes kept past the limit, so the cut can tell a full-length preview from
/// a longer one and still find a char boundary (a UTF-8 char is at most four
/// bytes).
const BOUNDED_SLACK: usize = 8;

/// A writer that accepts bytes until it holds the limit plus the slack.
struct BoundedWriter {
    bytes: Vec<u8>,
}

impl Write for BoundedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let room = (MAX_PREVIEW_BYTES + BOUNDED_SLACK).saturating_sub(self.bytes.len());
        if room == 0 {
            return Err(io::Error::other("preview limit reached"));
        }
        let taken = buf.len().min(room);
        self.bytes.extend_from_slice(&buf[..taken]);
        Ok(taken)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
