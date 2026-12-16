//! Tool results as the app sees them: bounded text plus image references (B15).
//!
//! MCP / computer-use / browser tools return content parts (`text`, `image`, `resource`, ...).
//! Turning the whole result into one JSON string hid screenshots inside megabytes of base64 and
//! left `images` empty. Here text parts are joined and capped, and every image part becomes a
//! [`BlobRef`] whose `id` is the SHA-256 of the decoded bytes — the same id scheme the Hub's blob
//! store uses — with the bytes parked in a small in-process spool until the Hub persists them
//! ([`take_spooled_tool_image`]).

use base64::Engine as _;
use hub_proto::{BlobRef, ToolOutput};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock, RwLock};

/// Text kept per tool result; the rest stays in the engine's own record.
pub const TOOL_OUTPUT_MAX_BYTES: usize = 16 * 1024;
/// Largest single image kept (matches the Hub's image upload ceiling).
pub const TOOL_IMAGE_MAX_BYTES: usize = hub_proto::MAX_IMAGE_UPLOAD_BYTES;
/// Images kept per tool result.
pub const TOOL_IMAGES_PER_RESULT: usize = 8;
const SPOOL_MAX_IMAGES: usize = 64;
const SPOOL_MAX_BYTES: usize = 48 * 1024 * 1024;

/// A tool result split into what the timeline shows.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SplitToolResult {
    pub output: Option<ToolOutput>,
    pub images: Option<Vec<BlobRef>>,
    /// The result itself says it failed (`isError` / `is_error`).
    pub is_error: bool,
}

/// Trims and caps `text` at [`TOOL_OUTPUT_MAX_BYTES`] on a char boundary; `None` when empty.
pub fn bounded_tool_output(text: &str) -> Option<ToolOutput> {
    let text = text.trim_end();
    if text.trim().is_empty() {
        return None;
    }
    let truncated = text.len() > TOOL_OUTPUT_MAX_BYTES;
    let mut end = text.len().min(TOOL_OUTPUT_MAX_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    Some(ToolOutput {
        text: text[..end].to_string(),
        truncated,
        blob: None,
    })
}

/// Splits any tool-result shape the engines write:
/// - a plain string;
/// - an array of content parts: MCP `{type:"text"|"image"|"resource"|"resource_link"}`,
///   Anthropic `{type:"image", source:{type:"base64", media_type, data}}`,
///   OpenAI `{type:"input_text"|"output_text"}` / `{type:"input_image", image_url:"data:..."}`;
/// - an MCP `CallToolResult` object `{content, structuredContent, isError}`;
/// - anything else, kept as compact JSON text (capped).
pub fn split_tool_result(value: &Value) -> SplitToolResult {
    let mut acc = Accumulator::default();
    acc.visit(value, 0);
    acc.finish()
}

#[derive(Default)]
struct Accumulator {
    texts: Vec<String>,
    text_bytes: usize,
    over: bool,
    images: Vec<BlobRef>,
    is_error: bool,
}

impl Accumulator {
    fn push_text(&mut self, s: &str) {
        if s.trim().is_empty() {
            return;
        }
        if self.text_bytes > TOOL_OUTPUT_MAX_BYTES {
            self.over = true;
            return;
        }
        self.text_bytes += s.len() + 1;
        self.texts.push(s.to_string());
    }

    fn push_image(&mut self, mime: &str, b64: &str) {
        if self.images.len() >= TOOL_IMAGES_PER_RESULT {
            self.push_text(&format!("[image omitted: {mime}]"));
            return;
        }
        match spool_base64_image(mime, b64) {
            Some(blob) => {
                if !self.images.iter().any(|b| b.id == blob.id) {
                    self.images.push(blob);
                }
            }
            None => self.push_text(&format!("[image omitted: {mime}]")),
        }
    }

    fn visit(&mut self, v: &Value, depth: u8) {
        if depth > 4 {
            self.push_text(&v.to_string());
            return;
        }
        match v {
            Value::Null => {}
            Value::String(s) => self.push_text(s),
            Value::Array(parts) => {
                for p in parts {
                    self.visit_part(p, depth + 1);
                }
            }
            Value::Object(obj) => {
                if obj.get("isError").and_then(Value::as_bool) == Some(true)
                    || obj.get("is_error").and_then(Value::as_bool) == Some(true)
                {
                    self.is_error = true;
                }
                if let Some(content) = obj.get("content")
                    && (content.is_array() || content.is_string())
                {
                    let before = self.texts.len() + self.images.len();
                    self.visit(content, depth + 1);
                    // Structured output only when the content parts carried nothing.
                    if self.texts.len() + self.images.len() == before
                        && let Some(sc) = obj.get("structuredContent").filter(|s| !s.is_null())
                    {
                        self.push_text(&compact_json(sc));
                    }
                } else if obj.contains_key("type") {
                    self.visit_part(v, depth + 1);
                } else {
                    self.push_text(&compact_json(v));
                }
            }
            other => self.push_text(&other.to_string()),
        }
    }

    fn visit_part(&mut self, p: &Value, depth: u8) {
        let Some(obj) = p.as_object() else {
            self.visit(p, depth);
            return;
        };
        let ty = obj.get("type").and_then(Value::as_str).unwrap_or("");
        match ty {
            "text" | "input_text" | "output_text" => {
                if let Some(t) = obj.get("text").and_then(Value::as_str) {
                    self.push_text(t);
                }
            }
            "image" => {
                // MCP: {data, mimeType}; Anthropic: {source:{type:"base64", media_type, data}}.
                let (mime, data) = match obj.get("source") {
                    Some(src) => (
                        src.get("media_type").and_then(Value::as_str),
                        src.get("data").and_then(Value::as_str),
                    ),
                    None => (
                        obj.get("mimeType").and_then(Value::as_str),
                        obj.get("data").and_then(Value::as_str),
                    ),
                };
                match (mime, data) {
                    (Some(m), Some(d)) => self.push_image(m, d),
                    _ => self.push_text("[image]"),
                }
            }
            "input_image" => {
                let url = obj
                    .get("image_url")
                    .and_then(|u| u.as_str().or_else(|| u.get("url").and_then(Value::as_str)))
                    .unwrap_or("");
                match parse_data_url(url) {
                    Some((mime, data)) => self.push_image(mime, data),
                    None if !url.is_empty() && !url.starts_with("data:") => {
                        self.push_text(&format!("[image {url}]"))
                    }
                    None => self.push_text("[image]"),
                }
            }
            "resource" => {
                let res = obj.get("resource").unwrap_or(p);
                let mime = res.get("mimeType").and_then(Value::as_str).unwrap_or("");
                let uri = res.get("uri").and_then(Value::as_str).unwrap_or("");
                if let Some(t) = res.get("text").and_then(Value::as_str) {
                    self.push_text(t);
                } else if let Some(b) = res.get("blob").and_then(Value::as_str)
                    && mime.starts_with("image/")
                {
                    self.push_image(mime, b);
                } else {
                    self.push_text(&format!("[resource {uri}]"));
                }
            }
            "resource_link" => {
                let uri = obj.get("uri").and_then(Value::as_str).unwrap_or("");
                let name = obj.get("name").and_then(Value::as_str).unwrap_or(uri);
                self.push_text(&format!("[{name}]({uri})"));
            }
            "tool_result" => {
                if obj.get("is_error").and_then(Value::as_bool) == Some(true) {
                    self.is_error = true;
                }
                if let Some(c) = obj.get("content") {
                    self.visit(c, depth + 1);
                }
            }
            _ => self.push_text(&compact_json(p)),
        }
    }

    fn finish(self) -> SplitToolResult {
        let joined = self.texts.join("\n");
        let mut output = bounded_tool_output(&joined);
        if self.over
            && let Some(o) = output.as_mut()
        {
            o.truncated = true;
        }
        SplitToolResult {
            output,
            images: (!self.images.is_empty()).then_some(self.images),
            is_error: self.is_error,
        }
    }
}

fn compact_json(v: &Value) -> String {
    // Cap before serialising whole: a huge structured payload is still only a preview.
    let s = v.to_string();
    if s.len() <= TOOL_OUTPUT_MAX_BYTES * 2 {
        return s;
    }
    let mut end = TOOL_OUTPUT_MAX_BYTES * 2;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

fn parse_data_url(url: &str) -> Option<(&str, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let mime = meta.strip_suffix(";base64")?;
    Some((mime, data))
}

fn base_mime(mime: &str) -> String {
    mime.split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
}

/// Image types the Hub's blob store accepts.
fn is_storable_image(mime: &str) -> bool {
    matches!(
        base_mime(mime).as_str(),
        "image/png" | "image/jpeg" | "image/webp"
    )
}

/// Decodes, sizes and spools one base64 image. `None` for unsupported types, bad base64 or
/// images over [`TOOL_IMAGE_MAX_BYTES`].
pub fn spool_base64_image(mime: &str, b64: &str) -> Option<BlobRef> {
    if !is_storable_image(mime) {
        return None;
    }
    // Cheap pre-check before decoding: base64 is 4/3 of the payload.
    if b64.len() / 4 * 3 > TOOL_IMAGE_MAX_BYTES + 3 {
        return None;
    }
    let cleaned: String;
    let src = if b64.bytes().any(|b| b.is_ascii_whitespace()) {
        cleaned = b64.chars().filter(|c| !c.is_ascii_whitespace()).collect();
        cleaned.as_str()
    } else {
        b64
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(src)
        .ok()
        .filter(|b| !b.is_empty() && b.len() <= TOOL_IMAGE_MAX_BYTES)?;
    Some(spool_image_bytes(&base_mime(mime), bytes))
}

/// Where decoded tool images go for good. The Hub installs it at start-up (its blob store); without one — unit
/// tests, a host that never installed it — images only wait in the bounded spool.
pub type ToolImageSink = Box<dyn Fn(&str, &str, &[u8]) + Send + Sync>;

fn image_sink() -> &'static RwLock<Option<ToolImageSink>> {
    static SINK: OnceLock<RwLock<Option<ToolImageSink>>> = OnceLock::new();
    SINK.get_or_init(|| RwLock::new(None))
}

/// Installs (or removes) the store every decoded tool image is handed to as it is parsed, under the same
/// SHA-256 id its [`BlobRef`] carries. A whole-history parse can decode far more screenshots than the spool
/// holds; with a sink none of their references go stale.
pub fn set_tool_image_sink(sink: Option<ToolImageSink>) {
    *image_sink().write().unwrap() = sink;
}

fn spool_image_bytes(mime: &str, bytes: Vec<u8>) -> BlobRef {
    let id = hex::encode(Sha256::digest(&bytes));
    if let Some(sink) = image_sink().read().unwrap().as_ref() {
        sink(&id, mime, &bytes);
    }
    let (width, height) = image_dimensions(&bytes).unzip();
    let blob = BlobRef {
        id: id.clone(),
        mime: mime.to_string(),
        size: bytes.len() as u64,
        name: None,
        width,
        height,
    };
    let mut spool = spool().lock().unwrap();
    if let Some(pos) = spool.iter().position(|s| s.id == id) {
        // Refresh recency.
        if let Some(entry) = spool.remove(pos) {
            spool.push_back(entry);
        }
    } else {
        spool.push_back(SpooledToolImage {
            id,
            mime: mime.to_string(),
            bytes,
        });
        let mut total: usize = spool.iter().map(|s| s.bytes.len()).sum();
        while spool.len() > SPOOL_MAX_IMAGES || (total > SPOOL_MAX_BYTES && spool.len() > 1) {
            if let Some(old) = spool.pop_front() {
                total -= old.bytes.len();
            }
        }
    }
    blob
}

/// Image bytes waiting for the Hub to persist them under `id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpooledToolImage {
    pub id: String,
    pub mime: String,
    pub bytes: Vec<u8>,
}

fn spool() -> &'static Mutex<VecDeque<SpooledToolImage>> {
    static SPOOL: OnceLock<Mutex<VecDeque<SpooledToolImage>>> = OnceLock::new();
    SPOOL.get_or_init(|| Mutex::new(VecDeque::new()))
}

/// Removes and returns the bytes behind a tool-result [`BlobRef`] so the Hub can store them
/// (its blob id is the same SHA-256). `None` once evicted: the reference is then stale and the
/// app should show it as unavailable.
pub fn take_spooled_tool_image(id: &str) -> Option<SpooledToolImage> {
    let mut spool = spool().lock().unwrap();
    let pos = spool.iter().position(|s| s.id == id)?;
    spool.remove(pos)
}

/// Like [`take_spooled_tool_image`] but leaves the entry in place.
pub fn peek_spooled_tool_image(id: &str) -> Option<SpooledToolImage> {
    spool().lock().unwrap().iter().find(|s| s.id == id).cloned()
}

/// `(width, height)` from a PNG or JPEG header.
fn image_dimensions(b: &[u8]) -> Option<(u32, u32)> {
    if b.len() >= 24 && b.starts_with(b"\x89PNG\r\n\x1a\n") && &b[12..16] == b"IHDR" {
        let w = u32::from_be_bytes([b[16], b[17], b[18], b[19]]);
        let h = u32::from_be_bytes([b[20], b[21], b[22], b[23]]);
        return Some((w, h));
    }
    if b.len() > 4 && b[0] == 0xFF && b[1] == 0xD8 {
        let mut i = 2usize;
        while i + 9 < b.len() {
            if b[i] != 0xFF {
                i += 1;
                continue;
            }
            let marker = b[i + 1];
            if marker == 0xD8 || marker == 0x01 || (0xD0..=0xD7).contains(&marker) || marker == 0xFF
            {
                i += if marker == 0xFF { 1 } else { 2 };
                continue;
            }
            let len = u16::from_be_bytes([b[i + 2], b[i + 3]]) as usize;
            let is_sof = (0xC0..=0xCF).contains(&marker) && !matches!(marker, 0xC4 | 0xC8 | 0xCC);
            if is_sof {
                let h = u16::from_be_bytes([b[i + 5], b[i + 6]]) as u32;
                let w = u16::from_be_bytes([b[i + 7], b[i + 8]]) as u32;
                return Some((w, h));
            }
            i += 2 + len;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The spool is process-wide; tests that read it back must not interleave.
    static SPOOL_TEST_LOCK: Mutex<()> = Mutex::new(());

    /// A real 2x3 PNG.
    fn tiny_png() -> Vec<u8> {
        let mut b = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR".to_vec();
        b.extend_from_slice(&2u32.to_be_bytes());
        b.extend_from_slice(&3u32.to_be_bytes());
        b.extend_from_slice(&[8, 6, 0, 0, 0, 0, 0, 0, 0]);
        b
    }

    fn b64(bytes: &[u8]) -> String {
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    #[test]
    fn mcp_result_splits_text_and_images() {
        let _g = SPOOL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let png = tiny_png();
        let res = json!({
            "content": [
                {"type": "text", "text": "clicked Save"},
                {"type": "image", "data": b64(&png), "mimeType": "image/png"}
            ],
            "structuredContent": {"ok": true}
        });
        let out = split_tool_result(&res);
        assert_eq!(out.output.as_ref().unwrap().text, "clicked Save");
        assert!(!out.output.as_ref().unwrap().text.contains("iVBOR"));
        let imgs = out.images.unwrap();
        assert_eq!(imgs.len(), 1);
        assert_eq!(imgs[0].mime, "image/png");
        assert_eq!(imgs[0].size, png.len() as u64);
        assert_eq!((imgs[0].width, imgs[0].height), (Some(2), Some(3)));
        assert_eq!(imgs[0].id, hex::encode(Sha256::digest(&png)));
        let spooled = peek_spooled_tool_image(&imgs[0].id).unwrap();
        assert_eq!(spooled.bytes, png);
        assert!(!out.is_error);
    }

    #[test]
    fn anthropic_and_openai_image_parts_are_extracted() {
        let png = tiny_png();
        let claude = json!([
            {"type": "text", "text": "shot"},
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": b64(&png)}}
        ]);
        let openai = json!([
            {"type": "input_image", "image_url": format!("data:image/png;base64,{}", b64(&png))}
        ]);
        let a = split_tool_result(&claude);
        let b = split_tool_result(&openai);
        assert_eq!(
            a.images.as_ref().unwrap()[0].id,
            b.images.as_ref().unwrap()[0].id
        );
        assert!(b.output.is_none());
    }

    #[test]
    fn structured_only_and_errors_and_limits() {
        let only = split_tool_result(&json!({"content": [], "structuredContent": {"n": 1}}));
        assert_eq!(only.output.unwrap().text, r#"{"n":1}"#);

        let err = split_tool_result(
            &json!({"content": [{"type":"text","text":"nope"}], "isError": true}),
        );
        assert!(err.is_error);

        let big = "y".repeat(TOOL_OUTPUT_MAX_BYTES * 3);
        let out = split_tool_result(&json!([{"type":"text","text": big}]))
            .output
            .unwrap();
        assert!(out.truncated);
        assert!(out.text.len() <= TOOL_OUTPUT_MAX_BYTES);

        // Unsupported image types are noted, not inlined.
        let gif =
            split_tool_result(&json!([{"type":"image","data":"R0lGODlh","mimeType":"image/gif"}]));
        assert!(gif.images.is_none());
        assert_eq!(gif.output.unwrap().text, "[image omitted: image/gif]");
    }

    #[test]
    fn spool_is_bounded() {
        let _g = SPOOL_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut first = None;
        for i in 0..(SPOOL_MAX_IMAGES + 5) {
            let mut png = tiny_png();
            png.extend_from_slice(format!("bounded-{i}").as_bytes());
            let blob = spool_base64_image("image/png", &b64(&png)).unwrap();
            first.get_or_insert(blob.id);
        }
        assert!(spool().lock().unwrap().len() <= SPOOL_MAX_IMAGES);
        assert!(peek_spooled_tool_image(first.as_deref().unwrap()).is_none());
    }
}
