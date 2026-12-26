use super::{Code, HubRuntime, Lease};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::ffi::{CStr, CString, c_char, c_void};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use ulid::Ulid;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all_fields = "camelCase", deny_unknown_fields)]
pub(super) enum Request {
    #[serde(rename = "status")]
    Status {},
    #[serde(rename = "open")]
    Open {},
    /// Asks for Accessibility with Skydive on this Mac: a question of the system, or its settings. The person
    /// there answers.
    #[serde(rename = "authorize")]
    Authorize {},
    #[serde(rename = "send")]
    Send { op_id: String, text: String },
    /// A button of the message Skydive shows (`status.notice`); `text` is that message as the device saw it.
    #[serde(rename = "press")]
    Press { label: String, text: String },
    /// Skydive's own stop.
    #[serde(rename = "stop")]
    Halt {},
    #[serde(rename = "mic.start")]
    Start {},
    #[serde(rename = "mic.data")]
    Data {
        stream_id: String,
        seq: u64,
        pcm: String,
    },
    #[serde(rename = "mic.stop")]
    Stop { stream_id: String },
}

#[repr(C)]
#[derive(Default)]
struct Status {
    installed: bool,
    running: bool,
    accessibility: bool,
    black_hole: bool,
    display_count: u32,
    display_id: u32,
    x: u32,
    y: u32,
    width: u32,
    height: u32,
    focus_kind: u32,
    focus_display_id: u32,
    focus_x: u32,
    focus_y: u32,
    focus_width: u32,
    focus_height: u32,
    focus_display_width: u32,
    focus_display_height: u32,
}

/// Where the keyboard is in the frontmost app, for a viewer that follows it: a rectangle in the pixels of the
/// display it is on. `kind` says how exact it is (the caret, the focused control, or only its window).
fn focus_json(status: &Status) -> Option<Value> {
    let kind = match status.focus_kind {
        1 => "caret",
        2 => "control",
        3 => "window",
        _ => return None,
    };
    if status.focus_display_width == 0 || status.focus_display_height == 0 {
        return None;
    }
    Some(json!({
        "kind": kind,
        "x": status.focus_x,
        "y": status.focus_y,
        "width": status.focus_width,
        "height": status.focus_height,
        "displayId": status.focus_display_id.to_string(),
        "displayWidth": status.focus_display_width,
        "displayHeight": status.focus_display_height,
    }))
}

type Check = extern "C" fn(*const c_void) -> bool;
unsafe extern "C" {
    fn rd_sky_status(out: *mut Status) -> bool;
    fn rd_sky_command(
        text: *const u8,
        len: usize,
        check: Check,
        ctx: *const c_void,
    ) -> *const c_char;
    fn rd_sky_available() -> i32;
    fn rd_sky_notice(out: *mut c_char, size: usize) -> bool;
    fn rd_sky_press(
        label: *const c_char,
        shown: *const c_char,
        check: Check,
        ctx: *const c_void,
    ) -> *const c_char;
    fn rd_sky_audio_start() -> *mut c_void;
    fn rd_sky_audio_write(handle: *mut c_void, data: *const u8, len: usize) -> bool;
    fn rd_sky_audio_stop(handle: *mut c_void);
}

/// What Skydive shows around its composer, for a device that is not in front of the Mac.
fn notice() -> Option<Value> {
    // A device that follows the pointer asks twice a second; the message does not change that fast.
    static LAST: Mutex<Option<(Instant, Option<Value>)>> = Mutex::new(None);
    let mut last = LAST.lock().unwrap();
    if let Some((at, seen)) = last.as_ref()
        && at.elapsed() < Duration::from_millis(900)
    {
        return seen.clone();
    }
    let now = read_notice();
    *last = Some((Instant::now(), now.clone()));
    now
}

fn read_notice() -> Option<Value> {
    let mut buf = vec![0u8; 8192];
    if !unsafe { rd_sky_notice(buf.as_mut_ptr().cast(), buf.len()) } {
        return None;
    }
    let end = buf.iter().position(|b| *b == 0)?;
    serde_json::from_slice(&buf[..end]).ok()
}

fn press(rt: &HubRuntime, lease: &Lease, button: Option<(&str, &str)>) -> Result<Value, Code> {
    let words = button
        .map(|(label, text)| {
            if label.is_empty() || label.len() > 1000 || text.len() > 8000 {
                return Err("BAD_REQUEST");
            }
            let c = |s: &str| CString::new(s).map_err(|_| "BAD_REQUEST");
            Ok((c(label)?, c(text)?))
        })
        .transpose()?;
    let auth = Authorization {
        rt,
        lease,
        issued: Instant::now(),
    };
    let result = unsafe {
        let s = rd_sky_press(
            words.as_ref().map_or(std::ptr::null(), |w| w.0.as_ptr()),
            words.as_ref().map_or(std::ptr::null(), |w| w.1.as_ptr()),
            check,
            (&auth as *const Authorization<'_>).cast(),
        );
        CStr::from_ptr(s).to_str().unwrap_or("OUTCOME_UNKNOWN")
    };
    Ok(json!({"ok": result == "PRESSED", "code": result}))
}

struct Authorization<'a> {
    rt: &'a HubRuntime,
    lease: &'a Lease,
    issued: Instant,
}

extern "C" fn check(ctx: *const c_void) -> bool {
    // The shim only calls this synchronously, before each local side effect.
    std::panic::catch_unwind(|| {
        let auth = unsafe { &*ctx.cast::<Authorization<'_>>() };
        auth.issued.elapsed() < Duration::from_secs(9) && auth.lease.check(auth.rt).is_ok()
    })
    .unwrap_or(false)
}

struct Audio(*mut c_void);
// All control calls are serialized by Bridge::mic. The HAL callback uses a separate lock-free FIFO.
unsafe impl Send for Audio {}
impl Drop for Audio {
    fn drop(&mut self) {
        unsafe { rd_sky_audio_stop(self.0) }
    }
}

const IDLE: Duration = Duration::from_secs(3);
const MAX_CHUNK: usize = 8_000;

struct Stream {
    lease: Lease,
    id: String,
    started: Instant,
    last: Instant,
    next: u64,
    pid: i32,
    audio: Audio,
}

impl Stream {
    fn valid(&self, rt: &HubRuntime) -> bool {
        self.started.elapsed() < Duration::from_secs(60)
            && self.last.elapsed() < IDLE
            && self.lease.check(rt).is_ok()
            && unsafe { rd_sky_available() } == self.pid
    }
}

struct Receipt {
    device: String,
    id: String,
    hash: String,
    result: Value,
}

pub(crate) struct Bridge {
    pub(super) slots: Arc<Semaphore>,
    generation: AtomicU64,
    commands: Mutex<VecDeque<Receipt>>,
    mic: Mutex<Option<Stream>>,
}

impl Default for Bridge {
    fn default() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(4)),
            generation: AtomicU64::new(0),
            commands: Mutex::default(),
            mic: Mutex::default(),
        }
    }
}

fn validate_send(op_id: &str, text: &str) -> Result<(), Code> {
    if op_id.is_empty()
        || op_id.len() > 96
        || !op_id.bytes().all(|b| b.is_ascii_graphic())
        || text.len() > 8192
        || text.trim().is_empty()
        || text.contains('\0')
    {
        return Err("BAD_REQUEST");
    }
    Ok(())
}

fn decode(seq: u64, expected: u64, pcm: &str) -> Result<Vec<u8>, Code> {
    if seq != expected {
        return Err("BAD_SEQUENCE");
    }
    if pcm.len() > MAX_CHUNK.div_ceil(3) * 4 {
        return Err("BAD_REQUEST");
    }
    let data = STANDARD.decode(pcm).map_err(|_| "BAD_REQUEST")?;
    if data.is_empty() || data.len() > MAX_CHUNK || data.len() % 2 != 0 {
        return Err("BAD_REQUEST");
    }
    Ok(data)
}

impl Bridge {
    pub(super) fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    pub(crate) fn disconnect(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.mic.lock().unwrap().take();
    }

    pub(crate) fn release(&self, device: &str, connection: Option<&str>) {
        let mut mic = self.mic.lock().unwrap();
        if mic.as_ref().is_some_and(|s| {
            s.lease.device == device && connection.is_none_or(|c| s.lease.connection == c)
        }) {
            mic.take();
        }
    }

    fn command(&self, rt: &HubRuntime, lease: &Lease, id: &str, text: &str) -> Result<Value, Code> {
        let mut receipts = self.commands.try_lock().map_err(|_| "BUSY")?;
        let hash = crate::pki::sha256_hex(text.as_bytes());
        if !id.is_empty()
            && let Some(r) = receipts
                .iter()
                .find(|r| r.id == id && r.device == lease.device)
        {
            return if hash == r.hash {
                Ok(r.result.clone())
            } else {
                Err("BAD_REQUEST")
            };
        }
        let auth = Authorization {
            rt,
            lease,
            issued: Instant::now(),
        };
        // A null pointer selects launch. Text is never a command, URL, or clipboard value.
        let input = if id.is_empty() {
            std::ptr::null()
        } else {
            text.as_ptr()
        };
        let result = unsafe {
            let s = rd_sky_command(
                input,
                text.len(),
                check,
                (&auth as *const Authorization<'_>).cast(),
            );
            CStr::from_ptr(s).to_str().unwrap_or("OUTCOME_UNKNOWN")
        };
        let ok = matches!(result, "OPENED" | "FILLED" | "SENT");
        let body = json!({"ok":ok,"code":result});
        if !id.is_empty() {
            if receipts.len() >= 256 {
                receipts.pop_front();
            }
            receipts.push_back(Receipt {
                device: lease.device.clone(),
                id: id.to_owned(),
                hash,
                result: body.clone(),
            });
        }
        Ok(body)
    }

    pub(super) fn handle(
        &self,
        rt: &Arc<HubRuntime>,
        lease: &Lease,
        req: Request,
    ) -> Result<Value, Code> {
        match req {
            Request::Status {} => {
                let mut status = Status::default();
                if !unsafe { rd_sky_status(&mut status) } {
                    return Err("LOCKED");
                }
                lease.check(rt)?;
                let mut body = json!({"ok":true,"code":"OK","running":status.running,
                    "installed":status.installed,"accessibility":status.accessibility,
                    "blackHole":status.black_hole,"displayCount":status.display_count});
                if status.width > 0 && status.height > 0 {
                    body["x"] = json!(status.x);
                    body["y"] = json!(status.y);
                    body["width"] = json!(status.width);
                    body["height"] = json!(status.height);
                    body["displayId"] = json!(status.display_id.to_string());
                }
                if let Some(notice) = notice() {
                    body["notice"] = notice;
                }
                if let Some(focus) = focus_json(&status) {
                    body["focus"] = focus;
                }
                Ok(body)
            }
            Request::Open {} => self.command(rt, lease, "", ""),
            Request::Authorize {} => {
                // Nobody can use the settings of a locked Mac, and a granted permission needs nothing.
                let mut status = Status::default();
                if !unsafe { rd_sky_status(&mut status) } {
                    return Err("LOCKED");
                }
                lease.check(rt)?;
                let asked = rt.request_accessibility(true).map_err(|_| "OPEN_FAILED")?;
                if asked == hub_texthelper::AccessRequest::Settings {
                    rt.ask_access_guide();
                }
                // Which of the two is on the Mac's screen, so that the device can say what to do there.
                let dialog = asked == hub_texthelper::AccessRequest::Asked;
                Ok(json!({"ok":true,"code":"OPENED","dialog":dialog}))
            }
            Request::Send { op_id, text } => {
                validate_send(&op_id, &text)?;
                self.command(rt, lease, &op_id, &text)
            }
            Request::Press { label, text } => press(rt, lease, Some((&label, &text))),
            Request::Halt {} => press(rt, lease, None),
            Request::Start {} => {
                let mut mic = self.mic.lock().unwrap();
                if mic.as_ref().is_some_and(|s| s.valid(rt)) {
                    return Err("BUSY");
                }
                mic.take();
                let mut status = Status::default();
                if !unsafe { rd_sky_status(&mut status) } {
                    return Err("LOCKED");
                }
                if !status.black_hole {
                    return Err("NO_BLACKHOLE");
                }
                let pid = unsafe { rd_sky_available() };
                if pid <= 0 {
                    return Err("NOT_RUNNING");
                }
                lease.check(rt)?;
                let ptr = unsafe { rd_sky_audio_start() };
                if ptr.is_null() {
                    return Err("AUDIO_FAILED");
                }
                let audio = Audio(ptr);
                lease.check(rt)?;
                let id = Ulid::new().to_string();
                *mic = Some(Stream {
                    lease: lease.clone(),
                    id: id.clone(),
                    started: Instant::now(),
                    last: Instant::now(),
                    next: 0,
                    pid,
                    audio,
                });
                Self::watch(rt, id.clone());
                Ok(json!({"ok":true,"code":"STARTED","streamId":id}))
            }
            Request::Stop { stream_id } => {
                let mut mic = self.mic.lock().unwrap();
                if !mic
                    .as_ref()
                    .is_some_and(|s| s.id == stream_id && s.lease == *lease)
                {
                    return Err("EXPIRED");
                }
                mic.take();
                Ok(json!({"ok":true,"code":"STOPPED"}))
            }
            Request::Data {
                stream_id,
                seq,
                pcm,
            } => {
                let mut mic = self.mic.lock().unwrap();
                let stream = mic
                    .as_mut()
                    .filter(|s| s.id == stream_id && s.lease == *lease)
                    .ok_or("EXPIRED")?;
                if !stream.valid(rt) {
                    mic.take();
                    return Err("EXPIRED");
                }
                let bytes = match decode(seq, stream.next, &pcm) {
                    Ok(bytes) => bytes,
                    Err(code) => {
                        mic.take();
                        return Err(code);
                    }
                };
                if !unsafe { rd_sky_audio_write(stream.audio.0, bytes.as_ptr(), bytes.len()) } {
                    mic.take();
                    return Err("AUDIO_FAILED");
                }
                stream.next += 1;
                stream.last = Instant::now();
                Ok(json!({"ok":true,"code":"OK"}))
            }
        }
    }

    fn watch(rt: &Arc<HubRuntime>, id: String) {
        let weak = Arc::downgrade(rt);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let Some(rt) = weak.upgrade() else { return };
                let watched = id.clone();
                if !matches!(
                    tokio::task::spawn_blocking(move || {
                        let mut mic = rt.skydive.mic.lock().unwrap();
                        let Some(s) = mic.as_ref().filter(|s| s.id == watched) else {
                            return false;
                        };
                        if !s.valid(&rt) {
                            mic.take();
                            return false;
                        }
                        true
                    })
                    .await,
                    Ok(true)
                ) {
                    return;
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skydive_strict_request_and_untouched_text() {
        let Request::Send { op_id, text } =
            serde_json::from_str::<Request>(r#"{"op":"send","opId":"a","text":"  修改草稿\n🙂 "}"#)
                .unwrap()
        else {
            panic!()
        };
        assert!(validate_send(&op_id, &text).is_ok());
        assert_eq!(text, "  修改草稿\n🙂 ");
        assert!(validate_send("", "text").is_err());
        assert!(validate_send("x", "x\0").is_err());
        assert!(validate_send("x", &"界".repeat(2800)).is_err());
        for bad in [
            r#"{"op":"open","path":"foo"}"#,
            r#"{"op":"authorize","pane":"foo"}"#,
            r#"{"op":"press","label":"Continue"}"#,
            r#"{"op":"stop","label":"x"}"#,
            r#"{"op":"send","text":"x"}"#,
            r#"{"op":"mic.data","seq":0,"streamId":"id","pcm":"abc","device":"default"}"#,
        ] {
            assert!(serde_json::from_str::<Request>(bad).is_err());
        }
    }

    #[test]
    fn skydive_focus_is_a_rectangle_with_its_display_or_absent() {
        let mut status = Status::default();
        assert!(focus_json(&status).is_none());
        status.focus_kind = 1;
        // A kind without a display is not reported: the viewer could not place it.
        assert!(focus_json(&status).is_none());
        status.focus_display_id = 7;
        status.focus_display_width = 3024;
        status.focus_display_height = 1964;
        status.focus_x = 1200;
        status.focus_y = 800;
        status.focus_width = 1;
        status.focus_height = 36;
        let focus = focus_json(&status).unwrap();
        assert_eq!(focus["kind"], "caret");
        assert_eq!(focus["x"], 1200);
        assert_eq!(focus["height"], 36);
        assert_eq!(focus["displayId"], "7");
        assert_eq!(focus["displayWidth"], 3024);
        status.focus_kind = 3;
        assert_eq!(focus_json(&status).unwrap()["kind"], "window");
        status.focus_kind = 9;
        assert!(focus_json(&status).is_none());
    }

    #[test]
    fn skydive_pcm_exact_sequence_and_boundaries() {
        assert_eq!(decode(0, 0, "AAA=").unwrap(), [0, 0]);
        assert_eq!(
            decode(0, 0, &STANDARD.encode([0; MAX_CHUNK]))
                .unwrap()
                .len(),
            MAX_CHUNK
        );
        assert_eq!(decode(1, 0, "AAA="), Err("BAD_SEQUENCE"));
        assert_eq!(decode(1, 2, "AAA="), Err("BAD_SEQUENCE"));
        assert!(decode(0, 0, "").is_err());
        assert!(decode(0, 0, "??").is_err());
        assert!(decode(0, 0, "AA==").is_err());
        assert!(decode(0, 0, &STANDARD.encode([0; MAX_CHUNK + 2])).is_err());
    }
}
