//! Ingress enrichment: the one place attachments and voice notes are made usable.
//!
//! Everything a harness needs in order to *read* an inbound message happens here, before the frame
//! is delivered: photos are downloaded to the inbox, other attachments are downloaded too (so a
//! reply can point at a local path instead of an opaque file id) and voice/audio notes are
//! transcribed into `transcript`. Harnesses (Claude through tg-bridge, opencode through its plugin,
//! kelir through its shim) then only forward `meta`; they used to each re-download and re-transcribe,
//! which is how a route ended up answering a voice note blind whenever one of the three drifted
//! (2026-12-01: the kelir route got a bare file id and ground on `find /`).
//!
//! Belt and braces: a frame whose media could not be fetched here still carries
//! `attachment_file_id`, and `download_attachment` stays available, so a failure degrades to the old
//! behaviour instead of losing the message.
use crate::tg::Tg;
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Audio kinds worth transcribing. `video_note` is a round selfie video whose sound is usually the
/// point; `video` is not (minutes of audio, and the model can watch it if it needs to).
const AUDIO_KINDS: [&str; 3] = ["voice", "audio", "video_note"];

fn safe_ext(path: &str) -> String {
    let ext = path.rsplit('.').next().unwrap_or("");
    if ext.is_empty() || ext.len() > 8 || !ext.chars().all(|c| c.is_ascii_alphanumeric()) { "bin".into() } else { ext.to_ascii_lowercase() }
}

/// The window tg-login/`bun server.ts` used: past this the Bot API refuses the download anyway.
pub const MAX_DOWNLOAD_BYTES: u64 = 20 * 1024 * 1024;

/// The inbox is a cache, not an archive: a session that needs an old file still has the file id
/// (until Telegram forgets it) and `download_attachment`. 14 days of downloads is plenty, and a
/// 20 MB video per message would otherwise fill the disk.
pub const INBOX_TTL_DAYS: u64 = 14;

/// Delete inbox files older than the TTL. Called once at startup, so a long-lived router does not
/// need a timer of its own.
pub fn prune_inbox(inbox_dir: &Path, ttl_days: u64) -> usize {
    let Ok(entries) = std::fs::read_dir(inbox_dir) else { return 0 };
    let cutoff = std::time::SystemTime::now()
        .checked_sub(Duration::from_secs(ttl_days.saturating_mul(86_400)))
        .unwrap_or(std::time::UNIX_EPOCH);
    let mut removed = 0;
    for e in entries.flatten() {
        let Ok(md) = e.metadata() else { continue };
        if !md.is_file() {
            continue;
        }
        if md.modified().map(|m| m < cutoff).unwrap_or(false) && std::fs::remove_file(e.path()).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// getFile + download into `inbox_dir`. Returns the local path. `Ok(None)` means "not ours to fetch"
/// (too big, or the Bot API has no file for it); `Err` is a network/disk failure worth logging.
pub async fn fetch(tg: &Tg, inbox_dir: &Path, file_id: &str, size: Option<i64>, hint: &str) -> Result<Option<PathBuf>, String> {
    if let Some(s) = size {
        if s < 0 || s as u64 > MAX_DOWNLOAD_BYTES {
            return Ok(None);
        }
    }
    let file = tg.call("getFile", serde_json::json!({ "file_id": file_id })).await?;
    let fp = file["file_path"].as_str().unwrap_or("").to_string();
    if fp.is_empty() {
        return Ok(None);
    }
    let bytes = tg.download(&fp).await?;
    if bytes.len() as u64 > MAX_DOWNLOAD_BYTES {
        return Ok(None);
    }
    std::fs::create_dir_all(inbox_dir).map_err(|e| format!("inbox {}: {e}", inbox_dir.display()))?;
    let path = inbox_dir.join(format!("{}-{}.{}", crate::now_ms(), crate::safe_name(hint), safe_ext(&fp)));
    std::fs::write(&path, bytes).map_err(|e| format!("write {}: {e}", path.display()))?;
    Ok(Some(path))
}

/// The variable `transcribe` reads its API key from. When it is set, the script skips its own vault
/// fetch, which costs 3-5 s per voice note (measured 2026-12-22).
const VOICE_KEY_VAR: &str = "OPENROUTER_VOICE_API_KEY";
const VOICE_KEY_FETCH_TIMEOUT: Duration = Duration::from_secs(60);
const VOICE_KEY_RETRY_SECS: [u64; 3] = [5, 30, 120];

/// The transcription key, fetched from the vault once and held in memory only. It is never logged,
/// written to disk or put in the router's own environment (every spawned session would inherit it);
/// the `transcribe` child is the only process that gets it. Without a held key nothing breaks:
/// `transcribe` fetches one itself, just slower.
pub struct VoiceKey {
    cmd: Option<String>,
    value: Mutex<Option<String>>,
    fetching: AtomicBool,
}

impl VoiceKey {
    /// `cmd` is a shell command that prints the key on stdout; `None` or empty turns this off.
    pub fn new(cmd: Option<String>) -> Arc<Self> {
        Arc::new(Self { cmd: cmd.filter(|c| !c.trim().is_empty()), value: Mutex::new(None), fetching: AtomicBool::new(false) })
    }

    fn get(&self) -> Option<String> {
        self.value.lock().unwrap().clone()
    }

    /// Forget `bad`, unless a newer key has already replaced it.
    fn reject(&self, bad: &str) {
        let mut v = self.value.lock().unwrap();
        if v.as_deref() == Some(bad) {
            *v = None;
        }
    }

    /// Fetch the key in the background if none is held. A few retries cover a boot where the vault
    /// or the network is not up yet; after that the next voice note asks again.
    pub fn refresh(self: &Arc<Self>) {
        let Some(cmd) = self.cmd.clone() else { return };
        if self.get().is_some() || self.fetching.swap(true, Ordering::SeqCst) {
            return;
        }
        let me = self.clone();
        tokio::spawn(async move {
            let mut waits = VOICE_KEY_RETRY_SECS.iter();
            loop {
                match fetch_key(&cmd).await {
                    Ok(k) => {
                        *me.value.lock().unwrap() = Some(k);
                        eprintln!("router: voice key held in memory");
                        break;
                    }
                    Err(e) => eprintln!("router: voice key fetch failed: {e}"),
                }
                let Some(s) = waits.next() else { break };
                tokio::time::sleep(Duration::from_secs(*s)).await;
            }
            me.fetching.store(false, Ordering::SeqCst);
        });
    }
}

/// Errors name the exit status and stderr, never stdout: that is where the key is.
async fn fetch_key(cmd: &str) -> Result<String, String> {
    let run = tokio::process::Command::new("sh").arg("-c").arg(cmd).stdin(std::process::Stdio::null()).kill_on_drop(true).output();
    let out = tokio::time::timeout(VOICE_KEY_FETCH_TIMEOUT, run)
        .await
        .map_err(|_| format!("timed out after {}s", VOICE_KEY_FETCH_TIMEOUT.as_secs()))?
        .map_err(|e| e.to_string())?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("{}: {}", out.status, err.trim().lines().last().unwrap_or("").chars().take(200).collect::<String>()));
    }
    let key = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if key.is_empty() || key.contains(char::is_whitespace) {
        return Err("the command did not print a single key".into());
    }
    Ok(key)
}

/// Where a voice note was sent (the route slug) and the username of who sent it.
#[derive(Clone, Copy)]
pub struct Said<'a> {
    pub chat: &'a str,
    pub who: &'a str,
}

/// Run the transcription command on a local audio file. The command is a script path (default
/// `~/pi-life/scripts/semar/transcribe`, cloud STT); the contract is "print the transcript on
/// stdout", which is what the harnesses used before this moved in here.
///
/// Failure is never fatal: the frame just goes out without a transcript, and the instructions tell
/// the session to fall back to `download_attachment` + `transcribe`.
///
/// A held key the API refuses (it was rotated) is dropped and the note retried once without it, so
/// the script fetches the current one; the router refetches its own copy in the background. A note
/// that got its transcript anyway (only the optional fix-up call was refused) is not retried.
///
/// `said` names the chat the note was sent to and who sent it. The script gets both as `STT_CHAT`
/// and `STT_WHO`, so it can use that chat to correct misheard words.
pub async fn transcribe(cmd: &Path, audio: &Path, timeout_secs: u64, voice_key: &Arc<VoiceKey>, said: Said<'_>) -> Result<String, String> {
    if !cmd.exists() {
        return Err(format!("no transcription command at {}", cmd.display()));
    }
    let held = voice_key.get();
    let mut out = run_transcribe(cmd, audio, timeout_secs, held.as_deref(), said).await?;
    if let Some(k) = held.filter(|_| key_refused(&out.stderr)) {
        voice_key.reject(&k);
        if !out.status.success() {
            eprintln!("router: the held voice key was refused, retrying with a fresh one");
            out = run_transcribe(cmd, audio, timeout_secs, None, said).await?;
        }
    }
    voice_key.refresh(); // no-op while a key is held
    let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if !out.status.success() || text.is_empty() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("transcription failed: {}", err.trim().chars().take(200).collect::<String>()));
    }
    Ok(text)
}

async fn run_transcribe(cmd: &Path, audio: &Path, timeout_secs: u64, key: Option<&str>, said: Said<'_>) -> Result<std::process::Output, String> {
    let mut c = tokio::process::Command::new(cmd);
    c.arg(audio).env("STT_CHAT", said.chat).env("STT_WHO", said.who);
    if let Some(k) = key {
        c.env(VOICE_KEY_VAR, k);
    }
    tokio::time::timeout(Duration::from_secs(timeout_secs), c.output())
        .await
        .map_err(|_| format!("transcription timed out after {timeout_secs}s"))?
        .map_err(|e| format!("cannot run {}: {e}", cmd.display()))
}

/// urllib's wording for a rejected key, which `transcribe` leaves on stderr.
fn key_refused(stderr: &[u8]) -> bool {
    let s = String::from_utf8_lossy(stderr);
    s.contains("HTTP Error 401") || s.contains("HTTP Error 403")
}

/// True when this attachment kind is audio the router should transcribe.
pub fn is_audio(kind: &str, mime: &str) -> bool {
    AUDIO_KINDS.contains(&kind) || mime.starts_with("audio/")
}

/// The router-side enrichment step: make `meta` self-contained. Download what arrived, transcribe
/// audio, and return the fields to merge back into `meta`. `None` means nothing to add (a text
/// message, or already enriched).
///
/// Returning a patch rather than mutating keeps the caller (a per-route worker in `main.rs`) in
/// charge of the frame and leaves this function testable without a live Bot API beyond `Tg`.
pub async fn enrich_attachment(tg: &Tg, inbox_dir: &Path, meta: &Value, transcribe_cmd: &Path, timeout_secs: u64, voice_key: &Arc<VoiceKey>, chat: &str) -> Option<Map<String, Value>> {
    let kind = meta["attachment_kind"].as_str().unwrap_or("");
    let mime = meta["attachment_mime"].as_str().unwrap_or("");
    let file_id = meta["attachment_file_id"].as_str().unwrap_or("");
    if file_id.is_empty() {
        return None;
    }
    let size = meta["attachment_size"].as_str().and_then(|s| s.parse::<i64>().ok());
    let hint = meta["attachment_name"].as_str().filter(|n| !n.is_empty()).unwrap_or(kind);
    let mut patch = Map::new();

    // A photo is the one attachment a session must be able to *look* at: it lands in `image_path`,
    // which is the field every harness already renders. Other kinds land in `attachment_path`.
    let photo = kind == "photo";
    let field = if photo { "image_path" } else { "attachment_path" };
    if !meta[field].is_string() {
        match fetch(tg, inbox_dir, file_id, size, hint).await {
            Ok(Some(p)) => {
                patch.insert(field.into(), Value::String(p.to_string_lossy().into_owned()));
            }
            Ok(None) => {}
            Err(e) => eprintln!("router: fetching {kind} {file_id} failed: {e}"),
        }
    }

    if !is_audio(kind, mime) || meta["transcript"].is_string() {
        return if patch.is_empty() { None } else { Some(patch) };
    }
    let Some(path) = patch
        .get(field)
        .and_then(|v| v.as_str())
        .map(PathBuf::from)
        .or_else(|| meta[field].as_str().map(PathBuf::from))
    else {
        // No local file: the frame keeps `attachment_file_id`, and the session can still fetch and
        // transcribe it itself. Say so instead of failing the message.
        return if patch.is_empty() { None } else { Some(patch) };
    };
    let said = Said { chat, who: meta["user"].as_str().unwrap_or("") };
    match transcribe(transcribe_cmd, &path, timeout_secs, voice_key, said).await {
        Ok(text) => {
            patch.insert("transcript".into(), Value::String(text));
        }
        Err(e) => eprintln!("router: transcription of {} failed: {e}", path.display()),
    }
    if patch.is_empty() { None } else { Some(patch) }
}

/// Text a harness can show without knowing anything about attachments: the file id stays in `meta`
/// for `download_attachment`, but a session that reads only `content` still knows what arrived.
pub fn attachment_line(meta: &Value) -> String {
    let Some(kind) = meta["attachment_kind"].as_str() else { return String::new() };
    if kind == "photo" {
        return String::new(); // `image_path` is the whole story; a second line is noise
    }
    let name = meta["attachment_name"].as_str().unwrap_or("");
    let path = meta["attachment_path"].as_str().unwrap_or("");
    let mut s = format!("\n[{} attached", kind);
    if !name.is_empty() {
        s.push_str(&format!(": {name}"));
    }
    if !path.is_empty() && !is_audio(kind, meta["attachment_mime"].as_str().unwrap_or("")) {
        s.push_str(&format!(" at {path}"));
    } else if !path.is_empty() {
        s.push_str(" (transcribed below)");
    }
    s.push(']');
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prune_drops_only_old_files() {
        let dir = std::env::temp_dir().join(format!("tg-enrich-prune-{}", crate::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let old = dir.join("old.oga");
        let new = dir.join("new.oga");
        std::fs::write(&old, b"x").unwrap();
        std::fs::write(&new, b"x").unwrap();
        let t = std::time::SystemTime::now() - Duration::from_secs(30 * 86_400);
        let f = std::fs::File::options().write(true).open(&old).unwrap();
        f.set_modified(t).unwrap();
        drop(f);
        assert_eq!(prune_inbox(&dir, INBOX_TTL_DAYS), 1);
        assert!(!old.exists());
        assert!(new.exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn transcribe_tells_the_chat_and_drops_a_refused_key() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("tg-enrich-said-{}", crate::now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let cmd = dir.join("transcribe");
        let script = format!("#!/bin/sh\necho \"$STT_CHAT $STT_WHO ${VOICE_KEY_VAR}\"\necho 'stt-fix: HTTP Error 401: no' >&2\necho x >>{}/runs\n", dir.display());
        std::fs::write(&cmd, script).unwrap();
        std::fs::set_permissions(&cmd, std::fs::Permissions::from_mode(0o755)).unwrap();
        let key = VoiceKey::new(None);
        *key.value.lock().unwrap() = Some("k1".into());
        let said = Said { chat: "dm-1-2", who: "someone" };
        let text = transcribe(&cmd, &dir.join("a.oga"), 10, &key, said).await.unwrap();
        assert_eq!(text, "dm-1-2 someone k1");
        assert_eq!(key.get(), None);
        assert_eq!(std::fs::read_to_string(dir.join("runs")).unwrap(), "x\n", "a note that has its words is not run again");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn audio_kinds() {
        assert!(is_audio("voice", "audio/ogg"));
        assert!(is_audio("audio", "audio/mpeg"));
        assert!(is_audio("video_note", "video/mp4"));
        assert!(is_audio("document", "audio/mpeg"));
        assert!(!is_audio("document", "application/pdf"));
        assert!(!is_audio("photo", "image/jpeg"));
    }

    #[test]
    fn attachment_line_shapes() {
        let v = serde_json::json!({ "attachment_kind": "document", "attachment_name": "a.pdf", "attachment_path": "/tmp/a.pdf" });
        assert_eq!(attachment_line(&v), "\n[document attached: a.pdf at /tmp/a.pdf]");
        let v = serde_json::json!({ "attachment_kind": "voice", "attachment_mime": "audio/ogg", "attachment_path": "/tmp/v.oga" });
        assert_eq!(attachment_line(&v), "\n[voice attached (transcribed below)]");
        let v = serde_json::json!({ "attachment_kind": "photo", "image_path": "/tmp/p.jpg" });
        assert_eq!(attachment_line(&v), "");
        assert_eq!(attachment_line(&serde_json::json!({})), "");
    }
}
