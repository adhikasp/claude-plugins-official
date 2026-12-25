//! tg-router: Rust port of the Telegram router (TELEGRAM_ROLE=router in server.ts).
//!
//! One long-polling Bot API consumer; one Claude session per route. Sessions attach through `tg-bridge`
//! (the router hosts each session's MCP server) or, for the old fallback, as legacy bun clients ("hello").
mod access;
mod enrich;
mod md;
mod mcp;
mod status;
mod tg;

use access::Access;
use fancy_regex::Regex;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// A group this small is worth naming member by member; bigger ones just get a count.
const SMALL_GROUP: i64 = 4;
/// getChatMemberCount/getChatAdministrators cache lifetime.
const MEMBERS_TTL_MS: u64 = 10 * 60 * 1000;

pub struct Cfg {
    pub token: String,
    pub state_dir: PathBuf,
    pub access_file: PathBuf,
    pub inbox_dir: PathBuf,
    pub sock: PathBuf,
    pub topics_file: PathBuf,
    pub routes_file: PathBuf,
    pub is_static: bool,
    pub tg_dir: PathBuf,
    /// Command that prints a transcript on stdout; empty/absent disables transcription.
    pub transcribe_cmd: PathBuf,
    pub transcribe_timeout: u64,
}

#[derive(Clone)]
pub struct Client {
    pub conn: u64,
    pub tx: UnboundedSender<String>,
    pub bridge: bool,
}

#[derive(Default)]
pub struct State {
    pub clients: HashMap<String, Client>,
    pub queues: HashMap<String, Vec<(u64, Value)>>,
    pub spawning: HashMap<String, tokio::task::AbortHandle>,
    pub booting: HashSet<String>,
    /// Routes whose bridge has finished the MCP handshake (`notifications/initialized`). Claude Code only
    /// listens for `notifications/claude/channel` after that; a frame sent earlier is silently dropped
    /// (2026-11-22: the opener of a new topic, a video with its file id, never reached the session).
    pub ready: HashSet<String>,
    pub perm_owners: HashMap<String, String>,
    pub pending_ack: HashMap<String, Vec<(String, i64)>>,
    pub pending_perms: HashMap<String, (String, String, String)>,
    pub topics: Map<String, Value>,
    pub registry: Map<String, Value>,
    /// chat id -> (thread id, created ms) of a topic announced by a forum_topic_created
    /// service message whose opener has not arrived yet (Telegram DM topics deliver the
    /// message that creates the topic without message_thread_id).
    pub pending_topic: HashMap<String, (i64, u64)>,
    /// "chat:thread" of topics Telegram reports as gone (400 message thread not found): route
    /// their messages to the chat root session instead of spawning a per-topic one.
    pub dead_threads: std::collections::HashSet<String>,
    pub next_conn: u64,
    /// chat id -> { at, count, admins } — getChatMemberCount/getChatAdministrators cache.
    pub members: HashMap<String, Value>,
    /// chat id -> names of everyone who has spoken there, in first-seen order.
    pub seen: HashMap<String, Vec<String>>,
    /// route -> sender of the per-route enrichment worker (see `enqueue_dispatch`).
    pub dispatch_tx: HashMap<String, UnboundedSender<(RouteInfo, Value)>>,
    /// route -> ms of the last topic-title sync fired for it, so a chatty turn fires one, not ten.
    pub title_sync_at: HashMap<String, u64>,
}

pub struct App {
    pub tg: tg::Tg,
    pub cfg: Cfg,
    pub boot_access: Option<Access>,
    pub voice_key: Arc<enrich::VoiceKey>,
    pub bot_username: Mutex<String>,
    pub st: Mutex<State>,
}

impl App {
    pub fn access(&self) -> Access {
        self.boot_access.clone().unwrap_or_else(|| Access::load(&self.cfg.access_file))
    }

    /// Remember who spoke in a chat. The Bot API has no "list members" method, so speakers are the
    /// only way to put a name to the non-admins of a small group.
    fn note_speaker(&self, chat: &str, name: &str) {
        let mut st = self.st.lock().unwrap();
        let v = st.seen.entry(chat.to_string()).or_default();
        if v.len() >= 50 || v.iter().any(|x| x == name) {
            return;
        }
        v.push(name.to_string());
    }

    /// One line of chat-membership context: the exact count, and — for a group of at most
    /// SMALL_GROUP people — the names we can know (admins + everyone who has spoken here).
    /// Counts come from getChatMemberCount and are cached; nothing here can enumerate members.
    async fn members_line(&self, chat: &str) -> Option<String> {
        let cached = self.st.lock().unwrap().members.get(chat).cloned();
        let entry = match cached.filter(|v| now_ms().saturating_sub(v["at"].as_u64().unwrap_or(0)) < MEMBERS_TTL_MS) {
            Some(v) => v,
            None => {
                let count = self.tg.call("getChatMemberCount", json!({ "chat_id": chat })).await.ok().and_then(|v| v.as_i64());
                let mut admins: Vec<String> = Vec::new();
                let mut bots = 0i64;
                if count.map(|c| c <= SMALL_GROUP).unwrap_or(false) {
                    if let Ok(list) = self.tg.call("getChatAdministrators", json!({ "chat_id": chat })).await {
                        for a in list.as_array().map(|v| v.as_slice()).unwrap_or_default() {
                            let u = &a["user"];
                            if let Some(n) = u["username"].as_str().or_else(|| u["first_name"].as_str()) {
                                // bots are counted but never named: the reader only cares about people
                                if u["is_bot"].as_bool() == Some(true) {
                                    bots += 1;
                                } else {
                                    admins.push(safe_name(n));
                                }
                            }
                        }
                    }
                }
                let e = json!({ "at": now_ms(), "count": count, "admins": admins, "bots": bots });
                self.st.lock().unwrap().members.insert(chat.to_string(), e.clone());
                e
            }
        };
        let count = entry["count"].as_i64()?;
        if count > SMALL_GROUP {
            return Some(format!("{count} members"));
        }
        let mut names: Vec<String> = entry["admins"].as_array().into_iter().flatten().filter_map(|v| v.as_str().map(|s| s.to_string())).collect();
        if let Some(seen) = self.st.lock().unwrap().seen.get(chat).cloned() {
            for n in seen {
                if !names.iter().any(|x| x.eq_ignore_ascii_case(&n)) {
                    names.push(n);
                }
            }
        }
        let shown = if names.is_empty() { "nobody identified yet".to_string() } else { names.join(", ") };
        let bots = entry["bots"].as_i64().unwrap_or(0);
        let missing = count - names.len() as i64 - bots;
        let incl = if bots > 0 { " (incl. bot)" } else { "" };
        Some(if missing > 0 {
            format!("{count} members{incl}: {shown} (+{missing} never seen)")
        } else {
            format!("{count} members{incl}: {shown}")
        })
    }
    pub fn assert_allowed_chat(&self, chat: &str) -> Result<(), String> {
        let a = self.access();
        if a.allow_from.iter().any(|x| x == chat) || a.groups.contains_key(chat) {
            Ok(())
        } else {
            Err(format!("chat {chat} is not allowlisted — add via /telegram:access"))
        }
    }
}

fn re(cell: &'static OnceLock<Regex>, p: &str) -> &'static Regex {
    cell.get_or_init(|| Regex::new(p).unwrap())
}

fn safe_name(s: &str) -> String {
    s.chars().map(|c| if "<>[]\r\n;".contains(c) { '_' } else { c }).collect()
}

pub fn iso(secs: i64) -> String {
    // civil-from-days (Howard Hinnant)
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.000Z", y, m, d, rem / 3600, (rem % 3600) / 60, rem % 60)
}

pub fn iso_now() -> String { iso((now_ms() / 1000) as i64) }

fn save_json(file: &PathBuf, v: &Map<String, Value>) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(s) = serde_json::to_string_pretty(&Value::Object(v.clone())) {
        if std::fs::write(file, s + "\n").is_ok() {
            let _ = std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600));
        }
    }
}

/// Directory holding one folder per route (`routes/<slug>/`); `spawn-route` writes the route state
/// there, so the router's own per-route files (history, pending) live beside it.
pub(crate) fn routes_base() -> PathBuf {
    std::env::var("TELEGRAM_HISTORY_DIR").map(PathBuf::from).unwrap_or_else(|_| {
        PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".local/state/telegram-session/routes")
    })
}

/// `dm:1:2` -> `dm-1-2`, `-100123:4` -> `100123-4`: the folder name `spawn-route` uses.
pub(crate) fn route_slug(route: &str) -> String {
    let r = route.strip_prefix("dm:").map(|s| format!("dm-{s}")).unwrap_or_else(|| route.trim_start_matches('-').to_string());
    r.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '-' }).collect()
}

/// Append one line to the route's rolling history (`routes/<slug>/history.jsonl` next to the route state).
/// The Bot API has no history call, so this is the only record a replacement session can be seeded from.
pub fn log_history(route: &str, dir: &str, who: &str, text: &str, msg_id: Option<&str>, ts: &str) {
    use std::io::Write;
    if text.trim().is_empty() { return; }
    let d = routes_base().join(route_slug(route));
    let _ = std::fs::create_dir_all(&d);
    let f = d.join("history.jsonl");
    let line = json!({ "ts": ts, "dir": dir, "who": who, "id": msg_id, "text": text.chars().take(4000).collect::<String>() });
    if let Ok(mut fh) = std::fs::OpenOptions::new().create(true).append(true).open(&f) {
        let _ = writeln!(fh, "{line}");
    }
}

// ------------------------------------------------------------------ pending (undelivered) inbound

/// Serialises the pending spool so two flushes (attach + spawn-exit) cannot deliver the same frame twice.
static SPOOL: Mutex<()> = Mutex::new(());

/// How long an undelivered message stays replayable; older ones are dropped (the bot is not an archive).
fn pending_ttl_ms() -> u64 {
    std::env::var("TELEGRAM_PENDING_TTL_SECS").ok().and_then(|s| s.parse::<u64>().ok()).unwrap_or(1800) * 1000
}

fn spool_file(route: &str) -> PathBuf {
    routes_base().join(route_slug(route)).join("pending.jsonl")
}

/// Reverse of the route naming: `dm:<uid>[:thread]` or `<chat>[:thread]`.
pub(crate) fn parse_route_value(route: &str) -> (String, i64) {
    if let Some(rest) = route.strip_prefix("dm:") {
        let mut it = rest.split(':');
        let chat = it.next().unwrap_or("").to_string();
        return (chat, it.next().and_then(|t| t.parse().ok()).unwrap_or(0));
    }
    match route.rfind(':') {
        Some(i) => (route[..i].to_string(), route[i + 1..].parse().unwrap_or(0)),
        None => (route.to_string(), 0),
    }
}

/// Identity of one inbound frame, for de-duplicating spool against queue.
fn frame_key(f: &Value) -> String {
    let m = &f["params"]["meta"];
    format!(
        "{}|{}|{}",
        m["message_id"].as_str().unwrap_or(""),
        m["chat_id"].as_str().unwrap_or(""),
        m["ts"].as_str().unwrap_or("")
    )
}

/// Persist a frame that has not reached a client yet. The in-memory queue died with the process and
/// the spawn timeout used to drop it outright, so a router restart (or a session that never came up)
/// silently ate the message — including the `attachment_file_id` of a voice note, which the Bot API
/// cannot hand out again (2026-11-14: two voice notes at 19:27 lost this way).
fn spool_append(route: &str, frame: &Value) {
    use std::io::Write;
    let _g = SPOOL.lock().unwrap();
    let f = spool_file(route);
    if let Some(d) = f.parent() {
        let _ = std::fs::create_dir_all(d);
    }
    if let Ok(mut fh) = std::fs::OpenOptions::new().create(true).append(true).open(&f) {
        let line = json!({ "ts": now_ms(), "key": frame_key(frame), "frame": frame });
        let _ = writeln!(fh, "{line}");
    }
}

/// Undelivered frames still worth replaying (younger than the TTL, last 50), oldest first. Expired
/// lines are rewritten out of the file, so a stuck route cannot grow it without bound.
fn spool_load_locked(route: &str) -> Vec<Value> {
    let f = spool_file(route);
    let Ok(text) = std::fs::read_to_string(&f) else { return vec![] };
    let cutoff = now_ms().saturating_sub(pending_ttl_ms());
    let mut keep: Vec<(u64, Value)> = Vec::new();
    let mut expired = 0usize;
    for line in text.lines() {
        let Ok(v) = serde_json::from_str::<Value>(line) else { continue };
        if v["ts"].as_u64().unwrap_or(0) < cutoff {
            expired += 1;
        } else if v["frame"].is_object() {
            keep.push((v["ts"].as_u64().unwrap_or(0), v["frame"].clone()));
        }
    }
    if expired > 0 {
        eprintln!("router: {expired} pending message(s) for {route} expired undelivered");
    }
    if keep.len() > 50 {
        let drop_n = keep.len() - 50;
        eprintln!("router: dropping {drop_n} oldest pending message(s) for {route}");
        keep.drain(0..drop_n);
    }
    keep.sort_by_key(|(ts, _)| *ts);
    let rest: String = keep
        .iter()
        .filter_map(|(ts, fr)| serde_json::to_string(&json!({ "ts": ts, "key": frame_key(fr), "frame": fr })).ok().map(|s| s + "\n"))
        .collect();
    let _ = std::fs::write(&f, rest);
    keep.into_iter().map(|(_, fr)| fr).collect()
}

/// Drop the spool entries that have just been delivered (and empty/deleted files stay out of the way).
fn spool_drop_locked(route: &str, delivered: &HashSet<String>) {
    let f = spool_file(route);
    let Ok(text) = std::fs::read_to_string(&f) else { return };
    let rest: String = text
        .lines()
        .filter(|l| serde_json::from_str::<Value>(l).map(|v| !delivered.contains(v["key"].as_str().unwrap_or(""))).unwrap_or(false))
        .map(|l| format!("{l}\n"))
        .collect();
    if rest.trim().is_empty() {
        let _ = std::fs::remove_file(&f);
    } else {
        let _ = std::fs::write(&f, rest);
    }
}

// ------------------------------------------------------------------ routing

#[derive(Clone, Debug)]
pub struct RouteInfo {
    pub route: String,
    pub chat: String,
    pub thread: i64,
    pub chat_title: Option<String>,
    pub topic_title: Option<String>,
}

impl App {
    /// Telegram tells us a topic's name at creation (`forum_topic_created`, also echoed inside
    /// `reply_to_message` on every later message of that topic) and when it is renamed
    /// (`forum_topic_edited`, our own `topic_rename` frame). Only a rename may replace a name we
    /// already know: the echoed creation name is whatever Telegram picked from the first message
    /// ("Media" for a voice note), and re-learning it undid every rename on the next message, so
    /// `topics.json`/`routes.json` read "Media" again and the topic was re-titled by every new
    /// voice note (2026-12-14).
    fn learn_topic(&self, chat: &str, thread: i64, name: Option<&str>, overwrite: bool) {
        let Some(name) = name else { return };
        if thread == 0 {
            return;
        }
        let mut st = self.st.lock().unwrap();
        let t = thread.to_string();
        let known = st.topics.get(chat).and_then(|c| c.get(&t)).and_then(|v| v.as_str());
        if known == Some(name) {
            return;
        }
        if known.is_some() && !overwrite {
            return;
        }
        let entry = st.topics.entry(chat.to_string()).or_insert_with(|| json!({}));
        entry[&t] = json!(name);
        save_json(&self.cfg.topics_file, &st.topics);
    }

    pub fn info_for(&self, route: &str) -> Option<RouteInfo> {
        let st = self.st.lock().unwrap();
        let v = st.registry.get(route)?;
        let (chat, thread) = parse_route_value(route);
        Some(RouteInfo {
            route: route.to_string(),
            chat,
            thread,
            chat_title: v["title"].as_str().filter(|_| thread == 0).map(|s| s.to_string()),
            topic_title: v["title"].as_str().filter(|_| thread != 0).map(|s| s.to_string()),
        })
    }

    fn route_for(&self, msg: &Value) -> RouteInfo {
        let chat = msg["chat"]["id"].to_string();
        let mut thread = if msg["is_topic_message"].as_bool() == Some(true) { msg["message_thread_id"].as_i64().unwrap_or(0) } else { 0 };
        if thread != 0 && self.st.lock().unwrap().dead_threads.contains(&format!("{chat}:{thread}")) {
            thread = 0; // dissolved topic (Telegram's private-topic regression): use the root session
        }
        // The same creation name rides along in `reply_to_message` on every message of the topic:
        // useful to learn a topic we first saw mid-life, never allowed to overwrite a rename.
        self.learn_topic(&chat, thread, msg["reply_to_message"]["forum_topic_created"]["name"].as_str(), false);
        let topic_title = |app: &App| -> Option<String> {
            if thread == 0 {
                return None;
            }
            app.st.lock().unwrap().topics.get(&chat).and_then(|c| c.get(thread.to_string())).and_then(|v| v.as_str()).map(|s| s.to_string())
        };
        if msg["chat"]["type"].as_str() == Some("private") {
            let uid = msg["from"]["id"].to_string();
            return RouteInfo {
                route: if thread != 0 { format!("dm:{uid}:{thread}") } else { format!("dm:{uid}") },
                chat: chat.clone(),
                thread,
                chat_title: None,
                topic_title: topic_title(self),
            };
        }
        let title = msg["chat"]["title"].as_str().map(|s| s.to_string());
        let tt = if thread != 0 {
            topic_title(self)
        } else if msg["chat"]["is_forum"].as_bool() == Some(true) {
            Some("General".to_string())
        } else {
            None
        };
        RouteInfo { route: format!("{chat}:{thread}"), chat: chat.clone(), thread, chat_title: title, topic_title: tt }
    }

    /// Telegram omits `message_thread_id` on the user message that opens a DM topic; attach that
    /// message to the topic announced just before it. The entry is consumed, so only the opener
    /// binds, and only for a short window after the topic was created.
    fn promote_pending_topic(&self, msg: &Value) -> Option<Value> {
        if msg["chat"]["type"].as_str() != Some("private") {
            return None;
        }
        if msg["message_thread_id"].as_i64().unwrap_or(0) != 0 {
            return None;
        }
        if msg["from"]["is_bot"].as_bool() == Some(true) {
            return None;
        }
        let chat = msg["chat"]["id"].to_string();
        let thread = {
            let mut st = self.st.lock().unwrap();
            let (thread, at) = *st.pending_topic.get(&chat)?;
            st.pending_topic.remove(&chat);
            if thread == 0 || now_ms().saturating_sub(at) > 10 * 60 * 1000 {
                return None;
            }
            thread
        };
        let mut m = msg.clone();
        m["message_thread_id"] = json!(thread);
        m["is_topic_message"] = json!(true);
        Some(m)
    }

    fn touch(&self, info: &RouteInfo) {
        let mut st = self.st.lock().unwrap();
        let connected = st.clients.contains_key(&info.route);
        let prev = st.registry.get(&info.route).cloned().unwrap_or_else(|| json!({}));
        let mut e = prev.as_object().cloned().unwrap_or_default();
        e.insert("chat".into(), json!(info.chat));
        e.insert("thread".into(), json!(info.thread));
        if let Some(t) = info.topic_title.clone().or(info.chat_title.clone()).or_else(|| prev["title"].as_str().map(|s| s.to_string())) {
            e.insert("title".into(), json!(t));
        }
        if let Some(t) = info.chat_title.clone().or_else(|| prev["chatTitle"].as_str().map(|s| s.to_string())) {
            e.insert("chatTitle".into(), json!(t));
        }
        e.insert("lastActive".into(), json!(now_ms()));
        e.insert("connected".into(), json!(connected));
        st.registry.insert(info.route.clone(), Value::Object(e));
        save_json(&self.cfg.routes_file, &st.registry);
    }

    /// Mirror a renamed topic into the registry so `tg-routes` / `tg-ask <title>` / inbound
    /// `topic_title` see it at once, instead of on the next touch().
    fn set_route_title(&self, chat: &str, thread: i64, name: &str) {
        let mut st = self.st.lock().unwrap();
        let keys: Vec<String> = st
            .registry
            .iter()
            .filter(|(_, v)| v["chat"].as_str() == Some(chat) && v["thread"].as_i64() == Some(thread))
            .map(|(k, _)| k.clone())
            .collect();
        for k in keys {
            if let Some(e) = st.registry.get_mut(&k) {
                e["title"] = json!(name);
            }
        }
        save_json(&self.cfg.routes_file, &st.registry);
    }

    fn set_connected(&self, route: &str, on: bool) {
        let mut st = self.st.lock().unwrap();
        if let Some(e) = st.registry.get_mut(route) {
            e["connected"] = json!(on);
            save_json(&self.cfg.routes_file, &st.registry);
        }
    }

    /// Deliver one router frame ({type: inbound|permission, params}) to a client, in the client's wire format.
    fn deliver(c: &Client, frame: &Value) {
        let line = if c.bridge {
            let method = if frame["type"] == "inbound" { "notifications/claude/channel" } else { "notifications/claude/channel/permission" };
            json!({ "jsonrpc": "2.0", "method": method, "params": frame["params"] }).to_string()
        } else {
            frame.to_string()
        };
        let _ = c.tx.send(line);
    }

    pub(crate) fn flush_queue(&self, route: &str) {
        let (c, q) = {
            let mut st = self.st.lock().unwrap();
            let Some(c) = st.clients.get(route).cloned() else { return };
            if c.bridge && !st.ready.contains(route) {
                return; // mcp.rs flushes on notifications/initialized
            }
            (c, st.queues.remove(route).unwrap_or_default())
        };
        let mut sent: HashSet<String> = HashSet::new();
        let _g = SPOOL.lock().unwrap();
        let cutoff = now_ms().saturating_sub(pending_ttl_ms());
        for (queued_at, f) in q {
            if queued_at < cutoff {
                eprintln!("router: 1 queued message for {route} expired undelivered");
                continue;
            }
            sent.insert(frame_key(&f));
            Self::deliver(&c, &f);
        }
        // Replay what a failed spawn, a restart or an earlier disconnect left on disk. This used to
        // be an in-memory queue only, so the 150 s timeout and every restart dropped the message.
        for f in spool_load_locked(route) {
            if sent.insert(frame_key(&f)) {
                Self::deliver(&c, &f);
            }
        }
        spool_drop_locked(route, &sent);
    }

    fn router_dispatch(self: &Arc<Self>, info: &RouteInfo, mut params: Value) {
        {
            let meta = &mut params["meta"];
            meta["route"] = json!(info.route);
            if info.thread != 0 {
                meta["thread_id"] = json!(info.thread.to_string());
            }
            if let Some(t) = &info.chat_title {
                meta["chat_title"] = json!(safe_name(t));
            }
            if let Some(t) = &info.topic_title {
                meta["topic_title"] = json!(safe_name(t));
            }
        }
        self.touch(info);
        self.enqueue_dispatch(info, params);
    }

    /// Hand a frame to this route's serial worker. Enrichment (download + transcription) takes
    /// seconds, so it cannot run inside the poll loop: one voice note would stall every other route.
    /// One worker per route keeps the messages in the order Telegram sent them, which a per-message
    /// `tokio::spawn` would not (a 4 s voice note overtaking the text message behind it).
    fn enqueue_dispatch(self: &Arc<Self>, info: &RouteInfo, params: Value) {
        let route = info.route.clone();
        let tx = {
            let mut st = self.st.lock().unwrap();
            let tx = st.dispatch_tx.entry(route.clone()).or_insert_with(|| {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(RouteInfo, Value)>();
                let app = self.clone();
                tokio::spawn(async move {
                    while let Some((info, mut params)) = rx.recv().await {
                        app.enrich(&info, &mut params).await;
                        app.dispatch_ready(&info, params);
                    }
                });
                tx
            });
            tx.clone()
        };
        // The frame carries its own RouteInfo: re-resolving it from the registry would drop the
        // message whenever a route is not there yet (a brand-new topic before `touch` is written).
        let _ = tx.send((info.clone(), params));
    }

    /// Make an inbound frame self-contained: local paths for what arrived, and words for audio.
    async fn enrich(self: &Arc<Self>, info: &RouteInfo, params: &mut Value) {
        let meta = params["meta"].clone();
        let mut patch = Map::new();
        if let Some(p) = enrich::enrich_attachment(&self.tg, &self.cfg.inbox_dir, &meta, &self.cfg.transcribe_cmd, self.cfg.transcribe_timeout, &self.voice_key, &route_slug(&info.route)).await {
            patch = p;
        }
        if let Some(m) = params["meta"].as_object_mut() {
            for (k, v) in patch {
                m.insert(k, v);
            }
        }
        // `content` is what a harness that ignores meta still shows, so the transcript belongs here:
        // Claude (via tg-bridge), opencode and kelir all display `content`, and the three used to
        // each re-download and re-transcribe a voice note (or hand the session a bare file id).
        let mut text = params["content"].as_str().unwrap_or("").to_string();
        if let Some(t) = params["meta"]["transcript"].as_str() {
            if !t.is_empty() && !text.contains("voice note transcript") {
                text.push_str(&format!("\n\n[voice note transcript]\n{t}"));
            }
        }
        let line = enrich::attachment_line(&params["meta"]);
        if !line.is_empty() && !text.contains(&line) {
            text.push_str(&line);
        }
        params["content"] = json!(text);
        // The transcript is the first real words about this message, and it exists before any session
        // has read it. Name the topic now instead of waiting for the turn to end (2026-12-11): a
        // voice note that opens a DM topic otherwise sat on Telegram's implicit name ("Media") for the
        // whole first answer. Detached: a rename must never hold a message back (audio without a
        // transcript, a text message, a group route and a topic already named all skip it).
        if let Some(t) = params["meta"]["transcript"].as_str().filter(|t| !t.trim().is_empty()) {
            self.name_topic_early(info, t.to_string());
        }
    }

    /// Name a DM topic from a voice note's transcript, a few seconds after the note arrived.
    /// `sync-topic-titles --early` decides whether it may (topic still on a placeholder name), does the
    /// naming and writes the result back, and the turn-end sync keeps its usual job of following the
    /// session title afterwards. Fire-and-forget, one in flight per route.
    fn name_topic_early(self: &Arc<Self>, info: &RouteInfo, transcript: String) {
        if info.thread == 0 || !info.route.starts_with("dm:") {
            return;
        }
        static IN_FLIGHT: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
        let in_flight = IN_FLIGHT.get_or_init(|| Mutex::new(HashSet::new()));
        {
            let mut s = in_flight.lock().unwrap();
            if !s.insert(info.route.clone()) {
                return;
            }
        }
        let script = self.cfg.tg_dir.join("sync-topic-titles");
        let route = info.route.clone();
        tokio::spawn(async move {
            use std::process::Stdio;
            let r = async {
                let mut child = tokio::process::Command::new(&script)
                    .arg(&route)
                    .arg("--early")
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()?;
                if let Some(mut stdin) = child.stdin.take() {
                    let ok = stdin.write_all(transcript.as_bytes()).await;
                    drop(stdin);
                    if ok.is_err() {
                        return Ok::<_, std::io::Error>(String::new());
                    }
                }
                let out = child.wait_with_output().await?;
                Ok(String::from_utf8_lossy(&out.stdout).into_owned())
            }
            .await;
            in_flight.lock().unwrap().remove(&route);
            match r {
                Ok(out) => {
                    if let Some(line) = out.lines().find(|l| l.starts_with("renamed ")) {
                        eprintln!("router: {line} (from the voice note, before the turn)");
                    }
                }
                Err(e) => eprintln!("router: early topic naming for {route} would not start: {e}"),
            }
        });
    }

    /// One short silent line per owner DM message naming the harness, provider and model that is actually
    /// answering (see `status.rs`). Detached and best effort: it never holds a message back, and it is
    /// built only for the verified owner when `route-status.owner` opts the router in, only once per route (the first inbound message of a new topic, claimed durably) and only if it ends up auto-pinned.
    fn announce_status(self: &Arc<Self>, info: &RouteInfo, meta: &Value) {
        let env = status::Env::from_env();
        if !status::is_owner_dm(&env, &info.route, meta) || !status::claim_new_route(&env, &info.route) {
            return;
        }
        let (tg, chat, thread, route) = (self.tg.clone(), info.chat.clone(), info.thread, info.route.clone());
        tokio::spawn(async move {
            // The auto-pin marker (`harness-auto`) is written by spawn-route, after this message was
            // dispatched, so a brand-new route has none yet: wait for it. A manual `harness`, or no marker
            // by the end of the wait (an established route nobody auto-pinned), means no line at all.
            let mut best: Option<status::Status> = None;
            let tries = std::env::var("TELEGRAM_STATUS_WAIT_MS").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(30_000) / 500 + 1;
            for _ in 0..tries {
                if status::is_manual(&env, &route) {
                    return;
                }
                if status::is_auto_pinned(&env, &route) {
                    let (e, r) = (env.clone(), route.clone());
                    let s = tokio::task::spawn_blocking(move || status::resolve(&e, &r)).await.ok().flatten();
                    if s.as_ref().map(|s| s.live).unwrap_or(false) {
                        best = s;
                        break;
                    }
                    best = s.or(best);
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            if status::is_manual(&env, &route) || !status::is_auto_pinned(&env, &route) {
                return;
            }
            let line = best.map(|s| s.line()).unwrap_or_else(|| "↳ harness unknown (not running)".into());
            let mut extra = json!({ "disable_notification": true });
            if thread != 0 {
                extra["message_thread_id"] = json!(thread);
            }
            if let Err(e) = tg.send_message(&chat, &line, extra).await {
                eprintln!("router: status line for {route} not sent: {e}");
            }
        });
    }

    /// Deliver an enriched frame: the path every inbound message took before enrichment moved here.
    fn dispatch_ready(self: &Arc<Self>, info: &RouteInfo, params: Value) {
        {
            let meta = &params["meta"];
            let mut t = params["content"].as_str().unwrap_or("").to_string();
            if let Some(k) = meta["attachment_kind"].as_str() { t = format!("[{k}] {t}"); }
            if meta["image_path"].is_string() { t = format!("[photo] {t}"); }
            log_history(&info.route, "in", meta["user"].as_str().unwrap_or("?"), &t, meta["message_id"].as_str(), meta["ts"].as_str().unwrap_or(""));
        }
        self.announce_status(info, &params["meta"]);
        let frame = json!({ "type": "inbound", "params": params });
        let need_spawn = {
            let mut st = self.st.lock().unwrap();
            if let Some(c) = st.clients.get(&info.route).cloned() {
                if !st.booting.contains(&info.route) && (!c.bridge || st.ready.contains(&info.route)) {
                    drop(st);
                    Self::deliver(&c, &frame);
                    return;
                }
            }
            st.queues.entry(info.route.clone()).or_default().push((now_ms(), frame.clone()));
            !st.spawning.contains_key(&info.route) && !st.booting.contains(&info.route)
        };
        spool_append(&info.route, &frame);
        if need_spawn {
            self.spawn_session(&info);
        }
    }

    fn spawn_session(self: &Arc<Self>, info: &RouteInfo) {
        let Ok(cmd) = std::env::var("TELEGRAM_SPAWN_CMD") else {
            eprintln!("router: no TELEGRAM_SPAWN_CMD, cannot start {}", info.route);
            return;
        };
        eprintln!("router: starting session for {} ({})", info.route, info.topic_title.clone().or(info.chat_title.clone()).unwrap_or("?".into()));
        self.st.lock().unwrap().booting.insert(info.route.clone());
        let title = info.topic_title.clone().or(info.chat_title.clone()).unwrap_or_default();
        let app = self.clone();
        let route = info.route.clone();
        let (chat, thread) = (info.chat.clone(), info.thread);
        let child = tokio::process::Command::new("bash")
            .arg("-c")
            .arg(&cmd)
            .env("TG_ROUTE", &route)
            .env("TG_CHAT", &chat)
            .env("TG_THREAD", thread.to_string())
            .env("TG_TITLE", &title)
            .stdout(std::process::Stdio::null())
            .spawn();
        let app2 = app.clone();
        let route2 = route.clone();
        tokio::spawn(async move {
            if let Ok(mut c) = child {
                let _ = c.wait().await;
            }
            // No settling delay: flush_queue holds frames for a bridge client until mcp.rs marks it ready.
            app2.st.lock().unwrap().booting.remove(&route2);
            app2.flush_queue(&route2);
        });
        let h = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(150)).await;
            let missing = {
                let mut st = app.st.lock().unwrap();
                st.spawning.remove(&route);
                if st.clients.contains_key(&route) {
                    false
                } else {
                    // Keep nothing in memory — the spool already holds these frames and will replay
                    // them when a bridge finally attaches (or after a restart).
                    st.queues.remove(&route);
                    true
                }
            };
            if missing {
                eprintln!("router: session for {route} did not connect in time (message kept pending)");
                let mut extra = json!({});
                if thread != 0 {
                    extra["message_thread_id"] = json!(thread);
                }
                let _ = app.tg.send_message(&chat, "The session for this chat is still starting. Your message is queued and will be answered once it connects — no need to resend.", extra).await;
            }
        });
        self.st.lock().unwrap().spawning.insert(info.route.clone(), h.abort_handle());
    }

    pub fn emit_permission(&self, request_id: &str, behavior: &str) {
        let frame = json!({ "type": "permission", "params": { "request_id": request_id, "behavior": behavior } });
        let targets: Vec<Client> = {
            let mut st = self.st.lock().unwrap();
            let owner = st.perm_owners.remove(request_id);
            match owner.and_then(|o| st.clients.get(&o).cloned()) {
                Some(c) => vec![c],
                None => st.clients.values().cloned().collect(),
            }
        };
        for c in targets {
            Self::deliver(&c, &frame);
        }
    }

    pub fn show_permission_prompt(self: &Arc<Self>, request_id: &str, tool: &str, desc: &str, input: &str) {
        self.st.lock().unwrap().pending_perms.insert(request_id.to_string(), (tool.into(), desc.into(), input.into()));
        let kb = json!({ "inline_keyboard": [[
            { "text": "See more", "callback_data": format!("perm:more:{request_id}") },
            { "text": "✅ Allow", "callback_data": format!("perm:allow:{request_id}") },
            { "text": "❌ Deny", "callback_data": format!("perm:deny:{request_id}") },
        ]]});
        for chat in self.access().allow_from {
            let app = self.clone();
            let kb = kb.clone();
            let text = format!("🔐 Permission: {tool}");
            tokio::spawn(async move {
                if let Err(e) = app.tg.send_message(&chat, &text, json!({ "reply_markup": kb })).await {
                    eprintln!("permission_request send to {chat} failed: {e}");
                }
            });
        }
    }
}

// ------------------------------------------------------------------ inbound updates

struct Attachment {
    kind: &'static str,
    file_id: String,
    size: Option<i64>,
    mime: Option<String>,
    name: Option<String>,
}

fn mentioned(app: &App, msg: &Value, extra: &[String]) -> bool {
    let bot = app.bot_username.lock().unwrap().to_lowercase();
    let ents = msg.get("entities").or(msg.get("caption_entities")).and_then(|e| e.as_array()).cloned().unwrap_or_default();
    let text = msg["text"].as_str().or(msg["caption"].as_str()).unwrap_or("");
    let u16: Vec<u16> = text.encode_utf16().collect();
    for e in &ents {
        match e["type"].as_str() {
            Some("mention") => {
                let (o, l) = (e["offset"].as_u64().unwrap_or(0) as usize, e["length"].as_u64().unwrap_or(0) as usize);
                if let Some(s) = u16.get(o..o + l) {
                    if String::from_utf16_lossy(s).to_lowercase() == format!("@{bot}") {
                        return true;
                    }
                }
            }
            Some("text_mention") => {
                if e["user"]["is_bot"].as_bool() == Some(true) && e["user"]["username"].as_str().map(|u| u.to_lowercase()) == Some(bot.clone()) {
                    return true;
                }
            }
            _ => {}
        }
    }
    if msg["reply_to_message"]["from"]["username"].as_str().map(|u| u.to_lowercase()) == Some(bot.clone()) && !bot.is_empty() {
        return true;
    }
    for p in extra {
        if let Ok(r) = Regex::new(&format!("(?i){p}")) {
            if r.is_match(text).unwrap_or(false) {
                return true;
            }
        }
    }
    false
}

fn gate(app: &App, msg: &Value, access: &Access) -> bool {
    if access.dm_policy == "disabled" || msg["from"].is_null() {
        return false;
    }
    let sender = msg["from"]["id"].to_string();
    match msg["chat"]["type"].as_str() {
        Some("private") => access.allow_from.contains(&sender),
        Some("group") | Some("supergroup") => {
            let Some(p) = access.groups.get(&msg["chat"]["id"].to_string()) else { return false };
            if !p.allow_from.is_empty() && !p.allow_from.contains(&sender) {
                return false;
            }
            !(p.require_mention && !mentioned(app, msg, &access.mention_patterns))
        }
        _ => false,
    }
}

// Bot commands handled here instead of being forwarded as chat. Telegram rejects hyphens in
// registered command names, so the default-harness command is registered as `harness_default` and
// also accepts `/harness-default` typed by hand.
const BOT_COMMANDS: [&str; 9] = ["model", "effort", "compact", "cwd", "harness", "harness_default", "status", "speedtest", "ack"];

// The route key of the DM (or DM topic) a message came from.
fn dm_route(msg: &Value) -> String {
    let sender = msg["from"]["id"].to_string();
    let thread = msg["message_thread_id"].as_i64().unwrap_or(0);
    if thread != 0 { format!("dm:{sender}:{thread}") } else { format!("dm:{sender}") }
}

fn dm_command_ok(app: &App, msg: &Value) -> bool {
    if msg["chat"]["type"].as_str() != Some("private") || msg["from"].is_null() {
        return false;
    }
    let a = app.access();
    a.dm_policy != "disabled" && !(a.dm_policy == "allowlist" && !a.allow_from.contains(&msg["from"]["id"].to_string()))
}

impl App {
    async fn handle_update(self: &Arc<Self>, u: Value) {
        if let Some(cq) = u.get("callback_query") {
            self.handle_callback(cq).await;
        } else if let Some(msg) = u.get("message") {
            self.handle_message(msg).await;
        }
    }

    async fn handle_message(self: &Arc<Self>, msg: &Value) {
        let chat = msg["chat"]["id"].to_string();
        // Diagnostic: the shape of DM updates (topic fields are what decide routing).
        // Enabled only when TELEGRAM_DEBUG_UPDATES is set in the service environment.
        if std::env::var("TELEGRAM_DEBUG_UPDATES").is_ok()
            && msg["chat"]["type"].as_str() == Some("private")
            && msg["from"]["is_bot"].as_bool() != Some(true)
        {
            eprintln!(
                "router: dm msg={} thread={:?} is_topic={:?} topic_created={:?} reply_to={:?}",
                msg["message_id"],
                msg["message_thread_id"],
                msg["is_topic_message"],
                msg.get("forum_topic_created").is_some(),
                msg["reply_to_message"]["message_id"]
            );
        }
        // topic service messages. Telegram sometimes sends the "topic created" notice as its own
        // update and sometimes on the opener itself (with the user's text attached), so only stop
        // here when the message carries no content.
        let has_content = ["text", "caption", "photo", "document", "voice", "audio", "video", "video_note", "sticker", "animation"]
            .iter()
            .any(|k| msg.get(*k).is_some());
        let service = ["forum_topic_created", "forum_topic_edited"].into_iter().find(|k| msg.get(*k).is_some());
        if let Some(key) = service {
            let a = self.access();
            let sender = msg["from"]["id"].to_string();
            let allowed = a.groups.contains_key(&chat) || (msg["chat"]["type"] == "private" && a.allow_from.contains(&sender));
            if allowed {
                let thread = if key == "forum_topic_created" { msg["message_thread_id"].as_i64().or(msg["message_id"].as_i64()) } else { msg["message_thread_id"].as_i64() };
                self.learn_topic(&chat, thread.unwrap_or(0), msg[key]["name"].as_str(), key == "forum_topic_edited");
                // Telegram DM topics: a user message that starts a topic arrives as a
                // thread-less message right after this service update. Remember the new
                // topic so promote_pending_topic() can attach the opener to it.
                if key == "forum_topic_created" {
                    if let Some(t) = thread.filter(|t| *t != 0) {
                        self.st.lock().unwrap().pending_topic.insert(chat.clone(), (t, now_ms()));
                    }
                }
            }
            if !has_content {
                return;
            }
            // The opener carried its own thread id (nothing to promote), so drop the pending
            // entry to keep a later root message from being attached to this topic.
            self.st.lock().unwrap().pending_topic.remove(&chat);
        }
        // An opener whose thread id Telegram omitted (DM topics): route it as the topic it
        // created instead of falling back to the chat's root session.
        let promoted;
        let msg = match self.promote_pending_topic(msg) {
            Some(m) => {
                promoted = m;
                eprintln!(
                    "router: attached opener {} to new topic {} in {}",
                    promoted["message_id"], promoted["message_thread_id"], chat
                );
                &promoted
            }
            None => msg,
        };
        // bot commands (DM only; silently consumed elsewhere). Telegram only turns [a-z0-9_]+ first
        // words into bot_command entities, so a hyphenated /harness-default arrives as plain text:
        // match the first word ourselves and normalise '-' to '_'.
        if let Some(text) = msg["text"].as_str().filter(|t| t.starts_with('/')) {
            let word = text.split_whitespace().next().unwrap_or("");
            let name = word.trim_start_matches('/').split('@').next().unwrap_or("").to_lowercase().replace('-', "_");
            if BOT_COMMANDS.contains(&name.as_str()) {
                if dm_command_ok(self, msg) {
                    self.handle_command(&name, msg).await;
                }
                return;
            }
        }
        if let Some(t) = msg["text"].as_str() {
            self.handle_inbound(msg, t.to_string(), None).await;
        } else if let Some(photos) = msg["photo"].as_array() {
            let cap = msg["caption"].as_str().unwrap_or("(photo)").to_string();
            let best = photos.last().cloned().unwrap_or(Value::Null);
            // No download here: `enrich` does it on the route's worker, so a slow file never stalls
            // the poll loop and every harness gets `image_path` without doing its own getFile.
            let att = Attachment { kind: "photo", file_id: best["file_id"].as_str().unwrap_or("").into(), size: best["file_size"].as_i64(), mime: Some("image/jpeg".into()), name: None };
            self.handle_inbound(msg, cap, Some(att)).await;
        } else if let Some(d) = msg.get("document") {
            let name = d["file_name"].as_str().map(safe_name);
            let text = msg["caption"].as_str().map(|s| s.to_string()).unwrap_or_else(|| format!("(document: {})", name.clone().unwrap_or("file".into())));
            let att = Attachment { kind: "document", file_id: d["file_id"].as_str().unwrap_or("").into(), size: d["file_size"].as_i64(), mime: d["mime_type"].as_str().map(|s| s.into()), name };
            self.handle_inbound(msg, text, Some(att)).await;
        } else if let Some(v) = msg.get("voice") {
            let text = msg["caption"].as_str().unwrap_or("(voice message)").to_string();
            let att = Attachment { kind: "voice", file_id: v["file_id"].as_str().unwrap_or("").into(), size: v["file_size"].as_i64(), mime: v["mime_type"].as_str().map(|s| s.into()), name: None };
            self.handle_inbound(msg, text, Some(att)).await;
        } else if let Some(a) = msg.get("audio") {
            let name = a["file_name"].as_str().map(safe_name);
            let title = a["title"].as_str().map(safe_name);
            let text = msg["caption"].as_str().map(|s| s.to_string()).unwrap_or_else(|| format!("(audio: {})", title.or(name.clone()).unwrap_or("audio".into())));
            let att = Attachment { kind: "audio", file_id: a["file_id"].as_str().unwrap_or("").into(), size: a["file_size"].as_i64(), mime: a["mime_type"].as_str().map(|s| s.into()), name };
            self.handle_inbound(msg, text, Some(att)).await;
        } else if let Some(v) = msg.get("video") {
            let text = msg["caption"].as_str().unwrap_or("(video)").to_string();
            let att = Attachment { kind: "video", file_id: v["file_id"].as_str().unwrap_or("").into(), size: v["file_size"].as_i64(), mime: v["mime_type"].as_str().map(|s| s.into()), name: v["file_name"].as_str().map(safe_name) };
            self.handle_inbound(msg, text, Some(att)).await;
        } else if let Some(v) = msg.get("video_note") {
            let att = Attachment { kind: "video_note", file_id: v["file_id"].as_str().unwrap_or("").into(), size: v["file_size"].as_i64(), mime: None, name: None };
            self.handle_inbound(msg, "(video note)".into(), Some(att)).await;
        } else if let Some(s) = msg.get("sticker") {
            let emoji = s["emoji"].as_str().map(|e| format!(" {e}")).unwrap_or_default();
            let att = Attachment { kind: "sticker", file_id: s["file_id"].as_str().unwrap_or("").into(), size: s["file_size"].as_i64(), mime: None, name: None };
            self.handle_inbound(msg, format!("(sticker{emoji})"), Some(att)).await;
        }
    }

    async fn handle_inbound(self: &Arc<Self>, msg: &Value, text: String, att: Option<Attachment>) {
        let access = self.access();
        if !gate(self, msg, &access) {
            return;
        }
        let chat_id = msg["chat"]["id"].to_string();
        let msg_id = msg["message_id"].as_i64();
        let thread_id = if msg["is_topic_message"].as_bool() == Some(true) { msg["message_thread_id"].as_i64() } else { None };
        let info = self.route_for(msg);

        static PERM: OnceLock<Regex> = OnceLock::new();
        if let Ok(Some(c)) = re(&PERM, r"(?i)^\s*(y|yes|n|no)\s+([a-km-z]{5})\s*$").captures(&text) {
            let yes = c[1].to_lowercase().starts_with('y');
            self.emit_permission(&c[2].to_lowercase(), if yes { "allow" } else { "deny" });
            if let Some(m) = msg_id {
                let (tg, ch) = (self.tg.clone(), chat_id.clone());
                tokio::spawn(async move {
                    let _ = tg.react(&ch, m, Some(if yes { "✅" } else { "❌" })).await;
                });
            }
            return;
        }

        // typing indicator + ack reactions (fire and forget)
        {
            let (tg, ch) = (self.tg.clone(), chat_id.clone());
            let mut b = json!({ "chat_id": ch, "action": "typing" });
            if let Some(t) = thread_id {
                b["message_thread_id"] = json!(t);
            }
            tokio::spawn(async move {
                let _ = tg.call("sendChatAction", b).await;
            });
        }
        if let (Some(e), Some(m)) = (access.ack_reaction.clone(), msg_id) {
            let (tg, ch) = (self.tg.clone(), chat_id.clone());
            tokio::spawn(async move {
                let _ = tg.react(&ch, m, Some(&e)).await;
            });
        }
        if msg["chat"]["type"] == "private" {
            if let Some(m) = msg_id {
                self.st.lock().unwrap().pending_ack.entry(info.route.clone()).or_default().push((chat_id.clone(), m));
                let (tg, ch) = (self.tg.clone(), chat_id.clone());
                tokio::spawn(async move {
                    let _ = tg.react(&ch, m, Some("👀")).await;
                });
            }
        }

        let reply_to = msg.get("reply_to_message").filter(|r| r.get("forum_topic_created").is_none());
        let reply_text = reply_to
            .map(|r| {
                let t = r["text"].as_str().or(r["caption"].as_str()).unwrap_or("");
                let t: String = t.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(400).collect();
                if !t.is_empty() {
                    t
                } else if r.get("photo").is_some() {
                    "[photo]".into()
                } else if r.get("voice").is_some() {
                    "[voice]".into()
                } else if r.get("document").is_some() {
                    "[document]".into()
                } else {
                    String::new()
                }
            })
            .unwrap_or_default();

        let from = &msg["from"];
        let mut meta = Map::new();
        meta.insert("chat_id".into(), json!(chat_id));
        if let Some(m) = msg_id {
            meta.insert("message_id".into(), json!(m.to_string()));
        }
        if let Some(t) = thread_id {
            meta.insert("thread_id".into(), json!(t.to_string()));
        }
        meta.insert("user".into(), json!(from["username"].as_str().map(|s| s.to_string()).unwrap_or_else(|| from["id"].to_string())));
        meta.insert("user_id".into(), json!(from["id"].to_string()));
        meta.insert("ts".into(), json!(iso(msg["date"].as_i64().unwrap_or(0))));
        if let Some(r) = reply_to {
            meta.insert("reply_to_message_id".into(), json!(r["message_id"].to_string()));
            if !r["from"].is_null() {
                meta.insert("reply_to_user".into(), json!(r["from"]["username"].as_str().map(|s| s.to_string()).unwrap_or_else(|| r["from"]["id"].to_string())));
            }
            if !reply_text.is_empty() {
                meta.insert("reply_to_text".into(), json!(reply_text));
            }
        }
        if let Some(a) = att {
            meta.insert("attachment_kind".into(), json!(a.kind));
            meta.insert("attachment_file_id".into(), json!(a.file_id));
            if let Some(s) = a.size {
                meta.insert("attachment_size".into(), json!(s.to_string()));
            }
            if let Some(m) = a.mime {
                meta.insert("attachment_mime".into(), json!(m));
            }
            if let Some(n) = a.name {
                meta.insert("attachment_name".into(), json!(n));
            }
        }
        // Group context: the exact member count, and names for a group of four or fewer.
        if msg["chat"]["type"].as_str() != Some("private") {
            if let Some(n) = from["username"].as_str().or_else(|| from["first_name"].as_str()) {
                self.note_speaker(&chat_id, &safe_name(n));
            }
            if let Some(line) = self.members_line(&chat_id).await {
                meta.insert("members".into(), json!(line));
            }
        }
        self.router_dispatch(&info, json!({ "content": text, "meta": Value::Object(meta) }));
    }

    async fn handle_command(self: &Arc<Self>, name: &str, msg: &Value) {
        let chat = msg["chat"]["id"].to_string();
        let mut extra = json!({});
        if let Some(t) = msg["message_thread_id"].as_i64().filter(|t| *t != 0) {
            extra["message_thread_id"] = json!(t);
        }
        if name == "compact" {
            let out = self.run_script(&self.cfg.tg_dir.join("compact"), &[dm_route(msg)]).await.unwrap_or_else(|_| "failed".into());
            let _ = self.tg.send_message(&chat, &format!("Compact: {out}"), extra).await;
        } else if name == "harness" || name == "harness_default" {
            // /harness is this topic only; /harness-default is the fallback for routes with no choice.
            let script = self.cfg.tg_dir.join("harness");
            let route = dm_route(msg);
            let is_default = name == "harness_default";
            let arg = msg["text"]
                .as_str()
                .unwrap_or("")
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_lowercase()
                .replace('-', "_");
            if arg.is_empty() {
                let (current, text) = if is_default {
                    let cur = self.run_script(&script, &["chat-default".to_string(), route.clone()]).await.unwrap_or_else(|_| "unknown".into());
                    let text = format!("Default harness for this chat: {cur}. Pick the app new topics here start on:");
                    (cur, text)
                } else {
                    let cur = self.run_script(&script, &["show".to_string(), route]).await.unwrap_or_else(|_| "unknown".into());
                    let text = format!("Harness for this topic: {cur}. Pick the app that backs this session:");
                    (cur, text)
                };
                extra["reply_markup"] = json!({ "inline_keyboard": self.harness_rows(&current, is_default).await });
                let _ = self.tg.send_message(&chat, &text, extra).await;
            } else if is_default {
                let out = self.run_script(&script, &["chat-default".to_string(), route, arg]).await.unwrap_or_else(|_| "failed (unknown harness?)".into());
                let _ = self.tg.send_message(&chat, &format!("Default harness: {out}"), extra).await;
            } else {
                let out = self.run_script(&script, &["set".to_string(), route, arg]).await.unwrap_or_else(|_| "failed (unknown harness?)".into());
                let _ = self.tg.send_message(&chat, &format!("Harness: {out}"), extra).await;
            }
        } else if name == "model" || name == "effort" {
            let rows = self.choice_rows(&dm_route(msg), name).await;
            if rows.is_empty() {
                // Effort is a Claude Code flag and, for opencode, a per-model variant list that the
                // model may simply not have (kimi-k3.1-pro: low/high/max; elorian/glimpse: thinking).
                let text = if name == "effort" {
                    "No effort levels for this session's model. Pick one with /model, or use this model as it is."
                } else {
                    "Could not list models (is the opencode server up?)."
                };
                let _ = self.tg.send_message(&chat, text, extra).await;
            } else {
                let what = if name == "effort" { "Effort" } else { "Model" };
                extra["reply_markup"] = json!({ "inline_keyboard": rows });
                let _ = self.tg.send_message(&chat, &format!("{what} for this topic's session:"), extra).await;
            }
        } else if name == "status" {
            let text = match self.dashboard("/api/brief", false, 15).await {
                Ok(v) => v["text"].as_str().unwrap_or("dashboard returned no text").to_string(),
                Err(e) => format!("Dashboard unreachable: {e}"),
            };
            let _ = self.tg.send_message(&chat, &text, extra).await;
        } else if name == "speedtest" {
            let want = msg["text"].as_str().unwrap_or("").split_whitespace().nth(1).unwrap_or("semar").to_lowercase();
            let host = ["semar", "bagong", "kresna"].iter().find(|h| **h == want).copied().unwrap_or("semar");
            let _ = self.tg.send_message(&chat, &format!("Running speedtest on {host} (up to a minute)…"), extra.clone()).await;
            let text = match self.dashboard(&format!("/api/speedtest/run/{host}"), true, 120).await {
                Ok(v) if v["error"].as_str().is_some() => format!("{host} speedtest failed: {}", v["error"].as_str().unwrap_or("unknown error")),
                Ok(v) => {
                    let n = |k: &str, unit: &str| v[k].as_f64().map(|x| format!("{x:.1}{unit}")).unwrap_or_else(|| "–".into());
                    format!("{host}: ↓ {} ↑ {} · {} ms ping", n("download_mbps", ""), n("upload_mbps", ""), n("ping_ms", ""))
                }
                Err(e) => format!("{host} speedtest failed: {e}"),
            };
            let _ = self.tg.send_message(&chat, &text, extra).await;
        } else if name == "ack" {
            // Keys are the alert keys shown by /status (disk-kresna, n8n-silent-…), so
            // anything outside that alphabet is dropped rather than sent as a query.
            let key: Option<String> = msg["text"]
                .as_str()
                .unwrap_or("")
                .split_whitespace()
                .nth(1)
                .map(|s| s.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_').collect())
                .filter(|s: &String| !s.is_empty());
            let path = match &key {
                Some(k) => format!("/api/alerts/ack?key={k}"),
                None => "/api/alerts/ack".to_string(),
            };
            let text = match self.dashboard(&path, true, 15).await {
                Ok(v) => {
                    let acked: Vec<String> = v["acked"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect()).unwrap_or_default();
                    let until = v["until_local"].as_str().unwrap_or("later");
                    if !acked.is_empty() {
                        format!("Acked until {until}: {}", acked.join(", "))
                    } else if let Some(k) = &key {
                        format!("Nothing firing as '{k}'. /status lists the active keys.")
                    } else {
                        "Nothing is firing — no alerts to ack.".to_string()
                    }
                }
                Err(e) => format!("Ack failed: {e}"),
            };
            let _ = self.tg.send_message(&chat, &text, extra).await;
        } else {
            let script = self.cfg.tg_dir.join("list-cwds");
            let rows: Vec<Vec<String>> = match tokio::time::timeout(Duration::from_secs(10), tokio::process::Command::new(&script).output()).await {
                Ok(Ok(o)) => String::from_utf8_lossy(&o.stdout).trim().lines().filter(|l| !l.is_empty()).map(|l| l.split('\t').map(|s| s.to_string()).collect()).collect(),
                _ => vec![],
            };
            let home = std::env::var("HOME").unwrap_or_default();
            let mut kb: Vec<Value> = rows
                .iter()
                .filter(|r| r.len() >= 3)
                .map(|r| json!([{ "text": format!("{} ({})", r[1], r[2].replace(&home, "~")), "callback_data": format!("cwd:{}", r[0]) }]))
                .collect();
            kb.push(json!([{ "text": "default (~/pi-life)", "callback_data": "cwd:default" }]));
            extra["reply_markup"] = json!({ "inline_keyboard": kb });
            let _ = self.tg.send_message(&chat, "Move this topic's session to which working dir? It restarts the session (transcript is carried over).", extra).await;
        }
    }

    async fn run_script(&self, script: &PathBuf, args: &[String]) -> Result<String, ()> {
        let o = tokio::time::timeout(Duration::from_secs(20), tokio::process::Command::new(script).args(args).output()).await.map_err(|_| ())?.map_err(|_| ())?;
        if o.status.success() { Ok(String::from_utf8_lossy(&o.stdout).trim().to_string()) } else { Err(()) }
    }

    // The homelab dashboard owns the numbers, so /status just prints what /api/brief
    // gives it and /speedtest asks the dashboard to run the test. Formatting lives in
    // app/brief.py on kresna, not here: no router rebuild to change a line.
    async fn dashboard(&self, path: &str, post: bool, secs: u64) -> Result<Value, String> {
        let base = std::env::var("HOMELAB_DASHBOARD_URL").unwrap_or_else(|_| "https://home.nase-herring.ts.net".into());
        let url = format!("{}{}", base.trim_end_matches('/'), path);
        let c = reqwest::Client::builder().timeout(Duration::from_secs(secs)).build().map_err(|e| e.to_string())?;
        let req = if post { c.post(&url) } else { c.get(&url) };
        let r = req.send().await.map_err(|e| e.to_string())?;
        let status = r.status();
        let v: Value = r.json().await.map_err(|e| format!("bad response: {e}"))?;
        if !status.is_success() {
            return Err(v["detail"].as_str().map(|s| s.to_string()).unwrap_or_else(|| format!("HTTP {status}")));
        }
        Ok(v)
    }

    // One button per supported harness, current one bulleted. `is_default` decides whether a tap
    // switches this topic (hrn) or the fallback for new topics (hrd).
    async fn harness_rows(&self, current: &str, is_default: bool) -> Vec<Vec<Value>> {
        let out = self.run_script(&self.cfg.tg_dir.join("harness"), &["list".to_string()]).await.unwrap_or_default();
        let cb = if is_default { "hrd" } else { "hrn" };
        out.lines()
            .filter_map(|l| {
                let mut it = l.split('\t');
                let name = it.next()?;
                let label = it.next().unwrap_or(name);
                let text = if name == current { format!("• {label}") } else { label.to_string() };
                Some(vec![json!({ "text": text, "callback_data": format!("{cb}:{name}") })])
            })
            .collect()
    }

    // The choices are harness-dependent (claude names vs opencode provider/model), so a script lists
    // them: group, label, kind, value — one button per line, same group = same row. `kind` picks the
    // /model or /effort half.
    async fn choice_rows(&self, route: &str, kind: &str) -> Vec<Vec<Value>> {
        let out = self
            .run_script(&self.cfg.tg_dir.join("model-choices"), &[route.to_string()])
            .await
            .unwrap_or_default();
        let mut rows: Vec<Vec<Value>> = vec![];
        let mut groups: Vec<&str> = vec![];
        for line in out.lines() {
            let f: Vec<&str> = line.split('\t').collect();
            if f.len() < 4 || f[2] != kind {
                continue;
            }
            let (group, label, kind, value) = (f[0], f[1], f[2], f[3]);
            let button = json!({ "text": label, "callback_data": format!("mdl:{kind}:{value}") });
            match groups.iter().position(|g| *g == group) {
                Some(i) => rows[i].push(button),
                None => {
                    groups.push(group);
                    rows.push(vec![button]);
                }
            }
        }
        rows
    }

    async fn handle_callback(self: &Arc<Self>, cq: &Value) {
        let data = cq["data"].as_str().unwrap_or("").to_string();
        let id = cq["id"].clone();
        let sender = cq["from"]["id"].to_string();
        let answer = |text: Option<String>| {
            let tg = self.tg.clone();
            let mut b = json!({ "callback_query_id": id });
            if let Some(t) = text {
                b["text"] = json!(t);
            }
            async move {
                let _ = tg.call("answerCallbackQuery", b).await;
            }
        };
        let chat = cq["message"]["chat"]["id"].to_string();
        let mid = cq["message"]["message_id"].clone();
        let edit = |text: String, kb: Option<Value>| {
            let tg = self.tg.clone();
            let mut b = json!({ "chat_id": chat, "message_id": mid, "text": text });
            if let Some(k) = kb {
                b["reply_markup"] = k;
            }
            async move {
                let _ = tg.call("editMessageText", b).await;
            }
        };
        let thread = cq["message"]["message_thread_id"].as_i64().unwrap_or(0);
        let route = if thread != 0 { format!("dm:{sender}:{thread}") } else { format!("dm:{sender}") };
        let home = std::env::var("HOME").unwrap_or_default();

        static CWD: OnceLock<Regex> = OnceLock::new();
        static MDL: OnceLock<Regex> = OnceLock::new();
        static HRN: OnceLock<Regex> = OnceLock::new();
        static PERM: OnceLock<Regex> = OnceLock::new();
        if let Ok(Some(c)) = re(&CWD, r"^cwd:(\w+)$").captures(&data) {
            if !self.access().allow_from.contains(&sender) {
                answer(Some("Not authorized.".into())).await;
                return;
            }
            match self.run_script(&self.cfg.tg_dir.join("set-cwd"), &[route, c[1].to_string()]).await {
                Ok(dir) => {
                    answer(Some("Restarting there…".into())).await;
                    edit(format!("Working dir → {}. Restarting the session; send a message in ~30s if it is quiet.", dir.replace(&home, "~")), None).await;
                }
                Err(_) => answer(Some("Failed (workspace gone?).".into())).await,
            }
            return;
        }
        if let Ok(Some(c)) = re(&MDL, r"^mdl:(model|effort):([\w./-]+)$").captures(&data) {
            if !self.access().allow_from.contains(&sender) {
                answer(Some("Not authorized.".into())).await;
                return;
            }
            let script = std::env::var("TELEGRAM_MODEL_CMD").map(PathBuf::from).unwrap_or_else(|_| self.cfg.tg_dir.join("set-model"));
            match self.run_script(&script, &[route, c[1].to_string(), c[2].to_string()]).await {
                Ok(out) => {
                    answer(Some(format!("{} = {}: {}", &c[1], &c[2], out))).await;
                    edit(format!("{} → {} ({})", &c[1], &c[2], out), None).await;
                }
                Err(_) => answer(Some("Failed to set.".into())).await,
            }
            return;
        }
        if let Ok(Some(c)) = re(&HRN, r"^(hrn|hrd):([a-z]+)$").captures(&data) {
            if !self.access().allow_from.contains(&sender) {
                answer(Some("Not authorized.".into())).await;
                return;
            }
            let is_default = &c[1] == "hrd";
            let name = c[2].to_string();
            let args = if is_default {
                vec!["chat-default".to_string(), route.clone(), name.clone()]
            } else {
                vec!["set".to_string(), route.clone(), name.clone()]
            };
            match self.run_script(&self.cfg.tg_dir.join("harness"), &args).await {
                Ok(out) => {
                    answer(Some(format!("Harness → {name}"))).await;
                    edit(format!("{} → {out}", if is_default { "Default harness" } else { "Harness" }), None).await;
                }
                Err(_) => answer(Some("Failed to set harness.".into())).await,
            }
            return;
        }
        let Ok(Some(m)) = re(&PERM, r"^perm:(allow|deny|more):([a-km-z]{5})$").captures(&data) else {
            answer(None).await;
            return;
        };
        if !self.access().allow_from.contains(&sender) {
            answer(Some("Not authorized.".into())).await;
            return;
        }
        let (behavior, request_id) = (m[1].to_string(), m[2].to_string());
        if behavior == "more" {
            let details = self.st.lock().unwrap().pending_perms.get(&request_id).cloned();
            let Some((tool, desc, input)) = details else {
                answer(Some("Details no longer available.".into())).await;
                return;
            };
            let pretty = serde_json::from_str::<Value>(&input).ok().and_then(|v| serde_json::to_string_pretty(&v).ok()).unwrap_or(input);
            let kb = json!({ "inline_keyboard": [[
                { "text": "✅ Allow", "callback_data": format!("perm:allow:{request_id}") },
                { "text": "❌ Deny", "callback_data": format!("perm:deny:{request_id}") },
            ]]});
            edit(format!("🔐 Permission: {tool}\n\ntool_name: {tool}\ndescription: {desc}\ninput_preview:\n{pretty}"), Some(kb)).await;
            answer(None).await;
            return;
        }
        self.emit_permission(&request_id, &behavior);
        self.st.lock().unwrap().pending_perms.remove(&request_id);
        let label = if behavior == "allow" { "✅ Allowed" } else { "❌ Denied" };
        answer(Some(label.into())).await;
        if let Some(t) = cq["message"]["text"].as_str().filter(|t| !t.is_empty()) {
            edit(format!("{t}\n\n{label}"), None).await;
        }
    }
}

// ------------------------------------------------------------------ socket server

impl App {
    async fn serve_conn(self: Arc<Self>, stream: tokio::net::UnixStream) {
        let conn = {
            let mut st = self.st.lock().unwrap();
            st.next_conn += 1;
            st.next_conn
        };
        let (rd, mut wr) = stream.into_split();
        let (tx, mut rx) = unbounded_channel::<String>();
        let writer = tokio::spawn(async move {
            while let Some(l) = rx.recv().await {
                if wr.write_all(l.as_bytes()).await.is_err() || wr.write_all(b"\n").await.is_err() {
                    break;
                }
            }
            let _ = wr.shutdown().await;
        });
        let mut lines = BufReader::new(rd).lines();
        let mut route: Option<String> = None;
        let mut mcp_session: Option<Arc<mcp::Session>> = None;
        let mut owner = false;
        while let Ok(Some(line)) = lines.next_line().await {
            let Ok(f) = serde_json::from_str::<Value>(&line) else { continue };
            if let Some(s) = &mcp_session {
                s.handle(&self, f);
                continue;
            }
            match f["type"].as_str() {
                Some("bridge") if f["route"].is_string() => {
                    let r = f["route"].as_str().unwrap().to_string();
                    let admin = f["admin"].as_bool() == Some(true);
                    mcp_session = Some(Arc::new(mcp::Session::new(r.clone(), admin, tx.clone())));
                    route = Some(r.clone());
                    let first = {
                        let mut st = self.st.lock().unwrap();
                        if st.clients.contains_key(&r) {
                            false
                        } else {
                            st.ready.remove(&r);
                            st.clients.insert(r.clone(), Client { conn, tx: tx.clone(), bridge: true });
                            true
                        }
                    };
                    owner = first;
                    if first {
                        self.attach_done(&r, "bridge");
                    } else {
                        eprintln!("router: duplicate bridge for {r} attached without inbound");
                    }
                }
                Some("hello") if f["route"].is_string() => {
                    let r = f["route"].as_str().unwrap().to_string();
                    let dup = {
                        let mut st = self.st.lock().unwrap();
                        if st.clients.contains_key(&r) {
                            true
                        } else {
                            st.clients.insert(r.clone(), Client { conn, tx: tx.clone(), bridge: false });
                            false
                        }
                    };
                    if dup {
                        eprintln!("router: duplicate client for {r} rejected");
                        break;
                    }
                    route = Some(r.clone());
                    owner = true;
                    self.attach_done(&r, "client");
                }
                // A topic renamed by something other than Telegram (sync-topic-titles renames DM topics to
                // their session title): without this the router keeps the name it learned at creation and
                // writes it back over routes.json on the next touch(), so `tg-routes` and a route's
                // topic_title stayed "Media" while the real topic was called something else (2026-11-14).
                Some("topic_rename") if f["chat"].is_string() && f["name"].is_string() => {
                    let chat = f["chat"].as_str().unwrap_or_default().to_string();
                    let thread = f["thread"].as_i64().or_else(|| f["thread"].as_str().and_then(|s| s.parse::<i64>().ok())).unwrap_or(0);
                    let name = f["name"].as_str().unwrap_or_default().to_string();
                    if !chat.is_empty() && !name.is_empty() {
                        self.learn_topic(&chat, thread, Some(&name), true);
                        self.set_route_title(&chat, thread, &name);
                    }
                    break;
                }
                Some("turn_done") if f["route"].is_string() => {
                    let r = f["route"].as_str().unwrap().to_string();
                    let list = self.st.lock().unwrap().pending_ack.remove(&r).unwrap_or_default();
                    for (chat, m) in list {
                        let tg = self.tg.clone();
                        tokio::spawn(async move {
                            let _ = tg.react(&chat, m, None).await;
                        });
                    }
                    // The turn is the one moment the session title is final, so this is where a topic
                    // is renamed — every harness reports it (Claude and opencode send this frame, kelir's
                    // channel session sends it through its shim). The timer stays as the safety net for
                    // a frame that never arrived and for a title changed by hand.
                    self.sync_topic_title(&r);
                    break;
                }
                Some("reacted") if route.is_some() => {
                    let (chat, m) = (f["chat_id"].to_string().trim_matches('"').to_string(), f["message_id"].as_str().and_then(|s| s.parse::<i64>().ok()).or(f["message_id"].as_i64()).unwrap_or(0));
                    self.clear_ack(route.as_ref().unwrap(), &chat, m);
                }
                Some("perm_request") if route.is_some() => {
                    let p = &f["params"];
                    let rid = p["request_id"].as_str().unwrap_or("").to_string();
                    self.st.lock().unwrap().perm_owners.insert(rid.clone(), route.clone().unwrap());
                    self.show_permission_prompt(&rid, p["tool_name"].as_str().unwrap_or(""), p["description"].as_str().unwrap_or(""), p["input_preview"].as_str().unwrap_or(""));
                }
                _ => {}
            }
        }
        // disconnected
        if let Some(r) = route {
            let removed = {
                let mut st = self.st.lock().unwrap();
                if owner && st.clients.get(&r).map(|c| c.conn) == Some(conn) {
                    st.clients.remove(&r);
                    st.ready.remove(&r);
                    true
                } else {
                    false
                }
            };
            if removed {
                self.set_connected(&r, false);
                eprintln!("router: client for {r} disconnected");
            }
        }
        drop(tx);
        writer.abort();
    }

    fn attach_done(&self, route: &str, kind: &str) {
        let t = self.st.lock().unwrap().spawning.remove(route);
        if let Some(t) = t {
            t.abort();
        }
        self.set_connected(route, true);
        eprintln!("router: {kind} connected for {route}");
        if !self.st.lock().unwrap().booting.contains(route) {
            self.flush_queue(route);
        }
    }

    /// Rename this route's topic from its session title, right after the turn instead of at the next
    /// 2-minute sweep. `sync-topic-titles` is a full scan of ~700 routes (12 s), which is why it only
    /// ran on a timer; with the route key it reads one route in under a second. Fire-and-forget: a
    /// rename must never delay a turn or fail one.
    fn sync_topic_title(&self, route: &str) {
        {
            let mut st = self.st.lock().unwrap();
            let last = st.title_sync_at.get(route).copied().unwrap_or(0);
            if now_ms().saturating_sub(last) < 20_000 {
                return;
            }
            st.title_sync_at.insert(route.to_string(), now_ms());
        }
        let script = self.cfg.tg_dir.join("sync-topic-titles");
        let route = route.to_string();
        tokio::spawn(async move {
            // A kelir/opencode session sets its title after the answer; a beat is cheaper than polling.
            tokio::time::sleep(Duration::from_secs(1)).await;
            match tokio::process::Command::new(&script).arg(&route).output().await {
                Ok(o) if o.status.success() => {
                    let out = String::from_utf8_lossy(&o.stdout);
                    if let Some(line) = out.lines().find(|l| l.starts_with("renamed ")) {
                        eprintln!("router: {line}");
                    }
                }
                Ok(o) => eprintln!("router: topic rename for {route} failed ({}): {}", o.status, String::from_utf8_lossy(&o.stderr).trim()),
                Err(e) => eprintln!("router: topic rename for {route} would not start: {e}"),
            }
        });
    }

    pub fn clear_ack(&self, route: &str, chat: &str, msg: i64) {
        let mut st = self.st.lock().unwrap();
        if let Some(l) = st.pending_ack.get_mut(route) {
            l.retain(|(c, m)| !(c == chat && *m == msg));
        }
    }
}

// ------------------------------------------------------------------ main

fn load_env_file(path: &PathBuf) {
    let Ok(s) = std::fs::read_to_string(path) else { return };
    for l in s.lines() {
        if let Some((k, v)) = l.split_once('=') {
            if k.chars().all(|c| c.is_alphanumeric() || c == '_') && !k.is_empty() && std::env::var_os(k).is_none() {
                std::env::set_var(k, v);
            }
        }
    }
}

fn main() {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
    rt.block_on(run());
}

async fn run() {
    let home = PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".into()));
    let state_dir = std::env::var("TELEGRAM_STATE_DIR").map(PathBuf::from).unwrap_or_else(|_| {
        std::env::var("CLAUDE_CONFIG_DIR").map(PathBuf::from).unwrap_or_else(|_| home.join(".claude")).join("channels").join("telegram")
    });
    let _ = std::fs::create_dir_all(&state_dir);
    load_env_file(&state_dir.join(".env"));
    let Ok(token) = std::env::var("TELEGRAM_BOT_TOKEN") else {
        eprintln!("telegram channel: TELEGRAM_BOT_TOKEN required (set in {}/.env)", state_dir.display());
        std::process::exit(1);
    };
    let api_root = std::env::var("TELEGRAM_API_ROOT").unwrap_or_else(|_| "https://api.telegram.org".into());
    let access_file = state_dir.join("access.json");
    let is_static = std::env::var("TELEGRAM_ACCESS_MODE").as_deref() == Ok("static");
    let cfg = Cfg {
        inbox_dir: state_dir.join("inbox"),
        sock: std::env::var("TELEGRAM_ROUTER_SOCK").map(PathBuf::from).unwrap_or_else(|_| state_dir.join("router.sock")),
        topics_file: state_dir.join("topics.json"),
        routes_file: std::env::var("TELEGRAM_ROUTES_FILE").map(PathBuf::from).unwrap_or_else(|_| state_dir.join("routes.json")),
        access_file: access_file.clone(),
        is_static,
        tg_dir: std::env::var("TELEGRAM_TG_DIR").map(PathBuf::from).unwrap_or_else(|_| home.join("pi-life/scripts/semar/telegram-session")),
        transcribe_cmd: std::env::var("TELEGRAM_TRANSCRIBE_CMD").map(PathBuf::from).unwrap_or_else(|_| home.join("pi-life/scripts/semar/transcribe")),
        transcribe_timeout: std::env::var("TELEGRAM_TRANSCRIBE_TIMEOUT").ok().and_then(|s| s.parse().ok()).unwrap_or(180),
        token: token.clone(),
        state_dir: state_dir.clone(),
    };
    let load_map = |p: &PathBuf| -> Map<String, Value> {
        std::fs::read_to_string(p).ok().and_then(|s| serde_json::from_str::<Value>(&s).ok()).and_then(|v| v.as_object().cloned()).unwrap_or_default()
    };
    let st = State { topics: load_map(&cfg.topics_file), registry: load_map(&cfg.routes_file), ..Default::default() };
    let app = Arc::new(App {
        tg: tg::Tg::new(&api_root, &token),
        boot_access: if is_static { Some(Access::load(&access_file)) } else { None },
        // Opt-in, set by the service unit: unset (the tests) means `transcribe` finds its own key.
        voice_key: enrich::VoiceKey::new(std::env::var("TELEGRAM_VOICE_KEY_CMD").ok()),
        bot_username: Mutex::new(String::new()),
        st: Mutex::new(st),
        cfg,
    });

    // socket server. Never clobber a live router's socket: unlinking the path while the real router
    // still holds it leaves every bridge (Claude tg-bridge, the OpenCode daemon) pointed at a dead
    // inode — the bot goes silently deaf while `systemctl` still says active and the file exists
    // (2026-11-14 17:13: a hand-run `tg-router --help` unlinked it, then aborted on SIGABRT).
    if app.cfg.sock.exists() {
        match std::os::unix::net::UnixStream::connect(&app.cfg.sock) {
            Ok(_) => {
                eprintln!(
                    "router: {} is already served by another tg-router — refusing to start (use systemctl --user status telegram-router)",
                    app.cfg.sock.display()
                );
                std::process::exit(1);
            }
            // A stale file from a crashed router: safe to replace.
            Err(_) => {
                let _ = std::fs::remove_file(&app.cfg.sock);
            }
        }
    }
    let listener = UnixListener::bind(&app.cfg.sock).expect("bind router socket");
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&app.cfg.sock, std::fs::Permissions::from_mode(0o600));
    }
    {
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((s, _)) => {
                        tokio::spawn(app.clone().serve_conn(s));
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
                }
            }
        });
    }

    app.voice_key.refresh();

    // The inbox holds downloaded attachments; it is a cache (a session still has the file id), so
    // old files go rather than accumulate at up to 20 MB a message.
    {
        let dir = app.cfg.inbox_dir.clone();
        tokio::spawn(async move {
            let n = enrich::prune_inbox(&dir, enrich::INBOX_TTL_DAYS);
            if n > 0 {
                eprintln!("router: pruned {n} inbox file(s) older than {} days", enrich::INBOX_TTL_DAYS);
            }
        });
    }

    // reap idle non-DM sessions
    if let Ok(reap) = std::env::var("TELEGRAM_REAP_CMD") {
        let mins: u64 = std::env::var("TELEGRAM_REAP_MINUTES").ok().and_then(|s| s.parse().ok()).unwrap_or(360);
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(300)).await;
                let due: Vec<String> = {
                    let st = app.st.lock().unwrap();
                    st.registry
                        .iter()
                        .filter(|(r, v)| {
                            let dm_main = r.strip_prefix("dm:").map(|x| x.chars().all(|c| c.is_ascii_digit())).unwrap_or(false);
                            !dm_main && st.clients.contains_key(*r) && now_ms().saturating_sub(v["lastActive"].as_u64().unwrap_or(0)) >= mins * 60_000
                        })
                        .map(|(r, _)| r.clone())
                        .collect()
                };
                for r in due {
                    let _ = tokio::process::Command::new("bash").arg("-c").arg(&reap).env("TG_ROUTE", r).stdout(std::process::Stdio::null()).spawn();
                }
            }
        });
    }

    // clean shutdown
    {
        let sock = app.cfg.sock.clone();
        tokio::spawn(async move {
            let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
            tokio::select! { _ = term.recv() => {}, _ = tokio::signal::ctrl_c() => {} }
            eprintln!("telegram channel: shutting down");
            let _ = std::fs::remove_file(sock);
            std::process::exit(0);
        });
    }

    // long-poll loop
    let mut offset: i64 = 0;
    let mut attempt: u64 = 0;
    loop {
        if app.bot_username.lock().unwrap().is_empty() {
            match app.tg.call("getMe", json!({})).await {
                Ok(me) => {
                    let u = me["username"].as_str().unwrap_or("").to_string();
                    eprintln!("telegram channel: polling as @{u}");
                    *app.bot_username.lock().unwrap() = u;
                    attempt = 0;
                    let _ = app
                        .tg
                        .call("setMyCommands", json!({
                            "commands": [
                                { "command": "model", "description": "Model for this topic" },
                                { "command": "effort", "description": "Effort / reasoning for this topic" },
                                { "command": "compact", "description": "Shrink context" },
                                { "command": "cwd", "description": "Switch project dir" },
                                { "command": "harness", "description": "App for this topic" },
                                { "command": "harness_default", "description": "App for new topics" },
                            ],
                            "scope": { "type": "all_private_chats" },
                        }))
                        .await;
                }
                Err(e) => {
                    attempt += 1;
                    if attempt >= 8 && e.contains("409") {
                        eprintln!("telegram channel: 409 Conflict persists after {attempt} attempts — another poller holds the token. Exiting.");
                        std::process::exit(1);
                    }
                    let delay = (1000 * attempt).min(15000);
                    eprintln!("telegram channel: polling error: {e}, retrying in {}s", delay / 1000);
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    continue;
                }
            }
        }
        match app.tg.call_t("getUpdates", json!({ "offset": offset, "timeout": 30, "allowed_updates": ["message", "callback_query", "channel_post", "my_chat_member"] }), 45).await {
            Ok(v) => {
                attempt = 0;
                for u in v.as_array().cloned().unwrap_or_default() {
                    offset = offset.max(u["update_id"].as_i64().unwrap_or(0) + 1);
                    app.handle_update(u).await;
                }
            }
            Err(e) => {
                attempt += 1;
                if e.contains("409") && attempt >= 8 {
                    eprintln!("telegram channel: 409 Conflict persists after {attempt} attempts — another poller holds the token. Exiting.");
                    std::process::exit(1);
                }
                let delay = (1000 * attempt).min(15000);
                eprintln!("telegram channel: {}, retrying in {}s", if e.contains("409") { "409 Conflict — another instance is polling".to_string() } else { format!("polling error: {e}") }, delay / 1000);
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
        }
    }
}
