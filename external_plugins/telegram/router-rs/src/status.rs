//! Per-message "who answers this" line for the owner's own DM topics.
//!
//! Harness choice is spread over files (`harness`, chat defaults, quota fallback, the auto-pin) and the
//! model over flags and config, so a stored setting is only intent. The router is the one place every
//! inbound message passes through, so it resolves what is *actually running* for the route at delivery:
//! the live process (command line of the Claude pane, `kelir channel`, the owner-DM adapter) first, the
//! route's own state files second. Nothing here talks to a harness, and nothing is read from the message.
//!
//! Security: the line is only ever built for the verified owner (route `dm:<owner>[:<topic>]`, private
//! chat, sender == chat == owner) and only when `route-status.owner` exists beside the routes directory,
//! is a regular file owned by this uid (not a symlink) and holds that numeric id. Only whitelisted
//! values (harness name, provider, model, effort) are extracted from a command line, each charset-checked
//! and length-capped; no other argument, prompt text or path is ever copied out.

use serde_json::Value;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub harness: String,
    pub provider: String,
    pub model: String,
    pub effort: Option<String>,
    /// true when a live process confirmed it; false when it is only what the route state says will run.
    pub live: bool,
}

impl Status {
    pub fn line(&self) -> String {
        let mut s = format!("↳ {} · {} · {}", self.harness, self.provider, self.model);
        if let Some(e) = &self.effort {
            s.push_str(&format!(" · {e}"));
        }
        if !self.live {
            s.push_str(" (starting)");
        }
        s
    }
}

/// Where the things this module reads live; `Default::default()` is the real machine.
#[derive(Clone)]
pub struct Env {
    pub routes: PathBuf,
    pub proc_root: PathBuf,
    pub claude_settings: PathBuf,
    pub uid: u32,
}

impl Env {
    pub fn from_env() -> Env {
        let home = PathBuf::from(std::env::var("HOME").unwrap_or_default());
        Env {
            routes: crate::routes_base(),
            proc_root: std::env::var("TELEGRAM_STATUS_PROC").map(PathBuf::from).unwrap_or_else(|_| PathBuf::from("/proc")),
            claude_settings: std::env::var("TELEGRAM_STATUS_CLAUDE_SETTINGS").map(PathBuf::from).unwrap_or_else(|_| home.join(".claude/settings.json")),
            uid: unsafe_uid(),
        }
    }
}

fn unsafe_uid() -> u32 {
    // No libc dependency: the owner of our own /proc entry is our uid.
    fs::metadata("/proc/self").map(|m| m.uid()).unwrap_or(u32::MAX)
}

/// A value safe to print: short, no whitespace or markup.
fn clean(v: &str) -> Option<String> {
    let v = v.trim();
    if v.is_empty() || v.len() > 64 || !v.chars().all(|c| c.is_ascii_alphanumeric() || "._/:+-".contains(c)) {
        return None;
    }
    Some(v.to_string())
}

/// The numeric owner id in `route-status.owner`, only if the file is trustworthy.
pub fn owner_id(env: &Env) -> Option<String> {
    let f = env.routes.parent()?.join("route-status.owner");
    let md = fs::symlink_metadata(&f).ok()?;
    if !md.file_type().is_file() || md.uid() != env.uid || md.mode() & 0o022 != 0 {
        return None;
    }
    let s = fs::read_to_string(&f).ok()?;
    let id = s.split_whitespace().next()?;
    (id.len() <= 19 && id.chars().all(|c| c.is_ascii_digit()) && !id.starts_with('0')).then(|| id.to_string())
}

/// Is this inbound message the verified owner's own private DM (or DM topic)?
pub fn is_owner_dm(env: &Env, route: &str, meta: &Value) -> bool {
    let Some(owner) = owner_id(env) else { return false };
    let base = route.strip_prefix("dm:").and_then(|r| r.split(':').next()).unwrap_or("");
    base == owner
        && meta["chat_id"].as_str() == Some(owner.as_str())
        && meta["user_id"].as_str() == Some(owner.as_str())
        && meta["message_id"].as_str().is_some()
        && meta["chat_type"].as_str().map(|t| t == "private").unwrap_or(true)
}

/// Auto-routed means the route carries a non-empty `harness-auto` marker and no manual `harness` choice:
/// the same rule `quota-fallback` uses, so a route Adhika pinned by hand never gets the line.
pub fn is_auto_pinned(env: &Env, route: &str) -> bool {
    let slug = crate::route_slug(route);
    let d = env.routes.join(&slug);
    // `quota-select` records its choice in <state>/auto-pin/<slug>.json before spawn-route writes `harness-auto`.
    let selected = env.routes.parent().map(|s| s.join("auto-pin").join(format!("{slug}.json")).is_file()).unwrap_or(false);
    (selected || read_trim(&d.join("harness-auto")).is_some()) && read_trim(&d.join("harness")).is_none()
}

/// Claim the one announcement a route ever gets. True only for the first inbound message of a route that
/// has no history behind it: none of the files a spawn or an earlier session leaves (`harness-active`,
/// `harness-auto`, `harness`, `session-id`, `opencode-session`, `mode`) and at most the one history line
/// the message being dispatched has just written. The claim is `<state>/status-announced/<slug>`, created
/// with O_EXCL before anything is sent, so a second concurrent message, a router restart or a failed send
/// can never produce another line (at most zero, never two). It lives OUTSIDE `routes/<slug>/` on purpose:
/// `quota-select` treats any file there other than the router's own bookkeeping as "route already served"
/// and would refuse to auto-route the topic. Nothing is created in the route directory here.
pub fn claim_new_route(env: &Env, route: &str) -> bool {
    let slug = crate::route_slug(route);
    let d = env.routes.join(&slug);
    let seen = ["harness-active", "harness-auto", "harness", "session-id", "opencode-session", "mode"];
    if seen.iter().any(|f| fs::symlink_metadata(d.join(f)).is_ok()) {
        return false;
    }
    let lines = fs::read_to_string(d.join("history.jsonl")).map(|t| t.lines().count()).unwrap_or(0);
    if lines > 1 {
        return false;
    }
    let Some(state) = env.routes.parent() else { return false };
    let claims = state.join("status-announced");
    if fs::create_dir_all(&claims).is_err() {
        return false;
    }
    fs::OpenOptions::new().write(true).create_new(true).open(claims.join(&slug)).is_ok()
}

/// A manual `harness` choice on the route: never announce, however long we wait.
pub fn is_manual(env: &Env, route: &str) -> bool {
    read_trim(&env.routes.join(crate::route_slug(route)).join("harness")).is_some()
}

fn read_trim(p: &Path) -> Option<String> {
    fs::read_to_string(p).ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

struct Proc {
    args: Vec<String>,
}

fn procs(env: &Env) -> Vec<Proc> {
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir(&env.proc_root) else { return out };
    for e in rd.flatten() {
        if !e.file_name().to_string_lossy().chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        // Only our own processes: a route harness never runs as another user.
        if e.metadata().map(|m| m.uid() != env.uid).unwrap_or(true) {
            continue;
        }
        let Ok(raw) = fs::read(e.path().join("cmdline")) else { continue };
        let args: Vec<String> = raw.split(|b| *b == 0).filter(|a| !a.is_empty()).map(|a| String::from_utf8_lossy(a).into_owned()).collect();
        if !args.is_empty() {
            out.push(Proc { args });
        }
    }
    out
}

fn flag<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    let eq = format!("{name}=");
    args.iter().enumerate().find_map(|(i, a)| {
        if a == name { args.get(i + 1).map(|s| s.as_str()) } else { a.strip_prefix(eq.as_str()) }
    })
}

fn basename(a: &str) -> &str {
    a.rsplit('/').next().unwrap_or(a)
}

/// Top-level `key = "value"` of a small toml (before the first table).
fn toml_top(text: &str, key: &str) -> Option<String> {
    for l in text.lines() {
        let l = l.trim();
        if l.starts_with('[') {
            break;
        }
        if let Some((k, v)) = l.split_once('=') {
            if k.trim() == key {
                return clean(v.trim().trim_matches('"'));
            }
        }
    }
    None
}

fn provider_of_model(m: &str) -> String {
    m.split('/').next().filter(|_| m.contains('/')).unwrap_or("?").to_string()
}

fn claude_default(env: &Env) -> Option<String> {
    let v: Value = serde_json::from_str(&fs::read_to_string(&env.claude_settings).ok()?).ok()?;
    clean(v["model"].as_str()?)
}

/// What is answering this route right now. `None` when nothing can be established.
pub fn resolve(env: &Env, route: &str) -> Option<Status> {
    let slug = crate::route_slug(route);
    let rdir = env.routes.join(&slug);
    let ps = procs(env);
    let want_dir = format!("/{slug}");

    // 1. Live evidence, most specific first.
    // owner-DM one-shot adapter (kelir run behind kelir-owner-dm); provider/model are what it was given.
    if ps.iter().any(|p| p.args.iter().any(|a| basename(a) == "kelir-owner-dm") && p.args.last().map(|l| l.trim_end_matches('/').ends_with(&want_dir)).unwrap_or(false)) {
        let t = fs::read_to_string(rdir.join("owner-cli.toml")).unwrap_or_default();
        return Some(Status { harness: "kelir".into(), provider: toml_top(&t, "provider")?, model: toml_top(&t, "model")?, effort: None, live: true });
    }
    // kelir channel
    for p in &ps {
        if p.args.iter().take(2).any(|a| basename(a) == "kelir") && p.args.iter().any(|a| a == "channel") && flag(&p.args, "--key") == Some(slug.as_str()) {
            let provider = flag(&p.args, "--provider").and_then(clean)?;
            let model = flag(&p.args, "--model").and_then(clean)?;
            return Some(Status { harness: "kelir".into(), provider, model, effort: None, live: true });
        }
    }
    // claude pane: identified by its route prompt file
    let prompt_suffix = format!("/routes/{slug}/prompt.md");
    for p in &ps {
        if p.args.iter().take(2).any(|a| basename(a) == "claude") && flag(&p.args, "--append-system-prompt-file").map(|f| f.ends_with(&prompt_suffix)).unwrap_or(false) {
            // An explicit but unprintable --model is reported as unknown, never replaced by the default.
            let model = match flag(&p.args, "--model") { Some(m) => clean(m).unwrap_or_else(|| "?".into()), None => claude_default(env)? };
            return Some(Status { harness: "claude".into(), provider: "anthropic".into(), model, effort: flag(&p.args, "--effort").and_then(clean).or_else(|| read_trim(&rdir.join("effort")).and_then(|e| clean(&e))), live: true });
        }
    }
    // opencode: served by the shared daemon from the route's marker
    if read_trim(&rdir.join("mode")).as_deref() == Some("daemon") && rdir.join("opencode-session").exists() {
        let m = read_trim(&rdir.join("model-opencode")).and_then(|m| clean(&m)).unwrap_or_else(|| "default".into());
        return Some(Status { harness: "opencode".into(), provider: provider_of_model(&m), model: m, effort: read_trim(&rdir.join("effort-opencode")).and_then(|e| clean(&e)), live: true });
    }

    // 2. No process yet (spawning) or none we can recognise (codex): what the route state says.
    let active = read_trim(&rdir.join("harness-active")).and_then(|h| clean(&h))?;
    let st = match active.as_str() {
        "claude" => Status {
            harness: active,
            provider: "anthropic".into(),
            model: read_trim(&rdir.join("model")).filter(|m| m != "default").and_then(|m| clean(&m)).or_else(|| claude_default(env))?,
            effort: read_trim(&rdir.join("effort")).and_then(|e| clean(&e)),
            live: false,
        },
        "opencode" => {
            let m = read_trim(&rdir.join("model-opencode")).and_then(|m| clean(&m)).unwrap_or_else(|| "default".into());
            Status { harness: active, provider: provider_of_model(&m), model: m, effort: read_trim(&rdir.join("effort-opencode")).and_then(|e| clean(&e)), live: false }
        }
        "codex" => Status { harness: active, provider: "openai".into(), model: "codex".into(), effort: None, live: false },
        // kelir with no process: owner-DM opt-in writes owner-cli.toml, otherwise the channel's provider is
        // fixed on the command line and unknowable until it runs.
        "kelir" => {
            let t = fs::read_to_string(rdir.join("owner-cli.toml")).unwrap_or_default();
            Status { harness: active, provider: toml_top(&t, "provider").unwrap_or_else(|| "?".into()), model: toml_top(&t, "model").unwrap_or_else(|| "?".into()), effort: None, live: false }
        }
        _ => return None,
    };
    Some(st)
}
