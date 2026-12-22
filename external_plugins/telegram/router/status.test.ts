// Status line for the owner's DM topics: exactly one line, on the FIRST inbound message of a NEW auto-routed
// topic, naming the harness/provider/model actually running (live process first, route state second).
// Never for later messages, existing topics, manual harness choices, other users or groups, even with
// concurrent messages or a router restart. Security: opt-in file, owner-only, hostile values never printed.
import { startMock } from './mock-telegram'
import { strict as assert } from 'node:assert'
import { existsSync, mkdirSync, mkdtempSync, symlinkSync, writeFileSync, chmodSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { readdirSync } from 'node:fs'

const TOKEN = 'T5', PORT = 18993
const ROUTER_BIN = process.env.ROUTER_BIN ?? resolve(import.meta.dir, '..', 'router-rs/target/release/tg-router')
const dir = mkdtempSync(join(tmpdir(), 'tg-st-')); const STATE = join(dir, 's'); const ROUTES = join(STATE, 'routes'); const PROC = join(dir, 'proc')
mkdirSync(ROUTES, { recursive: true }); mkdirSync(PROC)
writeFileSync(join(STATE, 'access.json'), JSON.stringify({ dmPolicy: 'allowlist', allowFrom: ['1', '2'], groups: { '-100': { requireMention: false, allowFrom: [] } }, chunkMode: 'newline' }))
writeFileSync(join(STATE, '.env'), 'SECRET=1\n')
writeFileSync(join(dir, 'claude-settings.json'), JSON.stringify({ model: 'sonnet' }))
const OPT = join(STATE, 'route-status.owner')
const env = { ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^TELEGRAM_/.test(k))),
  TELEGRAM_BOT_TOKEN: TOKEN, TELEGRAM_API_ROOT: `http://localhost:${PORT}`, TELEGRAM_STATE_DIR: STATE, TELEGRAM_HISTORY_DIR: ROUTES,
  TELEGRAM_ACCESS_MODE: 'static', TELEGRAM_ROUTER_SOCK: join(STATE, 'router.sock'), TELEGRAM_SPAWN_CMD: 'true',
  TELEGRAM_STATUS_PROC: PROC, TELEGRAM_STATUS_CLAUDE_SETTINGS: join(dir, 'claude-settings.json'), TELEGRAM_STATUS_WAIT_MS: '1500' } as Record<string, string>
const mock = startMock(PORT, TOKEN)
let router = Bun.spawn([ROUTER_BIN], { env, stdout: 'ignore', stderr: 'inherit' })
await Bun.sleep(800)
let n = 0; const ok = (s: string) => console.log(`ok ${++n} - ${s}`)
const until = async (f: () => boolean, ms = 6000) => { const t = Date.now(); while (!f()) { if (Date.now() - t > ms) throw new Error('timeout ' + f); await Bun.sleep(50) } }
const u1 = { id: 1, is_bot: false, first_name: 'A', username: 'adhika' }, u2 = { id: 2, is_bot: false, first_name: 'B', username: 'neera' }
let mid = 100
const topicMsg = (from: any, thread: number, text = 'hi') => ({ message_id: ++mid, date: 1700000000, from, chat: { id: from.id, type: 'private' }, is_topic_message: true, message_thread_id: thread, text })
const lines = () => mock.calls.filter(c => c.method === 'sendMessage' && String(c.body.text).startsWith('↳')).map(c => c.body)
const fakeProc = (pid: number, ...args: string[]) => { const d = join(PROC, String(pid)); mkdirSync(d, { recursive: true }); writeFileSync(join(d, 'cmdline'), args.join('\0') + '\0') }
const rd = (slug: string) => { const d = join(ROUTES, slug); mkdirSync(d, { recursive: true }); return d }
const files = (slug: string, f: Record<string, string>) => { const d = rd(slug); for (const [k, v] of Object.entries(f)) writeFileSync(join(d, k), v) }
const pin = (slug: string) => files(slug, { 'harness-auto': 'claude\n' })
const prompt = (t: number) => join(ROUTES, `dm-1-${t}`, 'prompt.md')
// A brand-new topic: the first message is dispatched with nothing on disk; spawn-route pins it a moment later.
const fresh = async (thread: number, setup: () => void, expect: string | null) => {
  mock.calls.length = 0; mock.push(topicMsg(u1, thread)); await Bun.sleep(250); setup()
  if (expect === null) { await Bun.sleep(2200); assert.equal(lines().length, 0, `thread ${thread}: ${JSON.stringify(lines())}`); return }
  await until(() => lines().length >= 1); await Bun.sleep(300)
  assert.equal(lines().length, 1); assert.equal(lines()[0].text, expect); assert.equal(lines()[0].message_thread_id, thread)
  assert.equal(lines()[0].disable_notification, true); assert.equal(String(lines()[0].chat_id), '1')
}

// 1. not opted in: nothing, and no claim is left behind
mock.push(topicMsg(u1, 10)); await Bun.sleep(1500); assert.equal(lines().length, 0); assert.ok(!existsSync(join(STATE, 'status-announced', 'dm-1-10'))); ok('no opt-in file: no line, no claim')
// 2. opt-in file must be a private regular file: group-writable and symlink are refused
writeFileSync(OPT, '1\n'); chmodSync(OPT, 0o666); await fresh(30, () => pin('dm-1-30'), null)
chmodSync(OPT, 0o600); rmSync(OPT); writeFileSync(join(dir, 'elsewhere'), '1\n'); symlinkSync(join(dir, 'elsewhere'), OPT)
await fresh(31, () => pin('dm-1-31'), null); ok('writable or symlinked opt-in file is refused')
rmSync(OPT); writeFileSync(OPT, '1\n', { mode: 0o600 })

// 3. new topic, live Claude pane: model/effort from its command line
await fresh(11, () => { fakeProc(11, 'claude', '--append-system-prompt-file', prompt(11), '--model', 'opus', '--effort', 'high'); pin('dm-1-11') }, '↳ claude · anthropic · opus · high'); ok('new auto-routed topic: live claude command line')
// 4. later messages in the same topic: never again
mock.calls.length = 0; mock.push(topicMsg(u1, 11, 'second')); mock.push(topicMsg(u1, 11, 'third')); await Bun.sleep(2500); assert.equal(lines().length, 0); ok('subsequent messages get no line')
// 5. claude default model from settings
await fresh(12, () => { fakeProc(12, '/usr/bin/claude', '--append-system-prompt-file', prompt(12)); pin('dm-1-12') }, '↳ claude · anthropic · sonnet'); ok('claude default model from settings')
// 6. kelir channel flags
await fresh(13, () => { fakeProc(13, 'kelir', 'channel', '--cwd', '/x', '--key', 'dm-1-13', '--provider', 'opencode-go', '--model', 'subq-savant-1.4-free'); pin('dm-1-13') }, '↳ kelir · opencode-go · subq-savant-1.4-free'); ok('kelir channel provider/model from flags')
// 7. owner-DM adapter
await fresh(14, () => { files('dm-1-14', { 'owner-cli.toml': 'provider = "chatgpt"\nmodel = "gpt-6.1-terra"\n\n[providers.chatgpt]\nreasoning_effort = "high"\n', 'harness-active': 'kelir\n' }); pin('dm-1-14'); fakeProc(14, 'python3', '/x/kelir-owner-dm', join(ROUTES, 'dm-1-14')) }, '↳ kelir · chatgpt · gpt-6.1-terra'); ok('owner-DM kelir adapter: chatgpt / gpt-6.1-terra')
// 8. opencode daemon route
await fresh(15, () => { files('dm-1-15', { mode: 'daemon\n', 'opencode-session': 'ses_1\n', 'model-opencode': 'openrouter/deepseek/deepseek-v4.1-flash-1017\n', 'effort-opencode': 'high\n', 'harness-active': 'opencode\n' }); pin('dm-1-15') }, '↳ opencode · openrouter · openrouter/deepseek/deepseek-v4.1-flash-1017 · high'); ok('opencode daemon route from its markers')
// 9. no process yet: the spawn record, marked starting (fallback shows reality, not the pin)
await fresh(16, () => files('dm-1-16', { 'harness-auto': 'claude\n', 'harness-active': 'codex\n' }), '↳ codex · openai · codex (starting)'); ok('no live process: spawn record, marked starting')
// 10. pinned but nothing known
await fresh(17, () => pin('dm-1-17'), '↳ harness unknown (not running)'); ok('unknown is reported, not hidden')
// 11. hostile command-line value is never echoed
await fresh(18, () => { fakeProc(15, 'claude', '--append-system-prompt-file', prompt(18), '--model', 'opus`rm -rf ~` $(id)'); pin('dm-1-18') }, '↳ claude · anthropic · ?')
assert.ok(!JSON.stringify(mock.calls).includes('rm -rf')); ok('unsafe model value shown as ?, nothing copied out')

// 12. manual harness appearing after dispatch, or no pin ever: silent
await fresh(19, () => { files('dm-1-19', { harness: 'claude\n' }); pin('dm-1-19') }, null)
await fresh(20, () => {}, null); ok('manual override, or no auto-pin by the end of the wait: no line')

// 13. two messages racing into one brand-new topic: exactly one line
mock.calls.length = 0; mock.push(topicMsg(u1, 21, 'a')); mock.push(topicMsg(u1, 21, 'b')); await Bun.sleep(250)
fakeProc(16, 'claude', '--append-system-prompt-file', prompt(21), '--model', 'opus'); pin('dm-1-21')
await until(() => lines().length >= 1); await Bun.sleep(2500); assert.equal(lines().length, 1); assert.equal(lines()[0].text, '↳ claude · anthropic · opus'); ok('concurrent first messages produce a single line')

// 14. an existing topic (spawned before) that gets its first message since the feature: silent
files('dm-1-22', { 'harness-active': 'claude\n', 'harness-auto': 'claude\n', 'session-id': 'x\n' }); fakeProc(17, 'claude', '--append-system-prompt-file', prompt(22), '--model', 'opus')
mock.calls.length = 0; mock.push(topicMsg(u1, 22)); await Bun.sleep(2500); assert.equal(lines().length, 0)
// ... and a topic with only old history (no spawn files) is existing too
writeFileSync(join(rd('dm-1-23'), 'history.jsonl'), '{"dir":"in","text":"old"}\n{"dir":"out","text":"old"}\n'); pin('dm-1-23')
mock.calls.length = 0; mock.push(topicMsg(u1, 23)); await Bun.sleep(2500); assert.equal(lines().length, 0); ok('existing topics never get a line')

// 15. restart: a topic already announced stays quiet, a still-unannounced existing one too
router.kill(); await router.exited; await Bun.sleep(300)
router = Bun.spawn([ROUTER_BIN], { env, stdout: 'ignore', stderr: 'inherit' }); await Bun.sleep(1000)
mock.calls.length = 0; mock.push(topicMsg(u1, 11, 'after restart')); mock.push(topicMsg(u1, 21, 'after restart')); await Bun.sleep(2500); assert.equal(lines().length, 0)
// a topic whose first message was claimed but whose router died before sending is not announced twice either
mkdirSync(join(STATE, 'status-announced'), { recursive: true }); writeFileSync(join(STATE, 'status-announced', 'dm-1-24'), ''); rd('dm-1-24'); pin('dm-1-24'); mock.calls.length = 0; mock.push(topicMsg(u1, 24)); await Bun.sleep(2500); assert.equal(lines().length, 0); ok('restart cannot repeat or resurrect an announcement')

// 16. REAL selector + status: the claim must not make the route look "already served" to quota-select,
// and the selector's own pin (auto-pin/<slug>.json, before any harness-auto) counts as auto-routed.
const SELECT = process.env.QUOTA_SELECT_BIN ?? join(process.env.HOME!, 'pi-life/scripts/semar/telegram-session/quota-select')
const iso = (ms: number) => new Date(ms).toISOString().replace(/\.\d+Z$/, 'Z')
const win = (p: number) => ({ label: 'w', percent: p, window_hours: 5, resets_at: iso(Date.now() + 2 * 3600e3) })
writeFileSync(join(dir, 'q.json'), JSON.stringify({ generated_at: iso(Date.now()), providers: [{ id: 'claude', error: null, windows: [win(50)] }, { id: 'codex', error: null, windows: [win(5)] }, { id: 'opencode', error: null, windows: [win(80)] }] }))
writeFileSync(join(dir, 'routes.json'), '{}')
const selEnv = { ...process.env, TG_STATE: STATE, TG_ROUTES_JSON: join(dir, 'routes.json'), LLM_QUOTA_CACHE: join(dir, 'q.json'), QUOTA_SELECT_OWNER: '1' } as Record<string, string>
mock.calls.length = 0; mock.push(topicMsg(u1, 40)); await until(() => existsSync(join(STATE, 'status-announced', 'dm-1-40')))
const allowed = new Set(['history.jsonl', 'pending.jsonl', 'lock']); const extra = readdirSync(join(ROUTES, 'dm-1-40')).filter(f => !allowed.has(f))
assert.deepEqual(extra, [], 'router left a trace the selector counts as served')
const sel = Bun.spawnSync([SELECT, 'pick', 'dm:1:40', '--json'], { env: selEnv }); const out = JSON.parse(sel.stdout.toString())
assert.equal(sel.exitCode, 0); assert.equal(out.harness, 'codex'); assert.equal(out.new, true); assert.ok(existsSync(join(STATE, 'auto-pin', 'dm-1-40.json')))
fakeProc(19, 'codex-tg', 'x'); files('dm-1-40', { 'harness-active': 'codex\n' })
await until(() => lines().length >= 1); await Bun.sleep(300); assert.equal(lines().length, 1); assert.equal(lines()[0].text, '↳ codex · openai · codex (starting)')
ok('real quota-select still auto-routes the topic after the claim; its pin triggers exactly one line')

// 17. other users and groups never
fakeProc(18, 'claude', '--append-system-prompt-file', join(ROUTES, 'dm-2-10', 'prompt.md'), '--model', 'opus'); pin('dm-2-10')
mock.calls.length = 0; mock.push(topicMsg(u2, 10)); mock.push({ message_id: ++mid, date: 1700000000, from: u1, chat: { id: -100, type: 'supergroup', title: 'G' }, text: 'hi group' })
await Bun.sleep(2500); assert.equal(lines().length, 0); ok('non-owner DM and group chats get no line')

console.log(`status checks passed (${n})`); router.kill(); mock.stop(); process.exit(0)
