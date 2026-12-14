// A voice note names its DM topic before the turn, not after it. The router already transcribes audio
// on the route's worker (`enrich`), so the words exist ~3 s after the note lands, long before the model
// has answered; it pipes them to `sync-topic-titles --early`, which names the topic from what was said.
// Before this, a topic opened by a voice note sat on Telegram's implicit name ("Media") for the whole
// first answer (2026-12-11).
//
// Runs the real router, the real `sync-topic-titles` / `is-placeholder-title`, and the real bridge,
// against the fake Bot API; only `gen-title` and `transcribe` are stubs, so the test makes no LLM call.
// Run: bun router/early-name.test.ts   (from external_plugins/telegram)
import { startMock } from './mock-telegram'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { strict as assert } from 'node:assert'
import { mkdtempSync, writeFileSync, readFileSync, existsSync, chmodSync, cpSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const TOKEN = 'T3', PORT = 18996
const ROUTER_BIN = process.env.ROUTER_BIN ?? resolve(import.meta.dir, '..', 'router-rs/target/release/tg-router')
const BRIDGE = process.env.BRIDGE ?? resolve(import.meta.dir, '..', 'bridge/target/release/tg-bridge')
const SESSION_SCRIPTS = `${process.env.HOME}/pi-life/scripts/semar`
const dir = mkdtempSync(join(tmpdir(), 'tg-early-')); const STATE = join(dir, 's')
Bun.spawnSync(['mkdir', '-p', STATE])
writeFileSync(join(STATE, 'access.json'), JSON.stringify({ dmPolicy: 'allowlist', allowFrom: ['1'], groups: {} }))
// Two topics exist on Telegram's side before the note lands: one still on its implicit name, one that
// a human (or an earlier rename) already named. The registry is what the script reads.
writeFileSync(join(STATE, 'routes.json'), JSON.stringify({
  'dm:1:77': { chat: '1', thread: 77, title: 'Media', connected: true },
  'dm:1:88': { chat: '1', thread: 88, title: 'Tiket Jakarta', connected: true },
}))
writeFileSync(join(STATE, 'topics.json'), JSON.stringify({ '1': { '77': 'Media', '88': 'Tiket Jakarta' } }))
const tgDir = join(dir, 'sess')
cpSync(join(SESSION_SCRIPTS, 'telegram-session'), tgDir, { recursive: true })
cpSync(join(SESSION_SCRIPTS, 'lib'), join(dir, 'lib'), { recursive: true })
// gen-title is the only stub: one LLM call per topic otherwise, and its answer is not what this tests.
writeFileSync(join(tgDir, 'gen-title'), '#!/bin/sh\nif [ "$1" = "--text" ]; then cat > "$(dirname "$0")/gen-in.txt"; printf "Door Sensor Status Check"; fi\nexit 0\n', { mode: 0o755 })
const transcribe = join(dir, 'transcribe.sh')
writeFileSync(transcribe, '#!/bin/sh\necho "cek sensor pintu depannya masih lapor ke Home Assistant atau tidak"\n', { mode: 0o755 })

const env: Record<string, string> = { ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^TELEGRAM_/.test(k))),
  TELEGRAM_BOT_TOKEN: TOKEN, TELEGRAM_API_ROOT: `http://localhost:${PORT}`, TELEGRAM_STATE_DIR: STATE,
  TELEGRAM_HISTORY_DIR: join(STATE, 'routes'), TELEGRAM_ACCESS_MODE: 'static',
  TELEGRAM_ROUTER_SOCK: join(STATE, 'router.sock'), TELEGRAM_TRANSCRIBE_CMD: transcribe,
  TELEGRAM_TRANSCRIBE_TIMEOUT: '20', TELEGRAM_TG_DIR: tgDir,
  TG_STATE: STATE, TG_ROUTES_JSON: join(STATE, 'routes.json') }
const mock = startMock(PORT, TOKEN)
mock.addFile('VOICE1', 'voice/a.oga', new Uint8Array([0x4f, 0x67, 0x67, 0x53]))
const router = Bun.spawn([ROUTER_BIN], { env: { ...env, TELEGRAM_SPAWN_CMD: 'true' }, stdout: 'ignore', stderr: 'inherit' })
const inbox: any[] = []
const client = new Client({ name: 't', version: '0' }, { capabilities: {} })
client.fallbackNotificationHandler = async (n: any) => { if (n.method === 'notifications/claude/channel') inbox.push(n.params) }
await client.connect(new StdioClientTransport({ command: BRIDGE, args: [], env: { ...env, TELEGRAM_ROUTE: 'dm:1:77', TELEGRAM_ROUTE_ADMIN: '1' } }))
const until = async (f: () => boolean, ms = 20000) => { const t = Date.now(); while (!f()) { if (Date.now() - t > ms) throw new Error('timeout: ' + f); await Bun.sleep(50) } }
const user = { id: 1, is_bot: false, first_name: 'A', username: 'adhika' }
const chat = { id: 1, type: 'private', first_name: 'A' }
let mid = 500
let n = 0; const ok = (s: string) => console.log(`ok ${++n} - ${s}`)
const edits = () => mock.calls.filter(c => c.method === 'editForumTopic').map(c => c.body)
const dmTopic = (thread: number, extra: any) => ({ message_id: ++mid, date: 1700000000, from: user, chat,
  is_topic_message: true, message_thread_id: thread, ...extra })
await Bun.sleep(800)

// 1. a voice note in a topic still on its implicit name: named from the transcript, before the answer
mock.push(dmTopic(77, { voice: { file_id: 'VOICE1', file_unique_id: 'u1', file_size: 4, mime_type: 'audio/ogg' } }))
await until(() => edits().length >= 1)
const e1 = edits()[0]
assert.equal(e1.name, 'Door Sensor Status Check')
assert.equal(String(e1.message_thread_id), '77'); assert.equal(String(e1.chat_id), '1')
ok('a voice note names its topic from the transcript')
// Nothing has been answered (this test's session never replies), and the sweep that runs on a turn end
// has not run either: the name came from the transcript alone.
const hist = join(STATE, 'routes', 'dm-1-77', 'history.jsonl')
assert.ok(!existsSync(hist) || !readFileSync(hist, 'utf8').includes('"dir":"out"'), 'no answer existed yet')
ok('the name came before the turn, not after it')
assert.ok(readFileSync(join(tgDir, 'gen-in.txt'), 'utf8').includes('Home Assistant'), 'the real script piped the transcript to gen-title')
const routes = JSON.parse(readFileSync(join(STATE, 'routes.json'), 'utf8'))
assert.equal(routes['dm:1:77'].title, 'Door Sensor Status Check'); ok('routes.json carries the new name (tg-routes agrees)')
assert.equal(readFileSync(join(STATE, 'routes', 'dm-1-77', 'synced-name'), 'utf8').trim(), 'Door Sensor Status Check')
ok('synced-name remembers it, so the turn-end sweep will not rename again')

// 2. the message is still delivered, enriched, exactly as before
await until(() => inbox.length >= 1)
assert.ok(String(inbox[0].content).includes('[voice note transcript]\ncek sensor pintu depannya masih lapor ke Home Assistant atau tidak'))
ok('the same frame is still delivered, transcript included')

// 3. a text message is not named early
mock.push(dmTopic(77, { text: 'halo' }))
await until(() => inbox.length >= 2)
await Bun.sleep(600)
assert.equal(edits().length, 1); ok('a text message is not renamed early')

// 4. a topic with a real name keeps it
mock.push(dmTopic(88, { voice: { file_id: 'VOICE1', file_unique_id: 'u2', file_size: 4, mime_type: 'audio/ogg' } }))
await Bun.sleep(1500)
assert.equal(edits().length, 1); ok('a topic that already has a real name is left alone')

// 5. a voice note in the chat root (no topic) is not renamed
mock.push({ message_id: ++mid, date: 1700000000, from: user, chat: { id: 2, type: 'private', first_name: 'B' },
  voice: { file_id: 'VOICE1', file_unique_id: 'u3', file_size: 4, mime_type: 'audio/ogg' } })
await Bun.sleep(1500)
assert.equal(edits().length, 1); ok('a voice note outside a topic is not renamed')

// 6. a second voice note on the same route does not rename twice. Telegram rides the *creation* name
// along in `reply_to_message` on every later message of the topic, so the registry title is back to
// `Media` by the time the next note lands; the guard has to be the route's own `synced-name`.
const creationEcho = { message_id: 400, date: 1700000000, from: user, chat, is_topic_message: true,
  message_thread_id: 77, forum_topic_created: { name: 'Media', icon_color: 7322096 } }
mock.push(dmTopic(77, { text: 'satu lagi', reply_to_message: creationEcho }))
await until(() => inbox.length >= 3)
await Bun.sleep(600)
assert.equal(JSON.parse(readFileSync(join(STATE, 'routes.json'), 'utf8'))['dm:1:77'].title, 'Door Sensor Status Check')
ok('an echoed creation name does not undo the rename in the registry')
mock.push(dmTopic(77, { voice: { file_id: 'VOICE1', file_unique_id: 'u4', file_size: 4, mime_type: 'audio/ogg' } }))
await Bun.sleep(1500)
assert.equal(edits().length, 1); ok('one rename per topic')

console.log(`\nearly naming checks passed (${n})`)
await client.close(); router.kill(); mock.stop(); process.exit(0)
