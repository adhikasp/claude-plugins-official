// Undelivered inbound must survive a router restart and a session that never came up. The router
// used to keep the queue in memory only: the 150 s spawn timeout dropped it and a restart lost it,
// so a voice note's attachment_file_id was gone for good (2026-11-14, two DM topics).
// Run: BRIDGE=bridge/target/release/tg-bridge bun router/pending.test.ts
import { startMock } from './mock-telegram'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { strict as assert } from 'node:assert'
import { existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const TOKEN = 'T3', PORT = 18995
const ROUTER_BIN = process.env.ROUTER_BIN ?? resolve(import.meta.dir, '..', 'router-rs/target/release/tg-router')
const BRIDGE = process.env.BRIDGE ?? resolve(import.meta.dir, '..', 'bridge/target/release/tg-bridge')
const dir = mkdtempSync(join(tmpdir(), 'tg-pend-')); const STATE = join(dir, 's'); Bun.spawnSync(['mkdir', '-p', STATE])
writeFileSync(join(STATE, 'access.json'), JSON.stringify({ dmPolicy: 'allowlist', allowFrom: ['1'], groups: {} }))
const baseEnv = { ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^TELEGRAM_/.test(k))),
  TELEGRAM_BOT_TOKEN: TOKEN, TELEGRAM_API_ROOT: `http://localhost:${PORT}`, TELEGRAM_STATE_DIR: STATE,
  TELEGRAM_ACCESS_MODE: 'static', TELEGRAM_ROUTER_SOCK: join(STATE, 'router.sock'),
  TELEGRAM_HISTORY_DIR: join(STATE, 'routes') } as Record<string, string>
const mock = startMock(PORT, TOKEN)
const startRouter = (extra: Record<string, string> = {}) =>
  Bun.spawn([ROUTER_BIN], { env: { ...baseEnv, TELEGRAM_SPAWN_CMD: 'true', ...extra }, stdout: 'ignore', stderr: 'inherit' })
const until = async (f: () => boolean, ms = 10000) => { const t = Date.now(); while (!f()) { if (Date.now() - t > ms) throw new Error('timeout ' + f); await Bun.sleep(50) } }
const user = { id: 1, is_bot: false, first_name: 'A', username: 'adhika' }
let mid = 900
const dm = (text: string, extra: any = {}) => ({ message_id: ++mid, date: 1700000000, from: user, chat: { id: 1, type: 'private', first_name: 'A' }, text, ...extra })
const spool = join(STATE, 'routes', 'dm-1', 'pending.jsonl')
let n = 0; const ok = (s: string) => console.log(`ok ${++n} - ${s}`)

const connect = async () => {
  const inbox: any[] = []
  const client = new Client({ name: 't', version: '0' }, { capabilities: {} })
  client.fallbackNotificationHandler = async (x: any) => { if (x.method === 'notifications/claude/channel') inbox.push(x.params) }
  await client.connect(new StdioClientTransport({ command: BRIDGE, args: [],
    env: { ...baseEnv, TELEGRAM_ROUTE: 'dm:1', TELEGRAM_ROUTE_ADMIN: '1' } }))
  return { client, inbox }
}

// 1. a message received with no client is written to the pending spool
let router = startRouter()
await Bun.sleep(800)
mock.push(dm('one'))
await until(() => existsSync(spool))
const spooled = readFileSync(spool, 'utf8').trim().split('\n').map(l => JSON.parse(l))
assert.equal(spooled.length, 1); assert.equal(spooled[0].frame.params.content, 'one')
ok('undelivered message spooled to disk')

// 2. restart before any client attached: the next bridge gets it (Telegram has forgotten the update)
mock.clear()
router.kill(); await router.exited; await Bun.sleep(400)
router = startRouter()
await Bun.sleep(1500)
let s = await connect()
await until(() => s.inbox.length >= 1)
assert.equal(s.inbox[0].content, 'one', 'replayed after restart')
ok('message replayed once the bridge attaches after a restart')

// 3. delivery clears the spool — a second bridge does not get it again
await Bun.sleep(500)
assert.ok(!existsSync(spool), 'spool emptied after delivery')
await s.client.close()
s = await connect()
await Bun.sleep(1200)
assert.equal(s.inbox.length, 0, 'no duplicate delivery')
ok('delivered message is not replayed twice')
await s.client.close()

// 4. pending expires: past the TTL it is dropped instead of replayed
mock.clear()
router.kill(); await router.exited; await Bun.sleep(300)
router = startRouter({ TELEGRAM_PENDING_TTL_SECS: '1' })
await Bun.sleep(1200)
mock.push(dm('stale'))
await until(() => existsSync(spool))
await Bun.sleep(1500)
s = await connect()
await Bun.sleep(1500)
assert.equal(s.inbox.length, 0, 'expired message is not replayed')
assert.ok(!existsSync(spool), 'expired spool line cleared')
ok('pending older than the TTL is dropped, not replayed')

await s.client.close(); router.kill(); await router.exited; mock.stop(); console.log('pending checks passed'); process.exit(0)
