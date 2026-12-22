// The router fetches the transcription key once at startup and hands it to each `transcribe` run, so
// a voice note does not wait for the vault. A key the API refuses is dropped, the note is retried
// without it, and a fresh one is fetched. Real router and bridge, fake Bot API, stub commands.
// Run: bun router/voice-key.test.ts   (from external_plugins/telegram)
import { startMock } from './mock-telegram'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { strict as assert } from 'node:assert'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const TOKEN = 'T9', PORT = 18987
const ROUTER_BIN = process.env.ROUTER_BIN ?? resolve(import.meta.dir, '..', 'router-rs/target/release/tg-router')
const BRIDGE = process.env.BRIDGE ?? resolve(import.meta.dir, '..', 'bridge/target/release/tg-bridge')
const dir = mkdtempSync(join(tmpdir(), 'tg-voicekey-')); const STATE = join(dir, 's')
mkdirSync(STATE)
writeFileSync(join(STATE, 'access.json'), JSON.stringify({ dmPolicy: 'allowlist', allowFrom: ['1'], groups: {} }))
const current = join(dir, 'current'), fetches = join(dir, 'fetches'), runs = join(dir, 'runs')
writeFileSync(current, 'key-one'); writeFileSync(fetches, ''); writeFileSync(runs, '')
const transcribe = join(dir, 'transcribe.sh'), fetchKey = join(dir, 'fetch-key.sh')
writeFileSync(fetchKey, `#!/bin/sh\necho x >> ${fetches}\ncat ${current}\n`, { mode: 0o755 })
// Like the real script: no key in the environment means it fetches its own; a stale one gets a 401.
writeFileSync(transcribe, `#!/bin/sh
echo "\${OPENROUTER_VOICE_API_KEY:-none}" >> ${runs}
k="\${OPENROUTER_VOICE_API_KEY:-$(cat ${current})}"
if [ "$k" != "$(cat ${current})" ]; then echo "urllib.error.HTTPError: HTTP Error 401: Unauthorized" >&2; exit 1; fi
echo "halo"
`, { mode: 0o755 })
const env = { ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(TELEGRAM_|OPENROUTER_)/.test(k))),
  TELEGRAM_BOT_TOKEN: TOKEN, TELEGRAM_API_ROOT: `http://localhost:${PORT}`, TELEGRAM_STATE_DIR: STATE,
  TELEGRAM_HISTORY_DIR: join(STATE, 'routes'), TELEGRAM_ACCESS_MODE: 'static', TELEGRAM_ROUTER_SOCK: join(STATE, 'router.sock'),
  TELEGRAM_TRANSCRIBE_CMD: transcribe, TELEGRAM_VOICE_KEY_CMD: fetchKey } as Record<string, string>
const mock = startMock(PORT, TOKEN)
mock.addFile('VOICE1', 'voice/a.oga', new Uint8Array([0x4f, 0x67, 0x67, 0x53]))
const errFile = join(dir, 'router.log')
const router = Bun.spawn([ROUTER_BIN], { env: { ...env, TELEGRAM_SPAWN_CMD: 'true' }, stdout: 'ignore', stderr: Bun.file(errFile) })
const inbox: any[] = []
const client = new Client({ name: 't', version: '0' }, { capabilities: {} })
client.fallbackNotificationHandler = async (n: any) => { if (n.method === 'notifications/claude/channel') inbox.push(n.params) }
const lines = (p: string) => readFileSync(p, 'utf8').split('\n').filter(Boolean)
const held = () => existsSync(errFile) ? lines(errFile).filter(l => l.includes('voice key held in memory')).length : 0
const until = async (f: () => boolean, ms = 15000) => { const t = Date.now(); while (!f()) { if (Date.now() - t > ms) throw new Error('timeout ' + f); await Bun.sleep(50) } }
let mid = 300, n = 0
const ok = (s: string) => console.log(`ok ${++n} - ${s}`)
const voice = async () => {
  const want = inbox.length + 1
  mock.push({ message_id: ++mid, date: 1700000000, from: { id: 1, is_bot: false, first_name: 'A', username: 'adhika' }, chat: { id: 1, type: 'private', first_name: 'A' },
    voice: { file_id: 'VOICE1', file_unique_id: `u${mid}`, file_size: 4, mime_type: 'audio/ogg' } })
  await until(() => inbox.length >= want)
  return inbox[want - 1].meta.transcript
}
try {
  await until(() => held() === 1)
  await client.connect(new StdioClientTransport({ command: BRIDGE, args: [], env: { ...env, TELEGRAM_ROUTE: 'dm:1', TELEGRAM_ROUTE_ADMIN: '1' } }))

  assert.equal(await voice(), 'halo')
  assert.equal(await voice(), 'halo')
  assert.deepEqual(lines(runs), ['key-one', 'key-one'])
  assert.equal(lines(fetches).length, 1)
  ok('one fetch at startup serves every voice note')

  writeFileSync(current, 'key-two')
  assert.equal(await voice(), 'halo')
  assert.deepEqual(lines(runs).slice(2), ['key-one', 'none'], 'refused key, then a run that fetches its own')
  await until(() => held() === 2)
  assert.equal(await voice(), 'halo')
  assert.equal(lines(runs).at(-1), 'key-two')
  assert.equal(lines(fetches).length, 2)
  ok('a rotated key is replaced without losing the voice note')

  assert.ok(!/key-(one|two)/.test(readFileSync(errFile, 'utf8')))
  ok('the key never reaches the log')
  console.log(`voice key checks passed (${n})`)
} finally { await client.close().catch(() => {}); router.kill(); mock.stop() }
process.exit(0)
