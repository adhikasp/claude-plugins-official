// Ingress enrichment, in the router instead of each harness: a photo reaches the session as a local
// path, a voice note as words, and a download that fails degrades to the file id rather than losing
// the message. Runs the real router against the fake Bot API (mock-telegram serves getFile + file).
// Run: bun router/enrich.test.ts   (from external_plugins/telegram)
import { startMock } from './mock-telegram'
import { Client } from '@modelcontextprotocol/sdk/client/index.js'
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js'
import { strict as assert } from 'node:assert'
import { mkdtempSync, writeFileSync, existsSync, readFileSync, statSync, chmodSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

const TOKEN = 'T3', PORT = 18994
const ROUTER_BIN = process.env.ROUTER_BIN ?? resolve(import.meta.dir, '..', 'router-rs/target/release/tg-router')
const BRIDGE = process.env.BRIDGE ?? resolve(import.meta.dir, '..', 'bridge/target/release/tg-bridge')
const dir = mkdtempSync(join(tmpdir(), 'tg-enrich-')); const STATE = join(dir, 's')
Bun.spawnSync(['mkdir', '-p', STATE])
writeFileSync(join(STATE, 'access.json'), JSON.stringify({ dmPolicy: 'allowlist', allowFrom: ['1'], groups: {} }))
// A stand-in for scripts/semar/transcribe: prints the transcript on stdout, which is the contract.
const transcribe = join(dir, 'transcribe.sh')
writeFileSync(transcribe, '#!/bin/sh\necho "halo apa kabar, ini pesan suara"\n'); chmodSync(transcribe, 0o755)
const env = { ...Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^TELEGRAM_/.test(k))),
  TELEGRAM_BOT_TOKEN: TOKEN, TELEGRAM_API_ROOT: `http://localhost:${PORT}`, TELEGRAM_STATE_DIR: STATE,
  TELEGRAM_HISTORY_DIR: join(STATE, 'routes'), TELEGRAM_ACCESS_MODE: 'static',
  TELEGRAM_ROUTER_SOCK: join(STATE, 'router.sock'), TELEGRAM_TRANSCRIBE_CMD: transcribe,
  TELEGRAM_TRANSCRIBE_TIMEOUT: '20' } as Record<string, string>
const mock = startMock(PORT, TOKEN)
mock.addFile('VOICE1', 'voice/a.oga', new Uint8Array([0x4f, 0x67, 0x67, 0x53]))
mock.addFile('PHOTO1', 'photos/b.jpg', new Uint8Array([0xff, 0xd8, 0xff, 0xd9]))
const router = Bun.spawn([ROUTER_BIN], { env: { ...env, TELEGRAM_SPAWN_CMD: 'true' }, stdout: 'ignore', stderr: 'inherit' })
const inbox: any[] = []
const client = new Client({ name: 't', version: '0' }, { capabilities: {} })
client.fallbackNotificationHandler = async (n: any) => { if (n.method === 'notifications/claude/channel') inbox.push(n.params) }
await client.connect(new StdioClientTransport({ command: BRIDGE, args: [], env: { ...env, TELEGRAM_ROUTE: 'dm:1', TELEGRAM_ROUTE_ADMIN: '1' } }))
const until = async (f: () => boolean, ms = 15000) => { const t = Date.now(); while (!f()) { if (Date.now() - t > ms) throw new Error('timeout ' + f); await Bun.sleep(50) } }
const user = { id: 1, is_bot: false, first_name: 'A', username: 'adhika' }
const chat = { id: 1, type: 'private', first_name: 'A' }
let mid = 200
const dm = (extra: any) => ({ message_id: ++mid, date: 1700000000, from: user, chat, ...extra })
let n = 0; const ok = (s: string) => console.log(`ok ${++n} - ${s}`)
await Bun.sleep(800)

// 1. photo: downloaded on the route's worker, the session gets a readable path
mock.push(dm({ photo: [{ file_id: 'PHOTO1', file_unique_id: 'u1', width: 10, height: 10, file_size: 4 }], caption: 'lihat ini' }))
await until(() => inbox.length >= 1)
const pm = inbox[0].meta
assert.equal(pm.attachment_kind, 'photo')
assert.ok(pm.image_path && existsSync(pm.image_path), 'photo downloaded to a local path')
assert.ok(statSync(pm.image_path).size > 0)
assert.equal(inbox[0].content, 'lihat ini', 'a photo caption is not decorated with an attachment line')
ok('photo arrives as image_path')

// 2. voice note: downloaded and transcribed before the session sees it
mock.push(dm({ voice: { file_id: 'VOICE1', file_unique_id: 'u2', file_size: 4, mime_type: 'audio/ogg' } }))
await until(() => inbox.length >= 2, 20000)
const vm = inbox[1].meta
assert.ok(vm.attachment_path && existsSync(vm.attachment_path), 'voice note downloaded')
assert.equal(vm.attachment_path, inbox[1].meta.attachment_path)
assert.equal(vm.transcript, 'halo apa kabar, ini pesan suara')
assert.ok(String(inbox[1].content).includes('[voice note transcript]\nhalo apa kabar, ini pesan suara'), 'transcript is in content')
assert.ok(!String(inbox[1].content).includes('attachment_file_id'), 'content does not leak the file id')
ok('voice note arrives as a transcript')

// 3. a file the Bot API cannot hand out: the frame still arrives, with the file id to retry
mock.push(dm({ document: { file_id: 'MISSING', file_unique_id: 'u3', file_name: 'x.pdf', file_size: 9, mime_type: 'application/pdf' } }))
await until(() => inbox.length >= 3)
const dm3 = inbox[2]
assert.equal(dm3.meta.attachment_file_id, 'MISSING')
assert.ok(!dm3.meta.attachment_path, 'no path for a file that could not be fetched')
assert.ok(String(dm3.content).includes('[document attached: x.pdf]'))
ok('a failed download degrades to the file id')

// 4. order is kept: text queued behind a slow voice note is delivered after it, not before
const before = inbox.length
mock.push(dm({ voice: { file_id: 'VOICE1', file_unique_id: 'u4', file_size: 4, mime_type: 'audio/ogg' } }))
mock.push(dm({ text: 'setelah voice note' }))
await until(() => inbox.length >= before + 2, 20000)
assert.ok(String(inbox[before].content).includes('voice note transcript'))
assert.equal(inbox[before + 1].content, 'setelah voice note')
ok('a message behind a voice note keeps its order')

// 5. history.jsonl records the enriched inbound line
const hist = join(STATE, 'routes', 'dm-1', 'history.jsonl')
await until(() => existsSync(hist))
assert.ok(readFileSync(hist, 'utf8').includes('voice note transcript') || readFileSync(hist, 'utf8').includes('[voice]'))
ok('history keeps the inbound line')

console.log(`enrichment checks passed (${n})`)
await client.close(); router.kill(); mock.stop(); process.exit(0)
