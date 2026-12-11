// Minimal fake Bot API for tests: long-polling getUpdates (counts concurrent pollers),
// getMe, and a generic recorder for every other method.
export function startMock(port: number, token: string) {
  const updates: any[] = []; let nextId = 100; const calls: { method: string; body: any }[] = []
  // file_id -> file_path, and file_path -> bytes: what getFile + /file/bot serve.
  const fileIds = new Map<string, string>(); const files = new Map<string, Uint8Array>()
  let concurrent = 0, maxConcurrent = 0; let msgId = 5000
  const server = Bun.serve({ port, async fetch(req) {
    const url = new URL(req.url); const method = url.pathname.split('/').pop()!
    // file download: the Bot API serves /file/bot<token>/<file_path>, not a JSON method
    if (url.pathname.startsWith(`/file/bot${token}/`)) {
      const p = url.pathname.slice(`/file/bot${token}/`.length)
      calls.push({ method: 'download', body: { path: p } })
      return new Response(files.get(p) ?? new Uint8Array(), { headers: { 'content-type': 'application/octet-stream' } })
    }
    if (!url.pathname.startsWith(`/bot${token}/`)) return Response.json({ ok: false, description: 'unauthorized' }, { status: 401 })
    // Methods arrive either as JSON (the router) or as a form (the shell scripts' `curl --data-urlencode`),
    // so a test can assert on what a script sent, not only on what the router sent.
    const raw = await req.text()
    let body: any = {}
    try {
      if (raw.trim().startsWith('{')) body = JSON.parse(raw)
      else if (raw) body = Object.fromEntries(new URLSearchParams(raw))
    } catch { body = {} }   // a multipart upload: nothing to assert on here
    if (method === 'getUpdates') {
      concurrent++; maxConcurrent = Math.max(maxConcurrent, concurrent)
      try {
        const deadline = Date.now() + (body.timeout ?? 0) * 1000
        while (true) {
          const out = updates.filter(u => u.update_id >= (body.offset ?? 0))
          if (out.length || Date.now() >= deadline) return Response.json({ ok: true, result: out })
          await Bun.sleep(20)
        }
      } finally { concurrent-- }
    }
    calls.push({ method, body })
    if (method === 'getMe') return Response.json({ ok: true, result: { id: 42, is_bot: true, first_name: 'Test', username: 'semar_test_bot', can_join_groups: true, can_read_all_group_messages: true, supports_inline_queries: false } })
    // getFile: a file id the test registered, or one it did not (the Bot API answers with an error)
    if (method === 'getFile') {
      const path = fileIds.get(body.file_id)
      return path
        ? Response.json({ ok: true, result: { file_id: body.file_id, file_path: path, file_size: (files.get(path) ?? new Uint8Array()).length } })
        : Response.json({ ok: false, description: 'Bad Request: invalid file_id' }, { status: 400 })
    }
    if (method === 'sendMessage') return Response.json({ ok: true, result: { message_id: ++msgId, date: 0, chat: { id: body.chat_id, type: 'private' }, text: body.text } })
    return Response.json({ ok: true, result: true })
  } })
  return {
    calls, stats: () => ({ maxConcurrent }), stop: () => server.stop(true),
    sent: () => calls.filter(c => c.method === 'sendMessage').map(c => c.body),
    pushUpdate: (u: any) => updates.push({ update_id: nextId++, ...u }),
    // Register a downloadable file: addFile('F1', 'voice/a.oga', bytes)
    addFile: (fileId: string, path: string, bytes: Uint8Array | string) => {
      fileIds.set(fileId, path)
      files.set(path, typeof bytes === 'string' ? new TextEncoder().encode(bytes) : bytes)
    },
    push: (message: any) => updates.push({ update_id: nextId++, message }),
    // Telegram forgets an update once the poller's offset has passed it; a router restart must not
    // be able to re-fetch old updates, so tests clear the queue at that point.
    clear: () => { updates.length = 0 },
  }
}
