import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test, type TestContext } from 'node:test'
import { createSync, type Session, type Storage } from './client.ts'
import { defineChange, defineQuery, on, type KindDef, type StandardSchemaV1 } from './index.ts'
import { createTestSync } from './testing/index.ts'
import { nodeStorage } from './testing/storage.ts'

const ints: StandardSchemaV1<{ itemId: string; delta: number }> = {
  '~standard': {
    version: 1,
    vendor: 'test',
    validate: (v: any) => (Number.isInteger(v?.delta) ? { value: v } : { issues: [{ message: 'delta must be a whole number' }] }),
  },
}
const adjust = defineChange('stock.adjust', 1, { payload: ints, apply: () => {} })

function setup(t: { after(fn: () => void): void }) {
  const dir = mkdtempSync(join(tmpdir(), 'exact-sync-client-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  let user: string | null = 'alex'
  const storage = nodeStorage(dir)
  const client = (s: Storage = storage) =>
    createSync({ storage: s, db: 'app:/data/sync.db', url: '/changes', kinds: [adjust], session: (): Session => (user ? { user, headers: {} } : null) })
  // Read the device file directly, as the next app launch would find it.
  const read = (sql: string) => {
    const db = new DatabaseSync(join(dir, 'data/sync.db'))
    try {
      return db.prepare(sql).all().map((row) => ({ ...row }))
    } finally {
      db.close()
    }
  }
  return { dir, storage, client, read, signIn: (u: string | null) => void (user = u) }
}
const outbox = (s: ReturnType<typeof setup>) => s.read('SELECT user_id, seq, kind, payload FROM outbox ORDER BY user_id, seq')
const clientId = (s: ReturnType<typeof setup>) => String(s.read("SELECT value FROM meta WHERE key = 'clientId'")[0].value)

test('an enqueue survives a restart, and seq keeps counting after deletes and restarts', async (t) => {
  const s = setup(t)
  const id = await s.client().enqueue(adjust({ itemId: 'milk', delta: 1 }))
  assert.match(id, /^[0-9a-f-]{36}$/)
  await s.client().enqueue(adjust({ itemId: 'milk', delta: 2 }))
  const before = clientId(s)
  // Sent rows are deleted (#5's job); the next change must still be 3, not 1 or 2.
  const db = new DatabaseSync(join(s.dir, 'data/sync.db'))
  db.exec('DELETE FROM outbox')
  db.close()
  await s.client().enqueue(adjust({ itemId: 'milk', delta: 3 }))
  assert.deepEqual(outbox(s), [{ user_id: 'alex', seq: 3, kind: 'stock.adjust@1', payload: '{"itemId":"milk","delta":3}' }])
  assert.equal(clientId(s), before, 'the install keeps its clientId')
})

test('two users on one install get separate counts, which survive sign-out', async (t) => {
  const s = setup(t)
  await s.client().enqueue(adjust({ itemId: 'a', delta: 1 }))
  s.signIn('sam')
  await s.client().enqueue(adjust({ itemId: 'b', delta: 1 }))
  await s.client().enqueue(adjust({ itemId: 'c', delta: 1 }))
  s.signIn(null)
  await assert.rejects(s.client().enqueue(adjust({ itemId: 'd', delta: 1 })), /sign in/)
  s.signIn('alex')
  await s.client().enqueue(adjust({ itemId: 'e', delta: 1 }))
  assert.deepEqual(outbox(s).map((r) => `${r.user_id}:${r.seq}`), ['alex:1', 'alex:2', 'sam:1', 'sam:2'])
})

test('wipe() gives a new clientId and counts start at 1', async (t) => {
  const s = setup(t)
  await s.client().enqueue(adjust({ itemId: 'a', delta: 1 }))
  await s.client().enqueue(adjust({ itemId: 'b', delta: 1 }))
  const before = clientId(s)
  await s.client().wipe()
  assert.notEqual(clientId(s), before)
  assert.deepEqual(outbox(s), [])
  await s.client().enqueue(adjust({ itemId: 'c', delta: 1 }))
  assert.deepEqual(outbox(s).map((r) => r.seq), [1])
})

test('a bad payload or unknown kind is rejected without touching the outbox', async (t) => {
  const s = setup(t)
  await s.client().enqueue(adjust({ itemId: 'a', delta: 1 }))
  await assert.rejects(s.client().enqueue(adjust({ itemId: 'a', delta: 1.5 })), /delta must be a whole number/)
  await assert.rejects(s.client().enqueue({ kind: 'stock.adjust@2', payload: { itemId: 'a', delta: 1 } }), /unknown kind/)
  await s.client().enqueue(adjust({ itemId: 'a', delta: 2 }))
  assert.deepEqual(outbox(s).map((r) => r.seq), [1, 2], 'no seq was spent on the rejected ones')
})

test('clients made per call share one queue: never two connections at once', async (t) => {
  const s = setup(t)
  let open = 0
  let most = 0
  const counting: Storage = {
    sqlite: {
      async open(path) {
        most = Math.max(most, ++open)
        const db = await s.storage.sqlite.open(path)
        await new Promise((r) => setTimeout(r, 2)) // widen the window for an overlap
        return { ...db, close: async () => (open--, db.close()) }
      },
    },
  }
  await Promise.all(Array.from({ length: 20 }, (_, i) => s.client(counting).enqueue(adjust({ itemId: 'x', delta: i }))))
  assert.equal(most, 1)
  assert.deepEqual(outbox(s).map((r) => r.seq), Array.from({ length: 20 }, (_, i) => i + 1))
})

test('a close that fails after a committed enqueue still reports it saved', async (t) => {
  const s = setup(t)
  const flaky: Storage = {
    sqlite: {
      async open(path) {
        const db = await s.storage.sqlite.open(path)
        return { ...db, close: async () => (await db.close(), Promise.reject(new Error('close failed'))) }
      },
    },
  }
  await s.client(flaky).enqueue(adjust({ itemId: 'a', delta: 1 }))
  assert.equal(outbox(s).length, 1)
})

test('an old outbox schema is upgraded in place, keeping its rows and seq', async (t) => {
  const s = setup(t)
  await s.client().enqueue(adjust({ itemId: 'a', delta: 1 }))
  // Turn the file back into schema 1: the outbox before retry_at, attempts, last_error and stuck_since, and no seen or sent.
  const db = new DatabaseSync(join(s.dir, 'data/sync.db'))
  db.exec(`ALTER TABLE outbox DROP COLUMN retry_at; ALTER TABLE outbox DROP COLUMN attempts; ALTER TABLE outbox DROP COLUMN last_error;
    ALTER TABLE outbox DROP COLUMN stuck_since; DROP TABLE seen; DROP TABLE sent;
    UPDATE meta SET value = '1' WHERE key = 'schema'`)
  db.close()
  await s.client().enqueue(adjust({ itemId: 'b', delta: 1 }))
  assert.deepEqual(s.read('SELECT seq, attempts, retry_at, last_error, stuck_since FROM outbox ORDER BY seq'), [
    { seq: 1, attempts: 0, retry_at: null, last_error: null, stuck_since: null },
    { seq: 2, attempts: 0, retry_at: null, last_error: null, stuck_since: null },
  ])
  assert.equal(s.read("SELECT value FROM meta WHERE key = 'schema'")[0].value, '4')
  assert.deepEqual(s.read('SELECT * FROM seen'), [])
})

test('storage codes agent and unsupported say there is no device database', async (t) => {
  const s = setup(t)
  for (const code of ['agent', 'unsupported']) {
    const none: Storage = { sqlite: { open: async () => Promise.reject(Object.assign(new Error('nope'), { code })) } }
    await assert.rejects(s.client(none).enqueue(adjust({ itemId: 'a', delta: 1 })), { code, message: /no device database here/ })
  }
  // Other errors pass through untouched, and the queue still runs afterwards.
  const broken: Storage = { sqlite: { open: async () => Promise.reject(Object.assign(new Error('disk full'), { code: 'io' })) } }
  await assert.rejects(s.client(broken).enqueue(adjust({ itemId: 'a', delta: 1 })), { message: 'disk full' })
  await s.client().enqueue(adjust({ itemId: 'a', delta: 1 }))
  assert.equal(outbox(s).length, 1)
})

// Flush (#5), through the harness: the real client and changesHandler over a fake network.
const add = defineChange('stock.add', 1, {
  payload: ints,
  apply: (tx, c) => tx.run('UPDATE stock SET qty = qty + ? WHERE id = ?', [c.delta, c.itemId]),
})
type Answer = (req: Request) => Response | Promise<Response>

function harness(t: TestContext) {
  // `serve` stands in for the server; by default it is the real one. Every request body is kept.
  const sent: any[] = []
  let serve: Answer = (req) => s.server.handler(req)
  const s = createTestSync({ kinds: [add], routes: { '/changes': async (req) => (sent.push(await req.clone().json()), serve(req)) } })
  s.server.db.exec("CREATE TABLE stock (id TEXT PRIMARY KEY, qty INTEGER); INSERT INTO stock VALUES ('milk', 0)")
  t.after(() => s.close())
  t.mock.timers.enable({ apis: ['Date'], now: T0 })
  t.mock.method(Math, 'random', () => 0.5) // no jitter
  const qty = () => Number(s.server.db.prepare("SELECT qty FROM stock WHERE id = 'milk'").get()?.qty)
  return { s, sent, qty, serve: (answer: Answer | null) => void (serve = answer ?? ((req) => s.server.handler(req))) }
}
const T0 = 1_800_000_000_000
const milk = (delta: number) => add({ itemId: 'milk', delta })

test('a resend after a lost reply sends the same ids and seqs, and counts once', async (t) => {
  const { s, sent, qty } = harness(t)
  await s.client.enqueue(milk(1))
  await s.client.enqueue(milk(2))
  s.network.loseNextReply()
  assert.deepEqual(await s.client.flush(), [], 'nothing heard back')
  assert.equal((await s.client.pending()).length, 2)
  assert.equal((await s.client.pending())[0].retryAt, null, 'no network does not back off')
  const results = await s.client.flush()
  assert.equal(results.length, 2)
  assert.equal(qty(), 3)
  assert.deepEqual(sent[1], sent[0])
  assert.deepEqual(sent[0].changes.map((c: any) => [c.seq, c.userId, c.kind, c.payload]), [
    [1, 'alex', 'stock.add@1', { itemId: 'milk', delta: 1 }],
    [2, 'alex', 'stock.add@1', { itemId: 'milk', delta: 2 }],
  ])
})

test('a stuck change holds the line with growing backoff until the server is fixed, then the wait resets', async (t) => {
  const { s, sent, qty, serve } = harness(t)
  serve(() => Response.json({ error: 'database down' }, { status: 500 }))
  await s.client.enqueue(milk(1))
  await s.client.enqueue(milk(2))
  await s.client.flush()
  let [head, next] = await s.client.pending()
  assert.deepEqual([head.retryAt, head.stuckSince, head.lastError], [T0 + 2000, T0, 'database down'])
  assert.deepEqual([next.retryAt, next.stuckSince], [null, null], 'only the head carries the wait')
  assert.deepEqual(await s.client.waiting(), { count: 2, error: 'database down', stuckSince: T0 })

  t.mock.timers.setTime(T0 + 1999)
  await s.client.flush()
  assert.equal(sent.length, 1, 'no request before retryAt')
  t.mock.timers.setTime(T0 + 2000)
  await s.client.flush()
  assert.equal(sent.length, 2)
  assert.equal((await s.client.pending())[0].retryAt, T0 + 2000 + 4000)
  await s.client.flush({ now: true })
  assert.equal(sent.length, 3, 'now skips the wait')
  assert.equal((await s.client.pending())[0].retryAt, T0 + 2000 + 8000)

  t.mock.timers.setTime(T0 + 60_000)
  s.network.off()
  await s.client.flush()
  assert.equal((await s.client.pending())[0].retryAt, T0 + 10_000, 'offline does not grow the wait')
  s.network.on()

  serve(null)
  await s.client.flush()
  assert.equal(qty(), 3)
  assert.deepEqual(await s.client.waiting(), { count: 0, error: null, stuckSince: null })

  serve(() => new Response('bad gateway', { status: 502 }))
  await s.client.enqueue(milk(4))
  await s.client.flush()
  ;[head] = await s.client.pending()
  assert.deepEqual([head.retryAt, head.stuckSince, head.lastError], [T0 + 60_000 + 2000, T0 + 60_000, 'HTTP 502'])
})

test("an older server's whole-batch retry leaves the outbox untouched; a per-change retry stops the line there", async (t) => {
  const { s, qty, serve } = harness(t)
  for (const d of [1, 2, 3]) await s.client.enqueue(milk(d))
  const before = await s.client.pending()
  serve(() => Response.json({ retry: true }))
  assert.deepEqual(await s.client.flush(), [])
  const after = await s.client.pending()
  assert.deepEqual(after.map(({ id, seq, payload }) => ({ id, seq, payload })), before.map(({ id, seq, payload }) => ({ id, seq, payload })))
  assert.equal(after[0].retryAt, T0 + 2000)
  assert.match(after[0].lastError!, /request version/)

  // The first change goes through, the second can't be applied yet.
  serve(async (req) => {
    const { changes } = await req.json()
    return Response.json({ results: [{ id: changes[0].id, ok: true }, { id: changes[1].id, ok: false, retry: true }] })
  })
  assert.deepEqual(await s.client.flush({ now: true }), [{ id: before[0].id, ok: true }])
  const left = await s.client.pending()
  assert.deepEqual(left.map((c) => c.seq), [2, 3])
  assert.deepEqual([left[0].retryAt, left[0].stuckSince], [T0 + 2000, T0])
  assert.match(left[0].lastError!, /can't apply/)
  assert.equal(qty(), 0)
})

test('a 401 keeps everything and waits for a token, not a timer; Retry-After and timeouts back off', async (t) => {
  const { s, sent, serve } = harness(t)
  await s.client.enqueue(milk(1))
  serve(() => Response.json({ error: 'token expired' }, { status: 401 }))
  await s.client.flush()
  await s.client.flush()
  assert.equal(sent.length, 2, 'a 401 sets no retryAt')
  assert.deepEqual(await s.client.waiting(), { count: 1, error: 'token expired', stuckSince: null })

  serve(() => new Response(null, { status: 503, headers: { 'retry-after': new Date(T0 + 45_000).toUTCString() } }))
  await s.client.flush()
  assert.equal((await s.client.pending())[0].retryAt, T0 + 45_000)
  serve(() => new Response(null, { status: 503, headers: { 'retry-after': '30' } }))
  await s.client.flush({ now: true })
  assert.equal((await s.client.pending())[0].retryAt, T0 + 30_000)

  t.mock.timers.setTime(T0 + 30_000)
  serve(() => Promise.reject(Object.assign(new Error('slow'), { name: 'FetchError', kind: 'Timeout' })))
  await s.client.flush()
  const [head] = await s.client.pending()
  assert.deepEqual([head.retryAt, head.lastError, head.stuckSince], [T0 + 30_000 + 8000, 'timed out', T0])
})

test('more than 100 changes go in batches of 100, oldest first', async (t) => {
  const { s, sent, qty } = harness(t)
  for (let i = 0; i < 101; i++) await s.client.enqueue(milk(1))
  assert.equal((await s.client.flush()).length, 101)
  assert.deepEqual(sent.map((b) => [b.changes[0].seq, b.changes.length]), [[1, 100], [101, 1]])
  assert.equal(qty(), 101)
})

test('a 4xx that resending cannot fix waits for the launch or reconnect send; 429 backs off as usual', async (t) => {
  const { s, sent, qty, serve } = harness(t)
  await s.client.enqueue(milk(1))
  serve(() => Response.json({ error: 'change belongs to another user' }, { status: 403 }))
  await s.client.flush()
  t.mock.timers.setTime(T0 + 365 * 24 * 3600_000)
  await s.client.flush()
  assert.equal(sent.length, 1, 'no plain flush resends it, however late')
  assert.deepEqual(await s.client.waiting(), { count: 1, error: 'change belongs to another user', stuckSince: T0 })

  serve(() => new Response(null, { status: 429 }))
  await s.client.flush({ now: true })
  assert.equal(sent.length, 2, 'the launch or reconnect send tries again')
  assert.equal((await s.client.pending())[0].retryAt, T0 + 365 * 24 * 3600_000 + 4000)

  serve(null)
  await s.client.flush({ now: true })
  assert.equal(qty(), 1)
  assert.deepEqual(await s.client.waiting(), { count: 0, error: null, stuckSince: null })
})

test('overlapping flushes run one at a time: the line is posted once and both calls finish', async (t) => {
  const { s, sent, qty } = harness(t)
  await s.client.enqueue(milk(1))
  s.network.delay(20)
  const [a, b] = await Promise.all([s.client.flush(), s.client.flush({ now: true })])
  assert.equal(sent.length, 1)
  assert.deepEqual([a.length, b.length], [1, 0])
  assert.equal(qty(), 1)
})

test("the flush request carries Exact's 30 s deadline, so a server that never answers ends as a Timeout", async (t) => {
  const s = setup(t)
  const inits: ((RequestInit & { exactTimeout?: number }) | undefined)[] = []
  const send = async (_url: string, init?: RequestInit & { exactTimeout?: number }) => (inits.push(init), Response.json({ results: [] }))
  const client = createSync({ storage: s.storage, db: 'app:/data/sync.db', url: '/api', kinds: [adjust], session: () => ({ user: 'alex', headers: {} }), fetch: send })
  await client.enqueue(adjust({ itemId: 'a', delta: 1 }))
  await client.flush()
  assert.equal(inits[0]?.exactTimeout, 30_000)
})

test("an answer that doesn't line up with the request deletes nothing and backs off", async (t) => {
  const { s, qty, serve } = harness(t)
  await s.client.enqueue(milk(1))
  await s.client.enqueue(milk(2))
  for (const answer of [{ results: [{ id: 'nope', ok: true }] }, { ok: true }, 'not json']) {
    serve(() => (typeof answer === 'string' ? new Response(answer) : Response.json(answer)))
    assert.deepEqual(await s.client.flush({ now: true }), [])
    const line = await s.client.pending()
    assert.equal(line.length, 2)
    assert.match(line[0]?.lastError ?? '', /unexpected answer/)
  }
  assert.equal(qty(), 0)
})

test('after an app update, a change saved under the old version still shows, upgraded through from', async (t) => {
  const s = setup(t)
  const rows: StandardSchemaV1<{ id: string; qty: number }[]> = { '~standard': { version: 1, vendor: 'test', validate: (v: any) => ({ value: v }) } }
  const stock = defineQuery('stock', { params: rows, rows, fetch: async (_params, ctx) => (await ctx.fetch(`${ctx.url}/stock`)).json() })
  const v1 = defineChange('stock.count', 1, {
    payload: ints,
    optimistic: (c) => [on(stock, [], (r) => r.map((l) => ({ ...l, qty: l.qty + c.delta })))],
    apply: () => {},
  })
  const by: StandardSchemaV1<{ by: number }> = { '~standard': { version: 1, vendor: 'test', validate: (v: any) => ({ value: v }) } }
  const v2 = defineChange('stock.count', 2, {
    payload: by,
    optimistic: (c) => [on(stock, [], (r) => r.map((l) => ({ ...l, qty: l.qty + c.by })))],
    apply: () => {},
    from: { 1: (old: { delta: number }) => ({ by: old.delta * 10 }) },
  })
  const offline = async () => Promise.reject(Object.assign(new Error('down'), { name: 'FetchError', kind: 'Network' }))
  const online = async () => Response.json([{ id: 'milk', qty: 1 }])
  const make = (kinds: KindDef[], fetch: () => Promise<Response> = offline) =>
    createSync({ storage: s.storage, db: 'app:/data/sync.db', url: 'http://api.test', kinds, session: () => ({ user: 'alex', headers: {} }), fetch })
  await make([v1], online).load(stock, [])
  await make([v1]).enqueue(v1({ itemId: 'milk', delta: 2 }))
  assert.deepEqual(await make([v1]).view(stock, []), [{ id: 'milk', qty: 3 }])
  assert.deepEqual(await make([v2]).view(stock, []), [{ id: 'milk', qty: 21 }])
  assert.deepEqual(await make([v2]).load(stock, []), [{ id: 'milk', qty: 21 }], 'offline, load falls back the same way')
  const none: StandardSchemaV1<{ id: string; qty: number }[]> = { '~standard': { version: 1, vendor: 'test', validate: () => ({ issues: [{ message: 'new shape' }] }) } }
  const reshaped = defineQuery('stock', { params: rows, rows: none, fetch: stock.fetch })
  assert.equal(await make([v2]).view(reshaped, []), undefined, "a saved answer this build's rows reject counts as nothing saved")
})
