import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { createSync, type Storage } from '../client.ts'
import { defineChange, defineQuery, on, refuse, type KindDef, type StandardSchemaV1 } from '../index.ts'
import { createTestSync, type TestSync } from './index.ts'
import { nodeStorage } from './storage.ts'

// oxlint-disable-next-line typescript/consistent-type-assertions -- a test schema that accepts any value as T
const anything = <T>(): StandardSchemaV1<T> => ({ '~standard': { version: 1, vendor: 'test', validate: (value) => ({ value: value as T }) } })
const adjust = defineChange('stock.adjust', 1, {
  payload: anything<{ itemId: string; delta: number }>(),
  apply: async (tx, c) => {
    if (c.itemId === 'gone') throw refuse('item removed')
    await tx.run('UPDATE stock SET qty = qty + ? WHERE id = ?', [c.delta, c.itemId])
  },
})

function setup(t: { after(fn: () => void): void }, options: { user?: string } = {}) {
  const s = createTestSync({ kinds: [adjust], ...options })
  s.server.db.exec("CREATE TABLE stock (id TEXT PRIMARY KEY, qty INTEGER); INSERT INTO stock VALUES ('milk', 0)")
  t.after(() => s.close())
  return s
}
const qty = (s: ReturnType<typeof setup>) => Number(s.server.db.prepare("SELECT qty FROM stock WHERE id = 'milk'").get()?.qty)

test('PRD example: offline taps, restart, lost reply, counted once', async (t) => {
  const s = setup(t)
  s.network.off()
  for (let i = 0; i < 3; i++) await s.client.enqueue(adjust({ itemId: 'milk', delta: 1 }))
  await s.client.flush()
  assert.equal(qty(s), 0)

  await s.restart()
  assert.equal((await s.client.pending()).length, 3)

  s.network.on()
  s.network.loseNextReply()
  await s.client.flush()
  assert.equal(qty(s), 3, 'the server applied the batch')
  assert.equal((await s.client.pending()).length, 3, 'the device never heard back, so it keeps them')

  await s.client.flush()
  assert.equal(qty(s), 3, 'the resend is not counted again')
  assert.deepEqual(await s.client.pending(), [])
})

test('a duplicated request is counted once', async (t) => {
  const s = setup(t)
  await s.client.enqueue(adjust({ itemId: 'milk', delta: 5 }))
  s.network.duplicateNextRequest()
  await s.client.flush()
  assert.equal(qty(s), 5)
  assert.deepEqual(await s.client.pending(), [])
})

test('restart mid-flush: the server applies, the reply is lost, the resend counts once', async (t) => {
  const s = setup(t)
  await s.client.enqueue(adjust({ itemId: 'milk', delta: 2 }))
  s.network.delay(20)
  const inFlight = s.client.flush()
  await s.restart()
  await inFlight
  assert.equal(qty(s), 2)
  assert.equal((await s.client.pending()).length, 1)

  s.network.delay(0)
  await s.client.flush()
  assert.equal(qty(s), 2)
  assert.deepEqual(await s.client.pending(), [])
})

test("another user's changes wait for them; signed out gets 401 and keeps everything", async (t) => {
  const s = setup(t, { user: 'sam' })
  await s.client.enqueue(adjust({ itemId: 'milk', delta: 10 }))
  s.signIn('alex')
  await s.client.enqueue(adjust({ itemId: 'milk', delta: 1 }))
  await s.client.flush()
  assert.equal(qty(s), 1)
  assert.deepEqual((await s.client.pending()).map((c) => c.userId), ['sam'])

  s.signIn(null)
  const res = await s.server.handler(new Request('http://x/changes', { method: 'POST', body: '{"v":1,"changes":[]}' }))
  assert.equal(res.status, 401)

  s.signIn('sam')
  await s.client.flush()
  assert.equal(qty(s), 11)
})

test('a refused change leaves the outbox and the line moves on', async (t) => {
  const s = setup(t)
  await s.client.enqueue(adjust({ itemId: 'gone', delta: 1 }))
  await s.client.enqueue(adjust({ itemId: 'milk', delta: 4 }))
  await s.client.flush()
  assert.equal(qty(s), 4)
  assert.deepEqual(await s.client.pending(), [])
})

test("the app's routes answer through the fake network, which can go off", async (t) => {
  const s = createTestSync({ kinds: [adjust], routes: { '/stock': (_req, { db }) => Response.json(db.prepare("SELECT qty FROM stock WHERE id = 'milk'").get()) } })
  s.server.db.exec("CREATE TABLE stock (id TEXT PRIMARY KEY, qty INTEGER); INSERT INTO stock VALUES ('milk', 7)")
  t.after(() => s.close())
  assert.deepEqual(await (await s.fetch('/stock')).json(), { qty: 7 })
  assert.equal((await s.fetch('/nope')).status, 404)
  s.network.off()
  await assert.rejects(s.fetch('/stock'), { name: 'FetchError', kind: 'Network' })
})

type Line = { id: string; qty: number }
const lines: StandardSchemaV1<Line[]> = {
  '~standard': {
    version: 1,
    vendor: 'test',
    validate: (v: any) =>
      Array.isArray(v) && v.every((l) => typeof l?.id === 'string' && typeof l?.qty === 'number') ? { value: v } : { issues: [{ message: 'not stock lines' }] },
  },
}
const stock = defineQuery('stock', {
  params: anything<{ storeId: string; aisle: string }>(),
  get: ({ storeId, aisle }) => `/stores/${storeId}/stock?aisle=${aisle}`,
  rows: lines,
})
const count = defineChange('stock.count', 1, {
  payload: anything<{ storeId: string; itemId: string; delta: number }>(),
  optimistic: (c) => [on(stock, { aisle: 'all', storeId: c.storeId }, (rows) => rows.map((l) => (l.id === c.itemId ? { ...l, qty: l.qty + c.delta } : l)))],
  apply: async (tx, c) => tx.run('UPDATE stock SET qty = qty + ? WHERE id = ?', [c.delta, c.itemId]),
})
const s1 = { storeId: 's1', aisle: 'all' }

function reads(t: { after(fn: () => void): void }) {
  const seen: { auth: string | null; path: string }[] = []
  const answer = { broken: false }
  const s = createTestSync({
    kinds: [count],
    queries: [stock],
    routes: {
      '/stores/s1/stock': (req, { db }) => {
        seen.push({ auth: req.headers.get('authorization'), path: new URL(req.url).pathname })
        if (!req.headers.get('authorization')) return new Response('sign in', { status: 401 })
        return Response.json(answer.broken ? [{ id: 'milk', qty: 'two' }] : db.prepare('SELECT id, qty FROM stock ORDER BY id').all())
      },
    },
  })
  s.server.db.exec("CREATE TABLE stock (id TEXT PRIMARY KEY, qty INTEGER); INSERT INTO stock VALUES ('eggs', 5), ('milk', 2)")
  t.after(() => s.close())
  const server = async () => (await s.fetch('/stores/s1/stock', { headers: { authorization: 'Bearer alex' } })).json()
  return { s, seen, answer, server }
}

test('a view shows the saved answer with two waiting changes on top, and only for its own params', async (t) => {
  const { s } = reads(t)
  assert.deepEqual(await s.client.load(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 2 }])
  s.network.off()
  await s.client.enqueue(count({ storeId: 's1', itemId: 'milk', delta: 1 }))
  await s.client.enqueue(count({ storeId: 's1', itemId: 'milk', delta: 2 }))
  await s.client.enqueue(count({ storeId: 's2', itemId: 'eggs', delta: 9 }))
  assert.deepEqual(await s.client.view(stock, { aisle: 'all', storeId: 's1' }), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 5 }])
  assert.equal(await s.client.view(stock, { storeId: 's2', aisle: 'all' }), undefined, 'nothing saved for s2')
  s.signIn('sam')
  assert.deepEqual(await s.client.view(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 2 }], "alex's waiting changes aren't on sam's screen")
})

test('load offline after a restart returns the saved answer plus waiting changes; online, the screen matches the server', async (t) => {
  const { s, server } = reads(t)
  await s.client.load(stock, s1)
  s.network.off()
  await s.client.enqueue(count({ storeId: 's1', itemId: 'milk', delta: 3 }))
  await s.client.enqueue(count({ storeId: 's1', itemId: 'eggs', delta: -1 }))
  await s.restart()
  assert.deepEqual(await s.client.load(stock, s1), [{ id: 'eggs', qty: 4 }, { id: 'milk', qty: 5 }])

  s.network.on()
  const screen = await s.client.load(stock, s1)
  assert.deepEqual(await s.client.pending(), [], 'load sent the outbox first')
  assert.deepEqual(screen, await server())
  assert.deepEqual(screen, [{ id: 'eggs', qty: 4 }, { id: 'milk', qty: 5 }], 'counted once: the overlay is gone, the server has them')
})

test("a get/rows query fetches with the session's URL and headers; an answer that fails rows falls back to the saved answer", async (t) => {
  const { s, seen, answer } = reads(t)
  await s.client.load(stock, s1)
  assert.deepEqual(seen, [{ auth: 'Bearer alex', path: '/stores/s1/stock' }])

  answer.broken = true
  assert.deepEqual(await s.client.load(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 2 }])
  answer.broken = false
  s.signIn(null)
  assert.deepEqual(await s.client.load(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 2 }], 'signed out: the 401 falls back too')
  assert.equal(seen.at(-1)?.auth, null)
  await assert.rejects(s.client.load(stock, { storeId: 's2', aisle: 'all' }), /stock: the server answered 404/, 'nothing saved: the fetch error')
})

test('wipe clears saved answers with the outbox', async (t) => {
  const { s } = reads(t)
  await s.client.load(stock, s1)
  await s.client.remember('custom', { note: 'hi' })
  assert.deepEqual(await s.client.view('custom'), { note: 'hi' })
  await assert.rejects(s.client.remember('custom', undefined), /remember custom: undefined can't be saved as JSON/)
  await s.client.wipe()
  assert.equal(await s.client.view('custom'), undefined)
  s.network.off()
  await assert.rejects(s.client.load(stock, s1), { name: 'FetchError', kind: 'Network' })
})

test('a change the server confirmed stays on screen until a fresh answer includes it, and is never counted twice', async (t) => {
  const { s, answer, server } = reads(t)
  await s.client.load(stock, s1)
  await s.client.enqueue(count({ storeId: 's1', itemId: 'milk', delta: 2 }))
  await s.client.flush()
  assert.deepEqual(await s.client.pending(), [])
  assert.deepEqual(await s.client.view(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 4 }], 'after a send')

  await s.client.enqueue(count({ storeId: 's1', itemId: 'milk', delta: 1 }))
  answer.broken = true
  assert.deepEqual(await s.client.load(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 5 }], "load sent it, then its GET failed")

  answer.broken = false
  const screen = await s.client.load(stock, s1)
  assert.deepEqual(screen, [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 5 }])
  assert.deepEqual(screen, await server())
})

test('a rows schema that transforms the answer reads back from the saved answer', async (t) => {
  type Dated = { id: string; at: Date; qty: number }
  const dated: StandardSchemaV1<unknown, Dated[]> = {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate: (v: any) =>
        Array.isArray(v) && v.every((l) => typeof l?.at === 'string') ? { value: v.map((l) => ({ ...l, at: new Date(l.at) })) } : { issues: [{ message: 'at must be a string' }] },
    },
  }
  const log = defineQuery('log', { params: anything<{ storeId: string }>(), get: () => '/log', rows: dated })
  const bump = defineChange('log.bump', 1, {
    payload: anything<{ storeId: string }>(),
    optimistic: (c) => [on(log, { storeId: c.storeId }, (rows) => rows.map((l) => ({ ...l, qty: l.qty + 1 })))],
    apply: () => {},
  })
  const s = createTestSync({ kinds: [bump], routes: { '/log': () => Response.json([{ id: 'a', at: '2026-12-07T00:00:00.000Z', qty: 1 }]) } })
  t.after(() => s.close())
  const at = new Date('2026-12-07T00:00:00.000Z')
  assert.deepEqual(await s.client.load(log, { storeId: 's1' }), [{ id: 'a', at, qty: 1 }])
  s.network.off()
  await s.client.enqueue(bump({ storeId: 's1' }))
  assert.deepEqual(await s.client.load(log, { storeId: 's1' }), [{ id: 'a', at, qty: 2 }])
})

test('params a schema fills in find the same saved answer as the optimistic that names them', async (t) => {
  const filled: StandardSchemaV1<{ storeId: string; aisle?: string }, { storeId: string; aisle: string }> = {
    '~standard': { version: 1, vendor: 'test', validate: (v: any) => ({ value: { aisle: 'all', ...v } }) },
  }
  const shelf = defineQuery('shelf', { params: filled, get: () => '/stores/s1/stock', rows: lines })
  const put = defineChange('shelf.put', 1, {
    payload: anything<{ delta: number }>(),
    optimistic: (c) => [on(shelf, { storeId: 's1', aisle: 'all' }, (rows) => rows.map((l) => ({ ...l, qty: l.qty + c.delta })))],
    apply: () => {},
  })
  const s = createTestSync({ kinds: [put], routes: { '/stores/s1/stock': () => Response.json([{ id: 'milk', qty: 1 }]) } })
  t.after(() => s.close())
  const fromTheScreen: any = { storeId: 's1' }
  await s.client.load(shelf, fromTheScreen)
  s.network.off()
  await s.client.enqueue(put({ delta: 9 }))
  assert.deepEqual(await s.client.load(shelf, fromTheScreen), [{ id: 'milk', qty: 10 }])
  assert.deepEqual(await s.client.view(shelf, fromTheScreen), [{ id: 'milk', qty: 10 }])
})

test('with two versions of a kind listed in any order, the newest one shows and applies its changes', async (t) => {
  const twice = (version: 1 | 2) =>
    defineChange('stock.twice', version, {
      payload: anything<{ storeId: string; itemId: string; delta: number }>(),
      optimistic: (c) => [on(stock, { storeId: c.storeId, aisle: 'all' }, (rows) => rows.map((l) => (l.id === c.itemId ? { ...l, qty: l.qty + c.delta * version } : l)))],
      apply: async (tx, c) => tx.run('UPDATE stock SET qty = qty + ? WHERE id = ?', [c.delta * version, c.itemId]),
      from: { 1: (old: unknown) => old },
    })
  const [v1, v2] = [twice(1), twice(2)]
  const s = createTestSync({ kinds: [v2, v1], routes: { '/stores/s1/stock': (_req, { db }) => Response.json(db.prepare('SELECT id, qty FROM stock ORDER BY id').all()) } })
  s.server.db.exec("CREATE TABLE stock (id TEXT PRIMARY KEY, qty INTEGER); INSERT INTO stock VALUES ('milk', 2)")
  t.after(() => s.close())
  await s.client.load(stock, s1)
  s.network.off()
  await s.client.enqueue(v2({ storeId: 's1', itemId: 'milk', delta: 1 }))
  assert.deepEqual(await s.client.view(stock, s1), [{ id: 'milk', qty: 4 }])
  s.network.on()
  assert.deepEqual(await s.client.load(stock, s1), [{ id: 'milk', qty: 4 }])
  assert.deepEqual(await s.client.pending(), [])
})

function crashing(storage: Storage) {
  let at: RegExp | undefined
  const wrapped: Storage = {
    sqlite: {
      async open(path) {
        const db = await storage.sqlite.open(path)
        const opened: Awaited<ReturnType<Storage['sqlite']['open']>> = {
          query: (sql, params) => db.query(sql, params),
          async execute(sql, params) {
            if (at?.test(sql)) {
              at = undefined
              await db.close()
              throw new Error('the app died')
            }
            return db.execute(sql, params)
          },
          async transaction(commands) {
            await db.execute('BEGIN')
            for (const { sql, params } of commands) await opened.execute(sql, params)
            await db.execute('COMMIT')
          },
          close: () => db.close(),
        }
        return opened
      },
    },
  }
  return { storage: wrapped, dieBefore: (sql: RegExp) => void (at = sql) }
}

function device(t: { after(fn: () => void): void }, s: TestSync, kinds: KindDef[]) {
  const dir = mkdtempSync(join(tmpdir(), 'exact-sync-crash-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const { storage, dieBefore } = crashing(nodeStorage(dir))
  const start = () =>
    createSync({ storage, db: 'app:/data/sync.db', url: 'http://exact-sync.test', kinds, session: () => ({ user: 'alex', headers: { authorization: 'Bearer alex' } }), fetch: s.fetch })
  return { start, dieBefore }
}

test('restart mid-enqueue: the change is saved whole or not at all, so the next one is not stuck behind a gap', async (t) => {
  const s = setup(t)
  const d = device(t, s, [adjust])
  d.dieBefore(/INSERT INTO outbox/)
  await assert.rejects(d.start().enqueue(adjust({ itemId: 'milk', delta: 1 })), /the app died/)

  const app = d.start()
  assert.deepEqual(await app.pending(), [])
  await app.enqueue(adjust({ itemId: 'milk', delta: 2 }))
  await app.flush()
  assert.equal(qty(s), 2)
  assert.deepEqual(await app.pending(), [])
})

test("restart while saving the server's answer: the line stays whole, and each change shows and counts once", async (t) => {
  const { s, server } = reads(t)
  const d = device(t, s, [count])
  let app = d.start()
  await app.load(stock, s1)
  await app.enqueue(count({ storeId: 's1', itemId: 'milk', delta: 1 }))
  await app.enqueue(count({ storeId: 's1', itemId: 'milk', delta: 2 }))
  d.dieBefore(/INSERT INTO sent/)
  await assert.rejects(app.flush(), /the app died/)
  assert.deepEqual(await server(), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 5 }], 'the server applied both')

  app = d.start()
  assert.equal((await app.pending()).length, 2)
  assert.deepEqual(await app.view(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 5 }])
  await app.flush()
  assert.deepEqual(await app.pending(), [])
  assert.deepEqual(await server(), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 5 }], 'the resend is not counted again')
  assert.deepEqual(await app.view(stock, s1), [{ id: 'eggs', qty: 5 }, { id: 'milk', qty: 5 }])
})

test("restart during the first launch's setup: the next launch sets up and saves as usual", async (t) => {
  const s = setup(t)
  const d = device(t, s, [adjust])
  d.dieBefore(/ADD COLUMN stuck_since/)
  await assert.rejects(d.start().enqueue(adjust({ itemId: 'milk', delta: 1 })), /the app died/)

  const app = d.start()
  await app.enqueue(adjust({ itemId: 'milk', delta: 3 }))
  await app.flush()
  assert.equal(qty(s), 3)
})

test('restart mid-wipe: the device is left as it was, so its waiting change survives and its next change still counts', async (t) => {
  const s = setup(t)
  const d = device(t, s, [adjust])
  let app = d.start()
  await app.enqueue(adjust({ itemId: 'milk', delta: 1 }))
  await app.flush()
  await app.enqueue(adjust({ itemId: 'milk', delta: 2 }))
  d.dieBefore(/UPDATE meta SET value/)
  await assert.rejects(app.wipe(), /the app died/)

  app = d.start()
  assert.equal((await app.pending()).length, 1)
  await app.enqueue(adjust({ itemId: 'milk', delta: 5 }))
  await app.flush()
  assert.equal(qty(s), 8)
  assert.deepEqual(await app.pending(), [])
})
