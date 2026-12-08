import { test } from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { applyChanges, changesHandler, type SyncDb } from './server.ts'
import { defineChange, refuse, Refusal, type AdapterTx, type SqlParam, type StandardSchemaV1 } from './index.ts'

// Stand-in adapter until #3's SQLite adapter lands: in-memory node:sqlite with the D20 tables.
function memoryDb(): SyncDb & { sql: DatabaseSync } {
  const sql = new DatabaseSync(':memory:')
  sql.exec(`
    CREATE TABLE stock (id TEXT PRIMARY KEY, qty INTEGER NOT NULL);
    INSERT INTO stock VALUES ('a', 0), ('b', 0);`)
  const bind = (p: SqlParam[] = []): SQLInputValue[] => p.map((v) => (typeof v === 'boolean' || v instanceof Date ? Number(v) : v instanceof ArrayBuffer ? new Uint8Array(v) : v))
  const tx: AdapterTx = {
    async run(q, p) { sql.prepare(q).run(...bind(p)) },
    async get(q, p) { return sql.prepare(q).get(...bind(p)) },
  }
  return {
    sql,
    async setup({ migrate }) {
      if (!migrate) throw new Error('run `npx exact-sync migrations`')
      sql.exec(`
        CREATE TABLE IF NOT EXISTS sync_applied (change_id TEXT, user_id TEXT, client_id TEXT, seq INTEGER, ok INTEGER, error TEXT, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (change_id, client_id, user_id));
        CREATE TABLE IF NOT EXISTS sync_clients (client_id TEXT, user_id TEXT, last_seq INTEGER, PRIMARY KEY (client_id, user_id));`)
    },
    async transaction(fn) {
      sql.exec('BEGIN')
      try {
        const r = await fn(tx)
        sql.exec('COMMIT')
        return r
      } catch (e) {
        sql.exec('ROLLBACK')
        throw e
      }
    },
  }
}

// oxlint-disable-next-line typescript/consistent-type-assertions -- a test schema that accepts any value as T
const anything = <T>(): StandardSchemaV1<T> => ({ '~standard': { version: 1, vendor: 'test', validate: (value) => ({ value: value as T }) } })
const stockRow: StandardSchemaV1<unknown, { qty: number }> = {
  '~standard': { version: 1, vendor: 'test', validate: (v: any) => (typeof v?.qty === 'number' ? { value: { qty: v.qty } } : { issues: [{ message: 'qty must be a number' }] }) },
}
let applied = 0
// v2 renamed `delta` to `by`; v1 changes are upgraded with `from`.
const adjust = defineChange('stock.adjust', 2, {
  payload: anything<{ itemId: string; by: number }>(),
  from: { 1: ({ itemId, delta }: { itemId: string; delta: number }) => ({ itemId, by: delta }) },
  async apply(tx, c) {
    applied++
    const row = await tx.get('SELECT qty FROM stock WHERE id = ?', [c.itemId], stockRow)
    if (!row) throw refuse('item removed')
    await tx.run('UPDATE stock SET qty = qty + ? WHERE id = ?', [c.by, c.itemId])
    if (row.qty + c.by < 0) throw refuse('stock below zero') // after a write: proves the rollback
  },
})

async function setup() {
  const db = memoryDb()
  await db.setup({ migrate: true })
  applied = 0
  const send = (changes: object[], user: string | null = 'u1', clientId = 'c1') =>
    applyChanges({ v: 1, clientId, changes }, { db, kinds: [adjust], user })
  const qty = (id: string) => Number(db.sql.prepare('SELECT qty FROM stock WHERE id = ?').get(id)?.qty)
  return { db, send, qty }
}
// A change on the wire: the envelope, with the kind's payload nested (D20).
const ch = (id: string, seq: number, { kind = 'stock.adjust@2', ...payload }: Record<string, unknown> = {}, userId = 'u1') =>
  ({ id, seq, userId, kind, payload: { itemId: 'a', by: 1, ...payload } })

test('a duplicate in one batch and across batches applies once', async () => {
  const { send, qty } = await setup()
  assert.deepEqual(await send([ch('x', 1), ch('x', 1)]), { results: [{ id: 'x', ok: true }, { id: 'x', ok: true }] })
  assert.deepEqual(await send([ch('x', 1), ch('y', 2)]), { results: [{ id: 'x', ok: true }, { id: 'y', ok: true }] })
  assert.equal(qty('a'), 2)
  assert.equal(applied, 2)
})

test('a refusal rolls back apply, answers the reason, and moves on', async () => {
  const { send, qty } = await setup()
  assert.deepEqual(await send([ch('x', 1, { by: -5 }), ch('y', 2, { itemId: 'gone' }), ch('z', 3)]), {
    results: [
      { id: 'x', ok: false, error: 'stock below zero' },
      { id: 'y', ok: false, error: 'item removed' },
      { id: 'z', ok: true },
    ],
  })
  assert.equal(qty('a'), 1)
})

test('a resend of a refused change gets the same refusal after a later change succeeded', async () => {
  const { send, qty } = await setup()
  await send([ch('x', 1, { by: -1 })]) // refused: stock is 0
  await send([ch('y', 2, { by: 3 })])
  // Now x would succeed if it ran again; the stored refusal must win.
  assert.deepEqual(await send([ch('x', 1, { by: -1 })]), { results: [{ id: 'x', ok: false, error: 'stock below zero' }] })
  assert.equal(qty('a'), 3)
})

test('retry stops the batch: unknown kind and newer version', async () => {
  const { send, qty } = await setup()
  assert.deepEqual(await send([ch('x', 1), ch('y', 2, { kind: 'stock.adjust@3' }), ch('z', 3)]), {
    results: [{ id: 'x', ok: true }, { id: 'y', ok: false, retry: true }],
  })
  assert.deepEqual(await send([ch('y', 2, { kind: 'other@1' })]), { results: [{ id: 'y', ok: false, retry: true }] })
  assert.equal(qty('a'), 1)
  // Once the server knows it, the line moves.
  assert.deepEqual(await send([ch('y', 2), ch('z', 3)]), { results: [{ id: 'y', ok: true }, { id: 'z', ok: true }] })
})

test('a v1 change is upgraded to v2 with from', async () => {
  const { send, qty } = await setup()
  assert.deepEqual(await send([ch('x', 1, { kind: 'stock.adjust@1', by: undefined, delta: 4 })]), { results: [{ id: 'x', ok: true }] })
  assert.equal(qty('a'), 4)
})

test('a gap in seq answers retry and applies nothing after it', async () => {
  const { send, qty } = await setup()
  assert.deepEqual(await send([ch('x', 1), ch('z', 3), ch('w', 4)]), {
    results: [{ id: 'x', ok: true }, { id: 'z', ok: false, retry: true }],
  })
  assert.equal(qty('a'), 1)
})

test('two users on one clientId keep separate counts', async () => {
  const { send, qty } = await setup()
  await send([ch('x', 1), ch('y', 2)], 'u1')
  assert.deepEqual(await send([ch('s', 1, {}, 'u2')], 'u2'), { results: [{ id: 's', ok: true }] })
  assert.deepEqual(await send([ch('z', 3)], 'u1'), { results: [{ id: 'z', ok: true }] })
  assert.equal(qty('a'), 4)
})

test('apply gets the change ID', async () => {
  const { db } = await setup()
  const seen: string[] = []
  const log = defineChange('log', 1, { payload: anything<{}>(), apply: (_tx, _c, { id }) => void seen.push(id) })
  await applyChanges({ v: 1, clientId: 'c1', changes: [{ id: 'x', seq: 1, userId: 'u1', kind: 'log@1', payload: {} }] }, { db, kinds: [log], user: 'u1' })
  assert.deepEqual(seen, ['x'])
})

test('a new change ID with a used seq is refused, not applied', async () => {
  const { send, qty } = await setup()
  await send([ch('x', 1)])
  assert.deepEqual(await send([ch('y', 1)]), { results: [{ id: 'y', ok: false, error: 'seq 1 was already used by another change' }] })
  assert.equal(qty('a'), 1)
})

test('changesHandler: 200, 401, 403, 400 and v: 2', async () => {
  const db = memoryDb()
  const post = changesHandler({ db, kinds: [adjust], user: async (r) => r.headers.get('user') })
  const call = (body: unknown, user?: string) =>
    post(new Request('http://x/changes', { method: 'POST', headers: user ? { user } : {}, body: JSON.stringify(body) }))
  const body = { v: 1, clientId: 'c1', changes: [ch('x', 1)] }

  let r = await call(body)
  assert.equal(r.status, 401)
  r = await call(body, 'u2')
  assert.equal(r.status, 403)
  r = await call({ v: 1 }, 'u1')
  assert.equal(r.status, 400)
  r = await call({ v: 2, anything: true }, 'u1')
  assert.deepEqual([r.status, await r.json()], [200, { retry: true }])
  r = await call(body, 'u1')
  assert.deepEqual([r.status, await r.json()], [200, { results: [{ id: 'x', ok: true }] }])
})

test('changesHandler with migrate: false and no tables fails at startup', async () => {
  const post = changesHandler({ db: memoryDb(), kinds: [adjust], user: async () => 'u1', migrate: false })
  await assert.rejects(post(new Request('http://x', { method: 'POST', body: '{}' })), /npx exact-sync migrations/)
})

test('changesHandler cors: off by default, preflight, headers on errors, origin lists', async () => {
  const req = (post: ReturnType<typeof changesHandler>, init: RequestInit = {}) =>
    post(new Request('http://x/changes', { method: 'POST', body: '{}', ...init }))
  const headers = (r: Response) => Object.fromEntries([...r.headers].filter(([k]) => k.startsWith('access-control') || k === 'vary'))

  const plain = changesHandler({ db: memoryDb(), kinds: [adjust], user: async () => null })
  assert.deepEqual(headers(await req(plain, { headers: { Origin: 'https://app.example' } })), {})

  const one = changesHandler({ db: memoryDb(), kinds: [adjust], user: async () => null, cors: { origin: 'https://app.example' } })
  let r = await req(one, { method: 'OPTIONS', body: null, headers: { Origin: 'https://app.example', 'Access-Control-Request-Headers': 'x-token, content-type' } })
  assert.equal(r.status, 204)
  assert.deepEqual(headers(r), {
    'access-control-allow-origin': 'https://app.example',
    'access-control-allow-methods': 'POST, OPTIONS',
    'access-control-allow-headers': 'x-token, content-type',
  })
  r = await req(one) // 401 still carries the headers
  assert.equal(r.status, 401)
  assert.equal(r.headers.get('access-control-allow-origin'), 'https://app.example')

  const broken = changesHandler({ db: memoryDb(), kinds: [adjust], user: async () => 'u1', migrate: false, cors: { origin: '*' } })
  const error = console.error
  console.error = () => {}
  r = await req(broken).finally(() => (console.error = error)) // a server error, here a missing table
  assert.equal(r.status, 500)
  assert.equal(r.headers.get('access-control-allow-origin'), '*')

  const list = changesHandler({ db: memoryDb(), kinds: [adjust], user: async () => null, cors: { origin: ['https://a.example', 'https://b.example'] } })
  r = await req(list, { headers: { Origin: 'https://b.example' } })
  assert.equal(r.headers.get('access-control-allow-origin'), 'https://b.example')
  assert.equal(r.headers.get('vary'), 'Origin')
  r = await req(list, { headers: { Origin: 'https://evil.example' } })
  assert.equal(r.headers.get('access-control-allow-origin'), null)
  assert.equal(r.headers.get('vary'), 'Origin')
})

test('a payload field may be named like the envelope: id, seq, kind, userId', async () => {
  const db = memoryDb()
  await db.setup({ migrate: true })
  const add = defineChange('stock.add', 1, {
    payload: anything<{ id: string; seq: number; kind: string; userId: string }>(),
    apply: (tx, c) => tx.run('INSERT INTO stock VALUES (?, ?)', [`${c.id}/${c.kind}/${c.userId}`, c.seq]),
  })
  const payload = { id: 'new-item', seq: 7, kind: 'beans', userId: 'u9' }
  assert.deepEqual(await applyChanges({ v: 1, clientId: 'c1', changes: [{ id: 'x', seq: 1, userId: 'u1', kind: 'stock.add@1', payload }] }, { db, kinds: [add], user: 'u1' }),
    { results: [{ id: 'x', ok: true }] })
  assert.deepEqual({ ...db.sql.prepare("SELECT * FROM stock WHERE qty = 7").get() }, { id: 'new-item/beans/u9', qty: 7 })
  assert.match(String(db.sql.prepare("SELECT applied_at FROM sync_applied").get()?.applied_at), /^\d{4}-\d\d-\d\d /)
})

// Runs `between` once, after the next transaction that throws, as another request would between A's two transactions.
function interleave(db: SyncDb, between: () => Promise<unknown>) {
  const transaction = db.transaction.bind(db)
  let next: typeof between | undefined = between
  db.transaction = async (fn) => {
    try {
      return await transaction(fn)
    } catch (e) {
      const run = next
      next = undefined
      await run?.()
      throw e
    }
  }
}

test('a refusal recorded after later changes never moves last_seq back', async () => {
  const { db, send } = await setup()
  // A refuses x at seq 1. Before A records it, B (same install, diverged outbox) applies z1 and z2 at seq 1 and 2.
  interleave(db, () => send([ch('z1', 1), ch('z2', 2)]))
  assert.deepEqual(await send([ch('x', 1, { itemId: 'gone' })]), { results: [{ id: 'x', ok: false, error: 'item removed' }] })
  assert.deepEqual(await send([ch('z3', 3)]), { results: [{ id: 'z3', ok: true }] }, 'last_seq is still 2, so seq 3 is not a gap')
})

test('a concurrent send that applied the change wins over a late refusal', async () => {
  const { db, send, qty } = await setup()
  // A's x is refused (no item c yet). Before A records it, c is added and B's send of the same x applies it.
  interleave(db, async () => {
    db.sql.exec("INSERT INTO stock VALUES ('c', 0)")
    assert.deepEqual(await send([ch('x', 1, { itemId: 'c' })]), { results: [{ id: 'x', ok: true }] })
  })
  assert.deepEqual(await send([ch('x', 1, { itemId: 'c' })]), { results: [{ id: 'x', ok: true }] })
  assert.equal(qty('c'), 1)
})

test('an error from apply is a 500, even with a status, and the change waits', async () => {
  const db = memoryDb()
  const boom = defineChange('boom', 1, {
    payload: anything<{}>(),
    apply: () => { throw Object.assign(new Error('upstream failed'), { status: 403 }) },
  })
  const post = changesHandler({ db, kinds: [boom], user: async () => 'u1' })
  const body = JSON.stringify({ v: 1, clientId: 'c1', changes: [{ id: 'x', seq: 1, userId: 'u1', kind: 'boom@1', payload: {} }] })
  await assert.rejects(post(new Request('http://x/changes', { method: 'POST', body })), /upstream failed/)
  assert.equal(db.sql.prepare('SELECT count(*) AS n FROM sync_applied').get()!.n, 0)
})

test('a change ID is only a resend on its own line: another user or install applies its own', async () => {
  const { send, qty } = await setup()
  await send([ch('x', 1, { by: -1 })]) // u1 on c1: refused, stock is 0
  assert.deepEqual(await send([ch('x', 1, { itemId: 'b', by: 5 }, 'u2')], 'u2', 'c2'), { results: [{ id: 'x', ok: true }] })
  assert.equal(qty('b'), 5, "u2's change ran; it didn't get u1's stored refusal")
  assert.deepEqual(await send([ch('x', 1, { by: 2 })], 'u1', 'c3'), { results: [{ id: 'x', ok: true }] })
  assert.equal(qty('a'), 2)
})

test('reusing a change ID at a new seq does not use up that seq', async () => {
  const { send, qty } = await setup()
  await send([ch('x', 1), ch('x', 2)])
  assert.deepEqual(await send([ch('y', 2)]), { results: [{ id: 'y', ok: true }] })
  assert.equal(qty('a'), 2)
})

test('a refusal from another copy of exact-sync is still a refusal', async () => {
  const db = memoryDb()
  await db.setup({ migrate: true })
  const other = defineChange('other', 1, {
    payload: anything<{}>(),
    // What refuse() from a second installed copy throws: a different class with the same global brand.
    apply: () => { throw Object.defineProperty(new Error('nope'), Symbol.for('exact-sync.refusal'), { value: true }) },
  })
  assert.deepEqual(await applyChanges({ v: 1, clientId: 'c1', changes: [{ id: 'x', seq: 1, userId: 'u1', kind: 'other@1', payload: {} }] }, { db, kinds: [other], user: 'u1' }),
    { results: [{ id: 'x', ok: false, error: 'nope' }] })
  assert.equal(new Error('plain') instanceof Refusal, false)
})

test("tx.get with a schema checks the row: one that doesn't match fails the request and the change waits", async () => {
  const { db, send } = await setup()
  db.sql.exec("UPDATE stock SET qty = 'lots' WHERE id = 'a'")
  await assert.rejects(send([ch('x', 1)]), /tx.get: the row doesn't match its schema: qty must be a number/)
  assert.equal(db.sql.prepare('SELECT count(*) AS n FROM sync_applied').get()!.n, 0)
  db.sql.exec("UPDATE stock SET qty = 0 WHERE id = 'a'")
  assert.deepEqual(await send([ch('x', 1)]), { results: [{ id: 'x', ok: true }] })
})
