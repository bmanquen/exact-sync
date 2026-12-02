import { test } from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { applyChanges, changesHandler, type SyncDb } from './server.ts'
import { defineChange, refuse, type StandardSchemaV1, type SyncTx } from './index.ts'

// Stand-in adapter until #3's SQLite adapter lands: in-memory node:sqlite with the D20 tables.
function memoryDb(): SyncDb & { sql: DatabaseSync } {
  const sql = new DatabaseSync(':memory:')
  sql.exec(`
    CREATE TABLE stock (id TEXT PRIMARY KEY, qty INTEGER NOT NULL);
    INSERT INTO stock VALUES ('a', 0), ('b', 0);`)
  const tx: SyncTx = {
    async run(q, p = []) { sql.prepare(q).run(...(p as any[])) },
    async get(q, p = []) { return sql.prepare(q).get(...(p as any[])) as any },
  }
  return {
    sql,
    async setup({ migrate }) {
      if (!migrate) throw new Error('run `npx exact-sync migrations`')
      sql.exec(`
        CREATE TABLE IF NOT EXISTS sync_applied (change_id TEXT PRIMARY KEY, user_id TEXT, client_id TEXT, seq INTEGER, ok INTEGER, error TEXT, applied_at INTEGER);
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

const anything = <T>(): StandardSchemaV1<T> => ({ '~standard': { version: 1, vendor: 'test', validate: (value) => ({ value: value as T }) } })
let applied = 0
// v2 renamed `delta` to `by`; v1 changes are upgraded with `from`.
const adjust = defineChange('stock.adjust', 2, {
  payload: anything<{ itemId: string; by: number }>(),
  from: { 1: ({ itemId, delta }: { itemId: string; delta: number }) => ({ itemId, by: delta }) },
  async apply(tx, c) {
    applied++
    const row = await tx.get<{ qty: number }>('SELECT qty FROM stock WHERE id = ?', [c.itemId])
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
  const qty = (id: string) => (db.sql.prepare('SELECT qty FROM stock WHERE id = ?').get(id) as { qty: number }).qty
  return { db, send, qty }
}
const ch = (id: string, seq: number, extra: object = {}, userId = 'u1') =>
  ({ id, seq, userId, kind: 'stock.adjust@2', itemId: 'a', by: 1, ...extra })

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
