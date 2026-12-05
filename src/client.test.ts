import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { createSync, type Session, type Storage } from './client.ts'
import { defineChange, type StandardSchemaV1 } from './index.ts'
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
      return db.prepare(sql).all().map((row) => ({ ...row })) as any[]
    } finally {
      db.close()
    }
  }
  return { dir, storage, client, read, signIn: (u: string | null) => void (user = u) }
}
const outbox = (s: ReturnType<typeof setup>) => s.read('SELECT user_id, seq, kind, payload FROM outbox ORDER BY user_id, seq')
const clientId = (s: ReturnType<typeof setup>) => s.read("SELECT value FROM meta WHERE key = 'clientId'")[0].value as string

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
  // Turn the file back into schema 1: the outbox before retry_at, attempts and last_error.
  const db = new DatabaseSync(join(s.dir, 'data/sync.db'))
  db.exec(`ALTER TABLE outbox DROP COLUMN retry_at; ALTER TABLE outbox DROP COLUMN attempts; ALTER TABLE outbox DROP COLUMN last_error;
    UPDATE meta SET value = '1' WHERE key = 'schema'`)
  db.close()
  await s.client().enqueue(adjust({ itemId: 'b', delta: 1 }))
  assert.deepEqual(s.read('SELECT seq, attempts, retry_at, last_error FROM outbox ORDER BY seq'), [
    { seq: 1, attempts: 0, retry_at: null, last_error: null },
    { seq: 2, attempts: 0, retry_at: null, last_error: null },
  ])
  assert.equal(s.read("SELECT value FROM meta WHERE key = 'schema'")[0].value, '2')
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
