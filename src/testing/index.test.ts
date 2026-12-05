import assert from 'node:assert/strict'
import { test } from 'node:test'
import { defineChange, refuse, type StandardSchemaV1 } from '../index.ts'
import { createTestSync } from './index.ts'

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
