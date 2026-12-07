import { test } from 'node:test'
import assert from 'node:assert/strict'
import { defineChange, defineQuery, on, type StandardSchemaV1 } from './index.ts'

// A hand-written Standard Schema, the same shape Zod, Valibot and ArkType expose.
const schema = <T>(check: (v: any) => boolean): StandardSchemaV1<T> => ({
  // oxlint-disable-next-line typescript/consistent-type-assertions -- a test schema whose check stands in for real validation of T
  '~standard': { version: 1, vendor: 'test', validate: (v) => (check(v) ? { value: v as T } : { issues: [{ message: 'invalid' }] }) },
})

type Stock = { itemId: string; qty: number }
const stock = defineQuery('stock', {
  params: schema<{ storeId: string }>((v) => typeof v?.storeId === 'string'),
  rows: schema<Stock[]>((v) => Array.isArray(v)),
  fetch: async ({ storeId }) => [{ itemId: `${storeId}-1`, qty: 1 }] satisfies Stock[],
})

const adjust = defineChange('stock.adjust', 1, {
  payload: schema<{ storeId: string; itemId: string; delta: number }>(() => true),
  optimistic: (c) => [
    on(stock, { storeId: c.storeId }, (rows) => rows.map((s) => (s.itemId === c.itemId ? { ...s, qty: s.qty + c.delta } : s))),
  ],
  apply: (tx, c) => tx.run('UPDATE stock SET qty = qty + ? WHERE id = ?', [c.delta, c.itemId]),
})

test('the constructor makes a change named kind@version', () => {
  const c = adjust({ storeId: 's', itemId: 'i', delta: 2 })
  assert.deepEqual(c, { kind: 'stock.adjust@1', payload: { storeId: 's', itemId: 'i', delta: 2 } })
  const wire: 'stock.adjust@1' = c.kind
  assert.equal(wire, 'stock.adjust@1')
  assert.equal(adjust.kind, 'stock.adjust')
  assert.equal(adjust.version, 1)
})

test('optimistic runs against rows from the query', async () => {
  const [o] = adjust.optimistic({ storeId: 's', itemId: 's-1', delta: 3 })
  assert.equal(o!.query, stock)
  assert.deepEqual(o!.params, { storeId: 's' })
  assert.deepEqual(o!.update(await stock.fetch({ storeId: 's' }, { url: '', headers: {}, fetch })), [{ itemId: 's-1', qty: 4 }])
  assert.deepEqual(defineChange('n', 1, { payload: stock.params, apply: () => {} }).optimistic({ storeId: 's' }), [])
  const odd = defineQuery('odd', { params: stock.params, rows: stock.rows, fetch: async () => [] satisfies Stock[] })
  const bad = defineQuery('bad', { params: stock.params, rows: schema<Stock[]>(() => false), fetch: async () => [] })
  assert.deepEqual(await odd.fetch({ storeId: 's' }, { url: '', headers: {}, fetch }), [])
  await assert.rejects(bad.fetch({ storeId: 's' }, { url: '', headers: {}, fetch }), /bad: the server's answer doesn't match rows: invalid/)
})

test('a get/rows query fetches with the client\'s URL and headers and checks the answer', async () => {
  const lines = defineQuery('lines', {
    params: schema<{ storeId: string }>(() => true),
    get: ({ storeId }) => `/stores/${storeId}/stock`,
    rows: schema<Stock[]>((v) => Array.isArray(v) && v.every((s) => typeof s?.qty === 'number')),
  })
  const seen: [string, HeadersInit | undefined][] = []
  const answer = (body: unknown, status = 200): typeof fetch => async (url, init) => {
    seen.push([String(url), init?.headers])
    return Response.json(body, { status })
  }
  const ctx = (f: typeof fetch) => ({ url: 'https://api.test', headers: { authorization: 'Bearer t' }, fetch: f })

  assert.deepEqual(await lines.fetch({ storeId: 's1' }, ctx(answer([{ itemId: 'a', qty: 2 }]))), [{ itemId: 'a', qty: 2 }])
  assert.deepEqual(seen, [['https://api.test/stores/s1/stock', { authorization: 'Bearer t' }]])
  await assert.rejects(lines.fetch({ storeId: 's1' }, ctx(answer([{ itemId: 'a', qty: 'two' }]))), /lines: the server's answer doesn't match rows: invalid/)
  await assert.rejects(lines.fetch({ storeId: 's1' }, ctx(answer({}, 503))), (e: any) => e.status === 503)
  // @ts-expect-error the context is required; a call without it also fails at runtime
  await assert.rejects(lines.fetch({ storeId: 's1' }), /call it through the sync client/)

  // URL joining keeps a base path and tolerates either slash convention.
  seen.length = 0
  const any = defineQuery('any', { params: schema<{ path: string }>(() => true), get: ({ path }) => path, rows: schema<unknown>(() => true) })
  for (const [url, path] of [['https://coop.test/api', '/x'], ['https://coop.test/api/', '/x'], ['https://coop.test/api', 'x']])
    await any.fetch({ path }, { url, headers: {}, fetch: answer([]) })
  assert.deepEqual(seen.map(([u]) => u), Array(3).fill('https://coop.test/api/x'))

  // A 200 that isn't JSON (a captive portal) and a validator with an empty issues list both name the query.
  const html: typeof fetch = async () => new Response('<html>', { status: 200 })
  await assert.rejects(any.fetch({ path: '/x' }, { url: 'https://a.test', headers: {}, fetch: html }), /any: the server answered 200 but not JSON/)
  const empty = defineQuery('empty', { params: stock.params, get: () => '/x', rows: { '~standard': { version: 1, vendor: 'test', validate: () => ({ issues: [] }) } } })
  await assert.rejects(empty.fetch({ storeId: 's' }, { url: 'https://a.test', headers: {}, fetch: answer([]) }), /empty: the server's answer doesn't match rows: invalid/)
})

test('a missing from step throws and names the version', () => {
  const payload = schema<{ n: number }>(() => true)
  const apply = async () => {}
  assert.throws(
    () => defineChange('count', 3, { payload, apply, from: { 1: (v: any) => v } }),
    /count@3: from\[2\] is missing, so version 2 changes/,
  )
  assert.throws(() => defineChange('count', 2, { payload, apply }), /count@2: from\[1\] is missing/)
  const ok = defineChange('count', 3, { payload, apply, from: { 1: (v) => v, 2: (v: { n: number }) => ({ n: v.n }) } })
  assert.deepEqual(ok.from[2]!({ n: 1, old: true }), { n: 1 })
})

test('bad kind names and versions throw', () => {
  const def = { payload: schema<{}>(() => true), apply: async () => {} }
  assert.throws(() => defineChange('a@b', 1, def), /can't contain "@"/)
  assert.throws(() => defineChange('a', 0, def), /a@0: version must be/)
  assert.throws(() => defineChange('a', 1.5, def), /version must be/)
})

// Type tests: checked by `npm run typecheck`, never run.
function typeTests() {
  // A renamed payload field fails tsc in the constructor, in optimistic and in apply.
  // @ts-expect-error itemID is not itemId
  adjust({ storeId: 's', itemID: 'i', delta: 1 })
  defineChange('stock.adjust', 1, {
    payload: schema<{ storeId: string; itemId: string; delta: number }>(() => true),
    // @ts-expect-error c.item does not exist
    optimistic: (c) => [on(stock, { storeId: c.storeId }, (rows) => rows.filter((s) => s.itemId !== c.item))],
    // @ts-expect-error c.amount does not exist
    apply: (tx, c) => tx.run('', [c.amount]),
  })
  // optimistic's rows are inferred from the query's rows: Stock[], so qty is a number and missing fields fail.
  defineChange('x', 1, {
    payload: schema<{ storeId: string }>(() => true),
    optimistic: (c) => [
      on(stock, { storeId: c.storeId }, (rows) => {
        const qty: number = rows[0]!.qty
        // @ts-expect-error Stock has no name
        void rows[0]!.name
        return rows.map((s) => ({ ...s, qty }))
      }),
      // @ts-expect-error update must return Stock[]
      on(stock, { storeId: c.storeId }, () => [{ wrong: true }]),
      // @ts-expect-error params must match the query's params
      on(stock, { store: c.storeId }, (rows) => rows),
    ],
    apply: async () => {},
  })
  // A get/rows query's rows are inferred from `rows`, so `on` checks updates against them.
  const lines = defineQuery('lines', { params: stock.params, get: () => '/lines', rows: schema<Stock[]>(() => true) })
  defineChange('y', 1, {
    payload: schema<{ storeId: string }>(() => true),
    optimistic: (c) => [
      on(lines, { storeId: c.storeId }, (rows) => rows.map((s) => ({ ...s, qty: s.qty + 1 }))),
      // @ts-expect-error update must return Stock[]
      on(lines, { storeId: c.storeId }, () => [{ wrong: true }]),
    ],
    apply: async () => {},
  })
}
void typeTests
