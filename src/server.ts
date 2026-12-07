import { isObject } from './guards.ts'
import type { AdapterTx, KindDef, Row, SqlParam, StandardSchemaV1, SyncTx } from './index.ts'
import { Refusal } from './refuse.ts'

/**
 * The database adapter (D2). `transaction` commits when `fn` resolves and rolls back when it throws;
 * transactions run one at a time. `setup` creates or upgrades the library's tables, or with
 * `migrate: false` only checks them and throws "run `npx exact-sync migrations`" (D15).
 */
export interface SyncDb {
  transaction<T>(fn: (tx: AdapterTx) => Promise<T>): Promise<T>
  setup(opts: { migrate: boolean }): Promise<void>
}

export type ChangeResult =
  | { id: string; ok: true }
  | { id: string; ok: false; error: string }
  | { id: string; ok: false; retry: true }

interface Options {
  db: SyncDb
  kinds: readonly KindDef[]
}

/** Thrown by `applyChanges` for an answer to the whole batch; `changesHandler` turns it into that response.
 * A class, not any error with a `status`: an error from the app's `apply` must stay a 500 (D12). */
class HttpError extends Error {
  readonly status: number
  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}
const fail = (status: number, message: string) => new HttpError(status, message)

/** The adapter's transaction as `apply` gets it: `get` with a schema checks the row. */
function withSchemas(tx: AdapterTx): SyncTx {
  async function get(sql: string, params?: SqlParam[]): Promise<Row | undefined>
  async function get<S extends StandardSchemaV1>(sql: string, params: SqlParam[], schema: S): Promise<StandardSchemaV1.InferOutput<S> | undefined>
  async function get(sql: string, params?: SqlParam[], schema?: StandardSchemaV1): Promise<unknown> {
    const row = await tx.get(sql, params)
    if (!row || !schema) return row
    const checked = await schema['~standard'].validate(row)
    if (checked.issues) throw new Error(`tx.get: the row doesn't match its schema: ${checked.issues.map((i) => i.message).join('; ')}`)
    return checked.value
  }
  return { run: (sql, params) => tx.run(sql, params), get }
}

/**
 * Applies a `POST /changes` body for a signed-in `user` and returns what to answer:
 * `{ results }` in order, stopping at the first `retry`, or `{ retry: true }` for an unknown `v`.
 * Throws an error with `status` 401, 403 or 400 for a batch it rejects whole.
 */
export async function applyChanges(
  body: unknown,
  { db, kinds, user }: Options & { user: string | null },
): Promise<{ results: ChangeResult[] } | { retry: true }> {
  if (user === null) throw fail(401, 'not signed in')
  if (!isObject(body) || !('v' in body)) throw fail(400, 'expected { v, clientId, changes }')
  if (body.v !== 1) return { retry: true }
  const { clientId, changes: list } = body
  if (typeof clientId !== 'string' || !clientId || !Array.isArray(list)) throw fail(400, 'expected { v, clientId, changes }')
  const items: unknown[] = list
  const changes = items.map((c) => {
    if (!isObject(c) || typeof c.id !== 'string' || typeof c.seq !== 'number' || !Number.isSafeInteger(c.seq) || c.seq < 1 || typeof c.kind !== 'string')
      throw fail(400, 'each change needs a string id, a positive integer seq and a string kind')
    if (c.userId !== user) throw fail(403, `change ${c.id} belongs to another user`)
    return { id: c.id, seq: c.seq, kind: c.kind, payload: c.payload }
  })

  const byName = new Map(kinds.map((k) => [k.kind, k]))
  const results: ChangeResult[] = []
  for (const change of changes) {
    const result = await applyOne(db, byName, clientId, user, change)
    results.push(result)
    if ('retry' in result) break
  }
  return { results }
}

async function applyOne(
  db: SyncDb,
  byName: Map<string, KindDef>,
  clientId: string,
  user: string,
  { id, seq, kind, payload }: { id: string; seq: number; kind: string; payload?: unknown },
): Promise<ChangeResult> {
  // A resend gets the outcome stored the first time (D20).
  const outcome = (stored: Row): ChangeResult => (stored.ok ? { id, ok: true } : { id, ok: false, error: String(stored.error ?? '') })
  // Never down: a refusal is recorded in its own transaction, after later changes may have moved it on.
  const moveSeq = (tx: AdapterTx) =>
    tx.run(
      'INSERT INTO sync_clients (client_id, user_id, last_seq) VALUES (?, ?, ?) ON CONFLICT (client_id, user_id) DO UPDATE SET last_seq = MAX(sync_clients.last_seq, excluded.last_seq)',
      [clientId, user, seq],
    )
  const record = async (tx: AdapterTx, error: string | null) => {
    await tx.run(
      'INSERT INTO sync_applied (change_id, user_id, client_id, seq, ok, error) VALUES (?, ?, ?, ?, ?, ?)',
      [id, user, clientId, seq, error === null ? 1 : 0, error],
    )
    await moveSeq(tx)
  }

  try {
    return await db.transaction(async (tx): Promise<ChangeResult> => {
      const last = Number((await tx.get('SELECT last_seq FROM sync_clients WHERE client_id = ? AND user_id = ?', [clientId, user]))?.last_seq ?? 0)
      if (seq > last + 1) return { id, ok: false, retry: true }

      const stored = await tx.get('SELECT ok, error FROM sync_applied WHERE change_id = ? AND client_id = ? AND user_id = ?', [id, clientId, user])
      if (stored) return outcome(stored)
      // The device reused a seq for a new change ID; applying it would break device order.
      if (seq <= last) return { id, ok: false, error: `seq ${seq} was already used by another change` }

      const at = kind.lastIndexOf('@')
      const def = byName.get(kind.slice(0, at))
      const version = Number(kind.slice(at + 1))
      if (at < 0 || !def || !Number.isInteger(version) || version < 1 || version > def.version) return { id, ok: false, retry: true }

      let value: unknown = payload
      for (let v = version; v < def.version; v++) {
        const step = def.from?.[v]
        if (!step) throw new Error(`${def.kind}: no \`from\` step for version ${v}`)
        value = step(value)
      }
      const checked: StandardSchemaV1.Result<unknown> = await def.payload['~standard'].validate(value)
      if (checked.issues) throw new Refusal(`invalid payload: ${checked.issues.map((i) => i.message).join('; ')}`)

      await def.apply(withSchemas(tx), checked.value, { user })
      await record(tx, null)
      return { id, ok: true }
    })
  } catch (e) {
    if (!(e instanceof Refusal)) throw e
    // apply's writes rolled back; store the refusal and move last_seq on their own (D20).
    // A concurrent send of the same change may have stored its outcome meanwhile; that one stands.
    const stored = await db.transaction(async (tx) => {
      const s = await tx.get('SELECT ok, error FROM sync_applied WHERE change_id = ? AND client_id = ? AND user_id = ?', [id, clientId, user])
      if (!s) await record(tx, e.message)
      return s
    })
    if (stored) return outcome(stored)
    return { id, ok: false, error: e.message }
  }
}

/**
 * The whole `POST /changes` route as a `Request → Response` function.
 * `user` returns the session's user ID, or null for a 401. `migrate: false` leaves the
 * library's tables to the app's migrations and only checks them. `cors` (off by default, D22)
 * answers the `OPTIONS` preflight and adds CORS headers to every response, errors included.
 */
export function changesHandler({ db, kinds, user, migrate = true, cors }: Options & {
  user: (req: Request) => Promise<string | null>
  migrate?: boolean
  cors?: { origin: string | readonly string[] }
}) {
  // Started now so a missing table fails at startup, not on a user's request (D15).
  const ready = db.setup({ migrate })
  const route = async (req: Request): Promise<Response> => {
    await ready
    const userId = await user(req)
    const body: unknown = await req.json().catch(() => null) // applyChanges answers 400 (or 401 first)
    try {
      return Response.json(await applyChanges(body, { db, kinds, user: userId }))
    } catch (e) {
      if (e instanceof HttpError) return Response.json({ error: e.message }, { status: e.status })
      throw e
    }
  }
  if (!cors) return route

  return async (req: Request): Promise<Response> => {
    const headers = new Headers({
      'Access-Control-Allow-Methods': 'POST, OPTIONS',
      // Echoed so any auth header the app's `headers()` sends passes the preflight (D16).
      'Access-Control-Allow-Headers': req.headers.get('Access-Control-Request-Headers') ?? 'authorization, content-type',
    })
    const origin = req.headers.get('Origin')
    if (typeof cors.origin === 'string') headers.set('Access-Control-Allow-Origin', cors.origin)
    else {
      headers.set('Vary', 'Origin')
      if (origin && cors.origin.includes(origin)) headers.set('Access-Control-Allow-Origin', origin)
    }
    if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers })

    let res: Response
    try {
      res = await route(req)
    } catch (e) {
      // Without CORS headers the browser would hide this 500 as a network error.
      console.error(e)
      res = Response.json({ error: 'internal error' }, { status: 500 })
    }
    headers.forEach((v, k) => res.headers.set(k, v))
    return res
  }
}
