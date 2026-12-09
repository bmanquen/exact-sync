// exact-sync/client: the device side, called from the app's sources (D5): the outbox, enqueue, the
// install's clientId and each user's seq (D20) (#4), flush with backoff (#5), reads over saved answers (#7), and the Exact sources (#21).
import { isObject } from './guards.ts'
import type { Change, ChangeDef, Fetch, KindDef, Optimistic, Query, SomeOptimistic, SomeQuery, StandardSchemaV1 } from './index.ts'
import { checkRows } from './rows.ts'
import { newestByKind, upgrade } from './upgrade.ts'

type SQLValue = null | bigint | number | string | Uint8Array
type Command = { sql: string; params?: SQLValue[] }
// Exact's storage (storage.d.ts), structurally, so Exact's own object and the node:sqlite shim both fit.
interface Database {
  execute(sql: string, params?: SQLValue[]): Promise<unknown>
  query(sql: string, params?: SQLValue[]): Promise<{ rows: unknown[][] }>
  transaction(commands: Command[]): Promise<unknown>
  close(): Promise<void>
}
export interface Storage {
  readonly sqlite: { open(path: string): Promise<Database> }
}

/** Who is signed in, or null. `user` tags each change (D16); `headers` go on every request. */
export type Session = { user: string; headers: Record<string, string> } | null

export interface SyncOptions {
  /** Exact's `storage`, from the source call. */
  storage: Storage
  /** The device database, e.g. `app:/data/sync.db`. The app grants `sqlite.open` on it. */
  db: string
  url: string
  kinds: KindDef[]
  /** Reads the sign-in from the store the source call got (D16), e.g. `() => appSession(store)`. */
  session: () => Session | Promise<Session>
  /** Tests only: a fake network. */
  fetch?: Fetch
}

// Each step runs once, in order, in one transaction with the version bump. Append; never edit a shipped step.
const migrations: ((clientId: string) => Command[])[] = [
  (clientId) => [
    { sql: 'CREATE TABLE outbox (seq INTEGER NOT NULL, id TEXT PRIMARY KEY, user_id TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL)' },
    // Outside the outbox, so deleting sent rows never lets a seq repeat. Kept on sign-out (D16).
    { sql: 'CREATE TABLE counters (user_id TEXT PRIMARY KEY, seq INTEGER NOT NULL)' },
    { sql: "INSERT INTO meta VALUES ('clientId', ?)", params: [clientId] },
  ],
  // Backoff and stuck changes (D11, D12).
  () => ['retry_at INTEGER', 'attempts INTEGER NOT NULL DEFAULT 0', 'last_error TEXT'].map((column) => ({ sql: `ALTER TABLE outbox ADD COLUMN ${column}` })),
  // When the head of a line first failed, for "can't send since 9:00" (D12).
  () => [{ sql: 'ALTER TABLE outbox ADD COLUMN stuck_since INTEGER' }],
  () => [
    { sql: 'CREATE TABLE seen (key TEXT PRIMARY KEY, value TEXT NOT NULL)' },
    { sql: 'CREATE TABLE sent (id INTEGER PRIMARY KEY, key TEXT NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL)' },
  ],
]

/** A change waiting on the device. Times are Unix ms; `stuckSince` is set once the server failed it. */
export interface Waiting {
  id: string
  userId: string
  seq: number
  kind: string
  payload: unknown
  retryAt: number | null
  stuckSince: number | null
  lastError: string | null
}
export type Result = { id: string; ok: true } | { id: string; ok: false; error: string }

const BATCH = 100
// A retryAt no plain flush reaches: only `flush({ now: true })` sends it again.
const PARKED = Number.MAX_SAFE_INTEGER
// D11: 2s doubling to 5 min, ±20% jitter so phones don't retry in step.
const backoff = (attempts: number) => Math.min(2000 * 2 ** (attempts - 1), 300_000) * (0.8 + 0.4 * Math.random())
const num = (v: unknown) => (v === null ? null : Number(v))

const sorted = (v: unknown): unknown =>
  Array.isArray(v) ? v.map(sorted) : isObject(v) ? Object.fromEntries(Object.keys(v).sort().map((k) => [k, sorted(v[k])])) : v
const keyOf = (query: { name: string }, params: unknown) => `${query.name}:${JSON.stringify(sorted(params))}`

// Exact's fetch throws a FetchError with kind Network (no connection) or Timeout.
const fetchKind = (error: unknown) => (isObject(error) && error.name === 'FetchError' && typeof error.kind === 'string' ? error.kind : undefined)

// What a failed answer says: the server's `{ error }`, or the status.
async function describe(res: Response) {
  const body: unknown = await res.json().catch(() => null)
  return isObject(body) && typeof body.error === 'string' ? body.error : `HTTP ${res.status}`
}
// Retry-After in seconds or as an HTTP date, in ms from now.
function retryAfter(res: Response, now: number) {
  const h = res.headers.get('retry-after')
  if (!h) return undefined
  const ms = /^\d+$/.test(h) ? Number(h) * 1000 : Date.parse(h) - now
  return Number.isFinite(ms) ? Math.max(ms, 0) : undefined
}

async function migrate(db: Database) {
  await db.execute('CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
  const [row] = (await db.query("SELECT value FROM meta WHERE key = 'schema'")).rows
  const from = row ? Number(row[0]) : 0
  if (from >= migrations.length) return
  await db.transaction([
    ...migrations.slice(from).flatMap((step) => step(crypto.randomUUID())),
    { sql: "INSERT OR REPLACE INTO meta VALUES ('schema', ?)", params: [String(migrations.length)] },
  ])
}

// Exact's codes for "no database here", e.g. an agent host or a platform without SQLite.
function explain(error: unknown) {
  const code = isObject(error) ? error.code : undefined
  if (code !== 'agent' && code !== 'unsupported') return error
  return Object.assign(new Error(`exact-sync: there is no device database here (storage error "${code}"), so changes can't be saved`, { cause: error }), { code })
}

// One queue per database file, shared by every client made for it: an open database locks its file (D6).
const queues = new Map<string, Promise<unknown>>()
const flushes = new Map<string, Promise<unknown>>()
const tapsAwaiting = new Map<string, Result | undefined>()

/** Cheap to make on every source call: it holds no connection, and clients on one file share a queue. */
export function createSync({ storage, db: path, url, kinds, session, fetch: send = globalThis.fetch }: SyncOptions) {
  const byName = new Map(kinds.map((def) => [`${def.kind}@${def.version}`, def]))
  const newest = newestByKind(kinds)

  const shown = async (kind: unknown, payload: unknown): Promise<readonly SomeOptimistic[]> => {
    const change = upgrade(newest, String(kind), JSON.parse(String(payload)))
    if (!change) return []
    const checked = await change.def.payload['~standard'].validate(change.value)
    return checked.issues ? [] : change.def.optimistic(checked.value)
  }

  const use = <T>(work: (db: Database) => Promise<T>): Promise<T> => {
    const run = (queues.get(path) ?? Promise.resolve()).then(async () => {
      const db = await storage.sqlite.open(path)
      try {
        await migrate(db)
        return await work(db)
      } finally {
        // The work already committed (or its own error matters more): a failed close must not report a saved change as lost.
        await db.close().catch(() => {})
      }
    }).catch((error) => {
      throw explain(error)
    })
    queues.set(path, run.catch(() => {}))
    return run
  }

  /** Every waiting change, other users' included (D16), each user's line oldest first. */
  const pending = (): Promise<Waiting[]> =>
    use(async (db) =>
      (await db.query('SELECT id, user_id, seq, kind, payload, retry_at, stuck_since, last_error FROM outbox ORDER BY user_id, seq')).rows.map(
        ([id, userId, seq, kind, payload, retryAt, stuckSince, lastError]) => ({
          id: String(id),
          userId: String(userId),
          seq: Number(seq),
          kind: String(kind),
          payload: JSON.parse(String(payload)),
          retryAt: num(retryAt),
          stuckSince: num(stuckSince),
          lastError: lastError === null ? null : String(lastError),
        }),
      ),
    )

  // The server failed the head of the line: wait before trying it again, longer each time (D11).
  const fail = (id: string, attempts: number, error: string, wait = backoff(attempts + 1)): Command => ({
    sql: 'UPDATE outbox SET attempts = attempts + 1, retry_at = ?, last_error = ?, stuck_since = COALESCE(stuck_since, ?) WHERE id = ?',
    params: [Math.min(Math.round(Date.now() + wait), PARKED), error, Date.now(), id],
  })
  /**
   * Sends the signed-in user's changes oldest first, up to 100 per request, and deletes the ones the
   * server applied or refused. Stops, keeping the rest, on no network, a 401, a 5xx or `retry`. Before the
   * head's `retryAt` it sends nothing, as the library has no timer; `now: true` skips that wait, for the
   * launch and reconnect send. Returns what the server answered for each change it deleted.
   */
  const flush = ({ now = false }: { now?: boolean } = {}): Promise<Result[]> => {
    // One flush at a time per file, so overlapping sends don't post the same line twice or count a failure twice.
    const run = (flushes.get(path) ?? Promise.resolve()).then(async (): Promise<Result[]> => {
      const s = await session()
      if (!s) return []
      const answered: Result[] = []
      for (;;) {
        const [clientId, rows] = await use(async (db) => [
          String((await db.query("SELECT value FROM meta WHERE key = 'clientId'")).rows[0][0]),
          (await db.query('SELECT id, seq, kind, payload, retry_at, attempts FROM outbox WHERE user_id = ? ORDER BY seq LIMIT ?', [s.user, BATCH])).rows,
        ])
        if (!rows.length) return answered
        const [head, , , , retryAt, attempts] = rows[0]
        const headId = String(head)
        if (!now && retryAt !== null && Number(retryAt) > Date.now()) return answered

        let res: Response
        try {
          res = await send(`${url.replace(/\/+$/, '')}/changes`, {
            method: 'POST',
            headers: { 'content-type': 'application/json', ...s.headers },
            body: JSON.stringify({
              v: 1,
              clientId,
              changes: rows.map(([id, seq, kind, payload]) => ({ id, seq: Number(seq), userId: s.user, kind, payload: JSON.parse(String(payload)) })),
            }),
            // Exact's own deadline: it rejects as FetchError Timeout, and other fetches ignore it.
            exactTimeout: 30_000,
          })
        } catch (error) {
          const kind = fetchKind(error)
          // No network costs the server nothing, so it doesn't grow the wait (D11).
          if (kind === 'Network') return answered
          if (kind !== 'Timeout') throw error
          await use((db) => db.transaction([fail(headId, Number(attempts), 'timed out')]))
          return answered
        }
        if (res.status === 401) {
          // Waits for a new token, not a timer (D16).
          const error = await describe(res)
          await use((db) => db.execute('UPDATE outbox SET last_error = ? WHERE id = ?', [error, headId]))
          return answered
        }
        if (!res.ok) {
          // Resending can't change these until a fix ships, so they wait for the launch or reconnect send.
          const parked = res.status < 500 && ![408, 425, 429].includes(res.status)
          const wait = parked ? PARKED : retryAfter(res, Date.now())
          const error = await describe(res)
          await use((db) => db.transaction([fail(headId, Number(attempts), error, wait)]))
          return answered
        }

        const body: unknown = await res.json().catch(() => null)
        const answer = isObject(body) ? body : {}
        const results: unknown[] = Array.isArray(answer.results) ? answer.results : []
        // In request order, up to the first `retry`; anything that doesn't line up is kept.
        const done: Result[] = []
        for (const [i, row] of rows.entries()) {
          const r = results[i]
          const id = String(row[0])
          if (!isObject(r) || r.id !== id) break
          if (r.ok === true) done.push({ id, ok: true })
          else if (r.ok === false && typeof r.error === 'string') done.push({ id, ok: false, error: r.error })
          else break
        }
        answered.push(...done)
        const commands: Command[] = done.map(({ id }) => ({ sql: 'DELETE FROM outbox WHERE id = ?', params: [id] }))
        for (const [i, { ok }] of done.entries()) {
          const [, , kind, payload] = rows[i]
          if (ok)
            for (const o of await shown(kind, payload)) {
              const key = keyOf(o.query, o.params)
              commands.push({
                sql: 'INSERT INTO sent (key, kind, payload) SELECT ?, ?, ? WHERE EXISTS (SELECT 1 FROM seen WHERE key = ?)',
                params: [key, String(kind), String(payload), key],
              })
            }
        }
        const stuck = rows.at(done.length)
        if (stuck) {
          const r = results[done.length]
          // A whole-batch `{ retry: true }` means the server doesn't know `v` yet (D20).
          const error = answer.retry === true ? "the server doesn't know this request version yet" : isObject(r) && r.retry ? "the server can't apply this change yet" : 'unexpected answer from the server'
          commands.push(fail(String(stuck[0]), Number(stuck[5]), error))
        }
        await use((db) => db.transaction(commands))
        for (const r of done) if (tapsAwaiting.has(r.id)) tapsAwaiting.set(r.id, r)
        if (stuck || rows.length < BATCH) return answered
      }
    })
    flushes.set(path, run.catch(() => {}))
    return run
  }

  const save = async (key: string, value: unknown) => {
    const json = JSON.stringify(value)
    if (json === undefined) throw new Error(`remember ${key}: ${typeof value} can't be saved as JSON`)
    await use((db) =>
      db.transaction([
        { sql: 'DELETE FROM sent WHERE key = ?', params: [key] },
        { sql: 'INSERT OR REPLACE INTO seen VALUES (?, ?)', params: [key, json] },
      ]),
    )
  }

  function remember<Params, Rows>(query: Query<Params, Rows>, params: Params, value: Rows): Promise<void>
  /** The low-level form (D13): saves a server answer in `seen` under `key`, replacing the last one and the changes confirmed since it. */
  function remember(key: string, value: unknown): Promise<void>
  async function remember<Params, Rows>(target: string | Query<Params, Rows>, value: unknown, rows?: unknown): Promise<void> {
    if (typeof target === 'string') return save(target, value)
    const key = keyOf(target, await checkParams(target, value))
    await checkRows(target.name, target.rows, rows)
    return save(key, rows)
  }

  const overlay = async (key: string) => {
    const s = await session()
    const [saved, sent, line] = await use(async (db) => [
      (await db.query('SELECT value FROM seen WHERE key = ?', [key])).rows[0],
      (await db.query('SELECT kind, payload FROM sent WHERE key = ? ORDER BY id', [key])).rows,
      s ? (await db.query('SELECT kind, payload FROM outbox WHERE user_id = ? ORDER BY seq', [s.user])).rows : [],
    ])
    if (!saved) return undefined
    const updates: SomeOptimistic[] = []
    for (const [kind, payload] of [...sent, ...line]) for (const o of await shown(kind, payload)) if (keyOf(o.query, o.params) === key) updates.push(o)
    return { saved: JSON.parse(String(saved[0])), updates }
  }

  /** A saved answer with the signed-in user's waiting changes on top, or undefined when nothing is saved. */
  function view<Params, Rows>(query: Query<Params, Rows>, params: Params): Promise<Rows | undefined>
  /** The low-level form (D13): the answer `remember` saved under `key`, unchecked, with waiting changes on top. */
  function view(key: string): Promise<unknown>
  async function view<Params, Rows>(target: string | Query<Params, Rows>, params?: Params): Promise<unknown> {
    if (typeof target !== 'string') return viewChecked(target, await checkParams(target, params))
    const found = await overlay(target)
    return found?.updates.reduce((rows: unknown, o) => o.update(rows), found.saved)
  }

  const checkParams = async <Params>(query: Query<Params, unknown>, params: unknown): Promise<Params> => {
    const checked = await query.params['~standard'].validate(params)
    if (checked.issues) throw new Error(`${query.name}: invalid params: ${checked.issues.map((i) => i.message).join('; ')}`)
    return checked.value
  }

  const viewChecked = async <Params, Rows>(query: Query<Params, Rows>, params: Params): Promise<Rows | undefined> => {
    const found = await overlay(keyOf(query, params))
    if (!found) return undefined
    const base = await query.rows['~standard'].validate(found.saved)
    if (base.issues) return undefined
    const onQuery = (o: SomeOptimistic): o is Optimistic<Params, Rows> => o.query === query
    return found.updates.filter(onQuery).reduce((rows, o) => o.update(rows), base.value)
  }

  return {
    /**
     * Sends what's waiting, fetches the query and saves the answer, then returns it with the changes
     * still waiting on top. When the fetch fails (no network, a non-2xx answer, or one that doesn't
     * match `rows`), it returns the saved answer instead, and throws the fetch's error if there is none.
     */
    async load<Params, Rows>(query: Query<Params, Rows>, params: Params): Promise<Rows> {
      const checked = await checkParams(query, params)
      await flush()
      const s = await session()
      let failed: { error: unknown } | undefined
      try {
        const answer = await query.read(checked, { url, headers: s?.headers ?? {}, fetch: send })
        await checkRows(query.name, query.rows, answer)
        await save(keyOf(query, checked), answer)
      } catch (error) {
        failed = { error }
      }
      const rows = await viewChecked(query, checked)
      if (rows !== undefined) return rows
      throw failed ? failed.error : new Error(`query ${query.name}: the saved answer doesn't match rows`)
    },

    view,
    remember,

    /** Saves a change for the signed-in user with a device-made ID, or the `id` given, and returns that ID. */
    async enqueue(change: Change, { id = crypto.randomUUID() }: { id?: string } = {}): Promise<string> {
      if (typeof id !== 'string' || !id) throw new Error('enqueue: id must be a non-empty string')
      const def = byName.get(change.kind)
      if (!def) throw new Error(`enqueue: unknown kind "${change.kind}"; add its defineChange to kinds`)
      const checked: StandardSchemaV1.Result<unknown> = await def.payload['~standard'].validate(change.payload)
      if (checked.issues) throw new Error(`${change.kind}: invalid payload: ${checked.issues.map((i) => i.message).join('; ')}`)
      const s = await session()
      if (!s) throw new Error('enqueue: sign in to save changes')
      // The input payload, not the schema's output: the server validates it again with the same schema.
      await use(async (db) => {
        if ((await db.query('SELECT 1 FROM outbox WHERE id = ?', [id])).rows.length) throw new Error(`enqueue: a change with ID ${id} is already waiting`)
        await db.transaction([
          { sql: 'INSERT INTO counters VALUES (?, 1) ON CONFLICT (user_id) DO UPDATE SET seq = seq + 1', params: [s.user] },
          {
            sql: 'INSERT INTO outbox (seq, id, user_id, kind, payload) SELECT seq, ?, ?, ?, ? FROM counters WHERE user_id = ?',
            params: [id, s.user, change.kind, JSON.stringify(change.payload), s.user],
          },
        ])
      })
      return id
    },

    flush,

    pending,

    /** The signed-in user's line, for a notice like "3 waiting · can't send since 9:00" (D21, Q15). */
    async waiting(): Promise<{ count: number; error: string | null; stuckSince: number | null }> {
      const s = await session()
      const line = s ? (await pending()).filter((c) => c.userId === s.user) : []
      return { count: line.length, error: line[0]?.lastError ?? null, stuckSince: line[0]?.stuckSince ?? null }
    },

    /** Sign-out: clears the outbox, saved answers and every user's count, and starts a new clientId, so a fresh count never looks like a resend (D20). */
    wipe: () =>
      use((db) =>
        db.transaction([
          { sql: 'DELETE FROM outbox' },
          { sql: 'DELETE FROM seen' },
          { sql: 'DELETE FROM sent' },
          { sql: 'DELETE FROM counters' },
          { sql: "UPDATE meta SET value = ? WHERE key = 'clientId'", params: [crypto.randomUUID()] },
        ]),
      ).then(() => {}),
  }
}

export type SyncClient = ReturnType<typeof createSync>

export interface Store {
  get(name: string): string | null
}
export interface Reply {
  ok: boolean
  error: string
}
export type Source<Args extends readonly unknown[], Answer> = (args: Args, store: Store, storage: Storage) => Promise<Answer>

export interface ExactSyncOptions<Queries, Changes> {
  url: string
  session: (store: Store) => Session | Promise<Session>
  queries: Queries
  changes: Changes
  db?: string
  fetch?: Fetch
}

export type ExactSources<Queries, Changes> = {
  [K in keyof Queries]: Queries[K] extends Query<infer Params, infer Rows> ? Source<readonly [Params], Rows> : never
} & {
  [K in keyof Changes]: Changes[K] extends ChangeDef<string, number, infer S> ? Source<readonly [StandardSchemaV1.InferInput<S>], Reply> : never
} & {
  sync: Source<readonly [], Reply>
  waiting: Source<readonly [], Awaited<ReturnType<SyncClient['waiting']>>>
  /** Sign-out: clears what waits on the device and the saved answers (D13). */
  wipe: Source<readonly [], Reply>
}

const failed = (error: unknown): Reply => ({ ok: false, error: error instanceof Error ? error.message : String(error) })

type Answerer = (source: string, args: readonly unknown[], store: Store, storage: Storage) => Promise<unknown>

export function exactSync<const Queries extends Record<string, SomeQuery>, const Changes extends Record<string, KindDef>>(
  options: ExactSyncOptions<Queries, Changes>,
): { sources: ExactSources<Queries, Changes>; answer: Answerer }
export function exactSync({
  url,
  session,
  queries,
  changes,
  db = 'app:/data/sync.db',
  fetch,
}: ExactSyncOptions<Record<string, Query<unknown, unknown>>, Record<string, KindDef>>): { sources: object; answer: Answerer } {
  const names = [...Object.keys(queries), ...Object.keys(changes)]
  for (const name of names) {
    if (name === 'sync' || name === 'waiting' || name === 'wipe') throw new Error(`exactSync: "${name}" is the library's own source; give that query or change another name`)
    if (names.indexOf(name) !== names.lastIndexOf(name)) throw new Error(`exactSync: "${name}" names both a query and a change; give one another name`)
  }
  const kinds = Object.values(changes)
  const client = (store: Store, storage: Storage) => createSync({ storage, db, url, kinds, session: () => session(store), fetch })

  const read =
    (query: Query<unknown, unknown>): Source<readonly unknown[], unknown> =>
    ([params], store, storage) =>
      client(store, storage).load(query, params)

  const write =
    (def: KindDef): Source<readonly unknown[], Reply> =>
    async ([payload], store, storage) => {
      const sync = client(store, storage)
      let id: string
      try {
        id = await sync.enqueue({ kind: `${def.kind}@${def.version}`, payload })
      } catch (error) {
        return failed(error)
      }
      tapsAwaiting.set(id, undefined)
      try {
        await sync.flush().catch(() => [])
        const answered = tapsAwaiting.get(id)
        return answered && !answered.ok ? { ok: false, error: answered.error } : { ok: true, error: '' }
      } finally {
        tapsAwaiting.delete(id)
      }
    }

  const sources: Record<string, Source<readonly unknown[], unknown>> = {
    ...Object.fromEntries(Object.entries(queries).map(([name, query]) => [name, read(query)])),
    ...Object.fromEntries(Object.entries(changes).map(([name, def]) => [name, write(def)])),
    sync: async (_args, store, storage) => {
      for (const r of await client(store, storage).flush({ now: true })) if (!r.ok) return { ok: false, error: r.error }
      return { ok: true, error: '' }
    },
    waiting: (_args, store, storage) => client(store, storage).waiting(),
    wipe: (_args, store, storage) =>
      client(store, storage)
        .wipe()
        .then((): Reply => ({ ok: true, error: '' }), failed),
  }

  return {
    sources,
    answer: async (source, args, store, storage) => {
      if (!Object.hasOwn(sources, source)) throw new Error(`exactSync: no source named "${source}"`)
      return sources[source](args, store, storage)
    },
  }
}
