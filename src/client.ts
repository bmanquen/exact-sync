// exact-sync/client: the device side, called from the app's sources (D5). This part (#4) is the outbox,
// enqueue, the install's clientId and each user's seq (D20). Sending is #5, reads #7, Exact sources #21.
import type { Change, ChangeDef, StandardSchemaV1 } from './index.ts'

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
  kinds: ChangeDef<string, number, any>[]
  /** Reads the sign-in from the store the source call got (D16), e.g. `() => appSession(store)`. */
  session: () => Session | Promise<Session>
  /** Tests only: a fake network. */
  fetch?: typeof globalThis.fetch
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
]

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
  const code = typeof error === 'object' && error !== null && 'code' in error ? error.code : undefined
  if (code !== 'agent' && code !== 'unsupported') return error
  return Object.assign(new Error(`exact-sync: there is no device database here (storage error "${code}"), so changes can't be saved`, { cause: error }), { code })
}

// One queue per database file, shared by every client made for it: an open database locks its file (D6).
const queues = new Map<string, Promise<unknown>>()

/** Cheap to make on every source call: it holds no connection, and clients on one file share a queue. */
export function createSync({ storage, db: path, kinds, session }: SyncOptions) {
  const byName = new Map(kinds.map((def) => [`${def.kind}@${def.version}`, def]))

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

  return {
    /** Saves a change for the signed-in user with a device-made ID, and returns that ID. */
    async enqueue(change: Change): Promise<string> {
      const def = byName.get(change.kind)
      if (!def) throw new Error(`enqueue: unknown kind "${change.kind}"; add its defineChange to kinds`)
      const checked: StandardSchemaV1.Result<unknown> = await def.payload['~standard'].validate(change.payload)
      if (checked.issues) throw new Error(`${change.kind}: invalid payload: ${checked.issues.map((i) => i.message).join('; ')}`)
      const s = await session()
      if (!s) throw new Error('enqueue: sign in to save changes')
      const id = crypto.randomUUID()
      // The input payload, not the schema's output: the server validates it again with the same schema.
      await use((db) =>
        db.transaction([
          { sql: 'INSERT INTO counters VALUES (?, 1) ON CONFLICT (user_id) DO UPDATE SET seq = seq + 1', params: [s.user] },
          {
            sql: 'INSERT INTO outbox (seq, id, user_id, kind, payload) SELECT seq, ?, ?, ?, ? FROM counters WHERE user_id = ?',
            params: [id, s.user, change.kind, JSON.stringify(change.payload), s.user],
          },
        ]),
      )
      return id
    },

    /** Clears the outbox and every user's count, and starts a new clientId, so a fresh count never looks like a resend (D20). */
    wipe: () =>
      use((db) =>
        db.transaction([
          { sql: 'DELETE FROM outbox' },
          { sql: 'DELETE FROM counters' },
          { sql: "UPDATE meta SET value = ? WHERE key = 'clientId'", params: [crypto.randomUUID()] },
        ]),
      ).then(() => {}),
  }
}

export type SyncClient = ReturnType<typeof createSync>
