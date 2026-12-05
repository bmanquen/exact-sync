// Stub of #4/#5 (exact-sync/client): outbox, clientId, per-user seq, flush in batches of 100.
// No backoff/retry_at, no seen/view/load, no wipe. `storage` and `fetch` are passed in, as the
// real client must take them from the source that calls it.
import type { Change } from '../../index.ts'
import type { Storage } from '../storage.ts'

type Db = Awaited<ReturnType<Storage['sqlite']['open']>>

export interface SyncOptions {
  storage: Storage
  db: string
  url: string
  kinds: unknown[]
  queries?: unknown[]
  headers: () => Promise<Record<string, string>>
  user: () => string | null
  fetch: typeof globalThis.fetch
}

export function createSync({ storage, db: path, url, headers, user, fetch }: SyncOptions) {
  let queue: Promise<unknown> = Promise.resolve()
  // One connection at a time, opened per use and closed after (D6).
  const use = <T>(fn: (db: Db) => Promise<T>): Promise<T> => {
    const run = queue.then(async () => {
      const db = await storage.sqlite.open(path)
      try {
        await db.transaction([
          { sql: 'CREATE TABLE IF NOT EXISTS outbox (id TEXT PRIMARY KEY, user_id TEXT, seq INTEGER, kind TEXT, payload TEXT)' },
          { sql: 'CREATE TABLE IF NOT EXISTS counters (user_id TEXT PRIMARY KEY, seq INTEGER)' },
          { sql: 'CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)' },
          { sql: "INSERT OR IGNORE INTO meta VALUES ('clientId', ?)", params: [crypto.randomUUID()] },
        ])
        return await fn(db)
      } finally {
        await db.close()
      }
    })
    queue = run.catch(() => {})
    return run
  }

  const pending = () =>
    use(async (db) =>
      (await db.query('SELECT id, user_id, seq, kind, payload FROM outbox ORDER BY user_id, seq')).rows.map(([id, userId, seq, kind, payload]) => ({
        id: String(id),
        userId: String(userId),
        seq: Number(seq),
        kind: String(kind),
        payload: JSON.parse(String(payload)),
      })),
    )

  return {
    pending,

    async enqueue(change: Change) {
      const userId = user()
      if (!userId) throw new Error('enqueue needs a signed-in user')
      const id = crypto.randomUUID()
      await use((db) =>
        db.transaction([
          { sql: 'INSERT INTO counters VALUES (?, 1) ON CONFLICT (user_id) DO UPDATE SET seq = seq + 1', params: [userId] },
          {
            sql: 'INSERT INTO outbox VALUES (?, ?, (SELECT seq FROM counters WHERE user_id = ?), ?, ?)',
            params: [id, userId, userId, change.kind, JSON.stringify(change.payload)],
          },
        ]),
      )
      return id
    },

    async flush() {
      const userId = user()
      if (!userId) return
      const rows = (await pending()).filter((c) => c.userId === userId).slice(0, 100)
      if (!rows.length) return
      const clientId = await use(async (db) => (await db.query("SELECT value FROM meta WHERE key = 'clientId'")).rows[0][0])
      let res: Response
      try {
        res = await fetch(url, {
          method: 'POST',
          headers: { 'content-type': 'application/json', ...(await headers()) },
          body: JSON.stringify({ v: 1, clientId, changes: rows.map(({ id, seq, userId, kind, payload }) => ({ id, seq, userId, kind, payload })) }),
        })
      } catch (error) {
        if (error instanceof Error && error.name === 'FetchError') return
        throw error
      }
      if (!res.ok) return
      // A whole-batch { retry: true } (unknown v) has no results and keeps everything.
      const { results = [] }: { results?: { id: string; retry?: boolean }[] } = await res.json()
      const done: string[] = []
      for (const r of results) {
        if (r.retry) break
        done.push(r.id)
      }
      if (done.length) await use((db) => db.transaction(done.map((id) => ({ sql: 'DELETE FROM outbox WHERE id = ?', params: [id] }))))
    },
  }
}

export type SyncClient = ReturnType<typeof createSync>
