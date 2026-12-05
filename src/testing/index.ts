// exact-sync/testing (D17): the real client and the real changesHandler in one process, on node:sqlite,
// joined by a fake network that can go off, lose a reply, deliver a request twice, or delay.
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { setTimeout as sleep } from 'node:timers/promises'
import { changesHandler, createSync, nodeStorage, sqlite, type ChangeDef, type Query, type SyncClient } from './deps.ts'

// `db` is the connection changesHandler uses, so a write made while a change's `apply` awaits joins that
// change's transaction and rolls back with it.
export type Route = (req: Request, server: { db: DatabaseSync }) => Response | Promise<Response>

export interface TestSyncOptions {
  kinds: ChangeDef<string, number, any>[]
  queries?: Query[]
  /** The signed-in user at start. Default 'alex'. */
  user?: string | null
  /** The app's own GET handlers by path, e.g. { '/stock': (req, { db }) => Response.json(...) }.
   * A `/changes` route replaces the real one, e.g. to play a failing or older server; `server.handler` is the real one. */
  routes?: Record<string, Route>
}

type Fetch = (input: string | URL | Request, init?: RequestInit) => Promise<Response>

// What Exact's fetch throws with no network.
const offline = () => Object.assign(new Error('Network unreachable'), { name: 'FetchError', kind: 'Network' })

export function createTestSync({ kinds, user = 'alex', routes = {} }: TestSyncOptions) {
  const dir = mkdtempSync(join(tmpdir(), 'exact-sync-'))
  // The server outlives device restarts, so it keeps one adapter on its file (node:sqlite blocks on two).
  const db = new DatabaseSync(join(dir, 'server.db'))
  const handler = changesHandler({
    db: sqlite(db),
    kinds,
    user: async (req) => req.headers.get('authorization')?.replace(/^Bearer /, '') || null,
  })
  let current = user
  let generation = 0
  const net = { online: true, ms: 0, lose: 0, duplicate: 0 }

  // Each client gets its own fetch, so requests from a client that has since restarted lose their reply.
  const fetchFor = (sentBy: number): Fetch => async (input, init) => {
    if (net.ms) await sleep(net.ms)
    if (!net.online) throw offline()
    const req = input instanceof Request ? new Request(input, init) : new Request(new URL(String(input), 'http://exact-sync.test'), init)
    const path = new URL(req.url).pathname
    const route: Route | undefined = routes[path] ?? (path === '/changes' ? (r) => handler(r) : undefined)
    if (!route) return new Response('Not found', { status: 404 })
    if (net.duplicate) {
      net.duplicate--
      await route(req.clone(), { db })
    }
    const res = await route(req, { db })
    if (net.lose) {
      net.lose--
      throw offline()
    }
    // The device restarted while this request was out: the server got it, but nobody hears the reply.
    if (sentBy !== generation) throw offline()
    return res
  }

  const start = (): SyncClient =>
    createSync({
      storage: nodeStorage(dir),
      db: 'app:/data/sync.db',
      url: 'http://exact-sync.test',
      kinds,
      session: () => (current ? { user: current, headers: { authorization: `Bearer ${current}` } } : null),
      fetch: fetchFor(generation),
    })
  let client = start()

  return {
    get client() {
      return client
    },
    server: { db, handler },
    /** The fake network's fetch, for reaching `routes` (and `/changes`) as the device does now. */
    get fetch() {
      return fetchFor(generation)
    },
    network: {
      on: () => void (net.online = true),
      off: () => void (net.online = false),
      /** The server handles the next request, but its reply never arrives. */
      loseNextReply: () => void net.lose++,
      /** The server receives the next request twice; the device sees one reply. */
      duplicateNextRequest: () => void net.duplicate++,
      /** Hold every request this long before it reaches the server; 0 to stop. */
      delay: (ms: number) => void (net.ms = ms),
    },
    /** Sign in as another user, or null to sign out (the server then answers 401). */
    signIn: (userId: string | null) => void (current = userId),
    /** Restart the app: a new client over the same device storage. Replies to requests already out are lost. */
    async restart() {
      generation++
      client = start()
    },
    async close() {
      // changesHandler starts its table setup when created; let it run before the database closes.
      await new Promise(setImmediate)
      db.close()
      rmSync(dir, { recursive: true, force: true })
    },
  }
}

export type TestSync = ReturnType<typeof createTestSync>
