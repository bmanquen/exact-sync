# exact-sync

Offline-first sync for [Expo Exact](https://github.com/expo/exact) apps that talk to their own
backend. Changes are saved in an outbox on the device first, sent in order and in batches, and
applied by the server exactly once by their change ID. The screen shows the server's last answer
with the device's waiting changes on top.

Status: working, not yet on npm. 0.1.0 waits until Consign (`bmanquen/consign`), the app this
library came from, runs on it. The wire protocol is in [docs/protocol.md](docs/protocol.md), for a
backend that doesn't use the server helper.

## Quick start

This adds offline taps to a fresh Exact app (`bun exact.mjs new my-app`), with a Bun server beside
it. A tap counts on screen at once, waits on the device while offline, survives a relaunch, and
reaches the server when the connection comes back.

```sh
bun add exact-sync zod
```

Any [Standard Schema](https://standardschema.dev) library works. Zod 4 makes the Exact build print
three `code-from-string` warnings; Zod catches that error and takes another path, so the app works.

### 1. Define the query and the change once

`changes.ts` is imported by both the app and the server. A query is your own REST GET; a change
is a kind with its payload, how it shows on screen now (`optimistic`), and how the server applies
it (`apply`).

```ts
// changes.ts
import { z } from 'zod'
import { defineChange, defineQuery, on, refuse } from 'exact-sync'

export const counts = defineQuery('counts', {
  params: z.object({ listId: z.string() }),
  get: ({ listId }) => `/lists/${encodeURIComponent(listId)}/counts`,
  rows: z.array(z.object({ id: z.string(), n: z.number() })),
})

export const tap = defineChange('counter.tap', 1, {
  payload: z.object({ listId: z.string(), id: z.string() }),
  optimistic: (c) => [on(counts, { listId: c.listId }, (rows) => rows.map((r) => (r.id === c.id ? { ...r, n: r.n + 1 } : r)))],
  apply: async (tx, c) => {
    const row = await tx.get('SELECT n FROM counts WHERE list_id = ? AND id = ?', [c.listId, c.id], z.object({ n: z.number() }))
    if (!row) throw refuse(`No counter called ${c.id}.`)
    await tx.run('UPDATE counts SET n = n + 1 WHERE list_id = ? AND id = ?', [c.listId, c.id])
  },
})
```

`throw refuse(reason)` turns a change down: its writes roll back, the device drops it, and the
call that sent it (the tap, or a later `sync()`) replies `{ ok: false, error: reason }`.
`tx.get(sql, params, schema)` checks the row and types it.

### 2. Mount the route on the server

`changesHandler` is the whole `POST /changes` route, and creates its own tables. `user` returns
the signed-in user's ID, or `null` for a 401. The web app is another origin, so give it `cors`
and mount the handler for `OPTIONS` too.

```ts
// server.ts: bun server.ts
import { Database } from 'bun:sqlite'
import { changesHandler } from 'exact-sync/server'
import { sqlite } from 'exact-sync/server/sqlite'
import { API } from './app.ts'
import { tap } from './changes.ts'

const db = new Database(process.env.DB ?? 'data.db')
db.run('CREATE TABLE IF NOT EXISTS counts (list_id TEXT NOT NULL, id TEXT NOT NULL, n INTEGER NOT NULL, PRIMARY KEY (list_id, id))')
db.run("INSERT OR IGNORE INTO counts (list_id, id, n) VALUES ('home', 'cups', 0)")

const user = async (req: Request) => (req.headers.get('authorization') === 'Bearer ada' ? 'ada' : null)
const changes = changesHandler({ db: sqlite(db), kinds: [tap], user, cors: { origin: '*' } })
const headers = { 'access-control-allow-origin': '*', 'access-control-allow-headers': 'authorization' }

const { hostname, port } = new URL(API)
Bun.serve({
  hostname,
  port: Number(port),
  routes: {
    '/changes': { POST: changes, OPTIONS: changes },
    '/lists/:listId/counts': {
      OPTIONS: () => new Response(null, { status: 204, headers }),
      GET: async (req) =>
        (await user(req))
          ? Response.json(db.query('SELECT id, n FROM counts WHERE list_id = ? ORDER BY id').all(req.params.listId), { headers })
          : new Response(null, { status: 401, headers }),
    },
  },
})
```

`sqlite()` also takes a node:sqlite `DatabaseSync` or a libSQL client. In production, set `cors`
to your web app's origin, or a list of them.

### 3. Write the app's sources

`exactSync` writes one source per query and per change, each named by its key in `queries` or
`changes`, plus `sync()`, `waiting()` and `wipe()`. It throws at setup if a key is one of those
three names, or if a query and a change share a key. Spread the sources into the generated
`Sources`, so a Contract that doesn't match fails `tsc`. Exact reads `grants` only from a literal
in `app.ts`: it needs the server and the library's database.

```ts
// app.ts
import type { Answer, Sources } from './app.contract.d.ts'
import { exactSync } from 'exact-sync/client'
import { counts, tap } from './changes.ts'

export const API = 'http://127.0.0.1:8787'
export const grants = 'net.fetch http://127.0.0.1:8787\nsqlite.open app:/data/sync.db'

const sync = exactSync({
  url: API,
  session: () => ({ user: 'ada', headers: { authorization: 'Bearer ada' } }),
  queries: { counts },
  changes: { tap },
})

const sources: Sources = { ...sync.sources }
export const answer: Answer = (source, args, store, storage, native) => sources[source](args, store, storage, native)
```

`session` gets Exact's `store`, so a real app reads its sign-in there
(`const token = store.get('token')`) and returns `null` when signed out. Each change remembers
its user and is sent only while that user is signed in. On sign-out, the Contract calls `wipe()`
beside the app's own sign-out: it drops the waiting changes and saved answers and replies
`{ ok, error }`.

### 4. Use them in the Contract

A query is a resource, a change is a mutation that refreshes the query, a task calls `sync()`
when the device comes back online, and signing out calls `wipe()`. Contract has no object
literals, so the params and payload are shapes built by name.

```text
// app.contract
shape Count
  id: string
  n: number

shape Reply
  ok: bool
  error: string

shape Waiting
  count: number
  error: option<string>
  stuckSince: option<number>

shape List
  listId: string

shape Tap
  listId: string
  id: string

shape Page
  onLine: bool

routes nav
  home "/"

component MyApp
  resource page = exactPage() as shape Page
  resource list = counts(List(listId="home")) as shape Count[] else empty()
  resource line = waiting() as shape Waiting
  mutation tapped as shape Reply refreshes list, line
  mutation synced as shape Reply refreshes list, line
  mutation wiped as shape Reply refreshes list, line

  task resync when page.onLine
    after(1, resync)

  action add(id: string)
    send tapped = tap(Tap(listId="home", id=id))
  action resync
    send synced = sync()
  action signOut
    send wiped = wipe()

  view
    main testId="root" navigationKey=`${top(nav).id}` width="100%" height="100%"
      column padding=16
        for c in list key=c.id
          button press=add(c.id) testId=`tap-${c.id}`
            text `${c.id}: ${c.n}` testId=`count-${c.id}`
        text `${line.count} waiting` testId="waiting"
        button press=signOut testId="sign-out"
          text "Sign out"
```

Run `bun exact.mjs contract types app.contract -o app.contract.d.ts`, then `bun exact.mjs web`.
A tap's reply is `{ ok: true }` offline too, because the change waits; a server refusal is that
tap's `error`. `waiting()` reports how many changes wait, the error that holds the line, and since
when.

### 5. Test it offline

```text
// app.test.contract
test "an offline tap shows at once, survives a reload, and reaches the server on reconnect"
  clock data
  expect text "count-cups" == "cups: 0"
  prefer online false
  fail fetch "http://127.0.0.1:8787"
  tap "tap-cups"
  clock data
  expect text "count-cups" == "cups: 1"
  expect text "waiting" == "1 waiting"
  reload
  clock data
  expect text "count-cups" == "cups: 1"
  expect text "waiting" == "1 waiting"
  pass fetch "http://127.0.0.1:8787"
  prefer online true
  clock +1
  clock data
  clock settle
  expect text "waiting" == "0 waiting"
  expect text "count-cups" == "cups: 1"
```

`bun exact.mjs test web` starts `server.ts` on an empty database for each test and runs it.

### Lower level

`exactSync` is built on `createSync({ storage, db, url, kinds, session })`, made on each source call
with that call's `storage`. Use it when a source needs more than one call: `load(query, params)`,
`enqueue(change, { id })` to keep an ID the app already gave a change, `flush()`, `pending()`,
`waiting()` and `wipe()`.

## Why it exists

As of expo/exact `d1a1247d5` (Nov 2026):

- `@exact/convex` has no persisted cache or optimistic updates, and the Supabase recipe lists
  offline as still to do.
- Exact's `large-live-list` recipe shows an outbox for a socket app, as a pattern to copy, not code
  to install.
- Snapback, Expo's own sync engine, does offline writes, but its client isn't in the public
  repository and it replaces your backend.
- Third-party engines (PowerSync, Turso Sync, Zero, LiveStore) need an SDK that keeps timers,
  sockets or storage between answers, which an Exact data module can't run.
- TanStack DB's `@tanstack/offline-transactions` runs only with workarounds (tested 2026-12-01).
  Even then its retry timers never fire, its defaults silently fall back to online-only, and it
  has no server side.

So an Exact app with its own REST API has nothing to install for offline writes. That's the gap.

## Constraints from Exact

- `app.ts` can import pure packages (LLP 1027 D5), but code runs only inside a source's answer. The
  library therefore exports functions that the app's sources call; the app's Contract decides when
  sync runs (for example `task poll mount` with `every(10000, pull)`).
- Storage is `storage.sqlite.open(path)` under a `sqlite.open app:/data/….db` grant. An open
  database locks its file, so open it per use, close it after, and run every use through one
  queue. No `BEGIN`/`COMMIT`: use `db.transaction([{ sql, params }])`.
- Network is `fetch` under a `net.fetch` grant; tell no network (`FetchError` kind `Network` or
  `Timeout`) from an answer the server gave.
- Branch on storage error codes, not messages: `agent` and `unsupported` mean "no database here".

## Design

The full design is in the PRD
(https://ampcode.com/artifacts/exact-sync-prd-e3b89147-d2cc-410c-9874-f507adfbc7f8). Two
principles decide close calls: excellent developer experience, and a small library that fits
beside the rest of an app's stack.

Shared definitions, imported by the app and the server:

- `defineChange(kind, version, { payload, optimistic, apply })`: one typed definition per kind of
  change. `optimistic` says how the screen shows it now, as a function of the change that lists
  the queries it alters: `optimistic: (c) => [on(stock, { storeId: c.storeId }, (rows) => ...)]`,
  with `rows` typed from the query's `fetch`. `apply` is the app's own server code.
  The library has no merge rules: how changes combine is the app's logic in `apply`.
- `defineQuery(name, { params, get, rows })`: a read, still the app's own REST GET. `get` turns the params
  into a path, encoding each one (`` get: ({ storeId }) => `/stores/${encodeURIComponent(storeId)}/stock` ``),
  the client adds the server's URL and the sign-in headers, and the answer is checked against `rows`. For a read that doesn't fit, `fetch(params, { url, headers, fetch })` does it by hand, and its answer is still checked against `rows`.
- A new version carries `from: { 1: (v1) => v2 }`, so the server upgrades older changes. A
  version the server doesn't know yet waits with `retry`, and nothing is lost.

Client (`exact-sync/client`), called from the app's sources:

- `exactSync({ url, session, queries, changes, db?, fetch? })` writes the app's Exact sources.
  Each query becomes a resource source under the app's name for it (`stock(params)` → the saved
  answer with waiting changes on top), and each change a mutation source (`adjust(payload)` →
  `{ ok, error }`: it saves the change and tries to send it, so a refusal is that tap's reply,
  and offline it replies ok and the change waits). It adds `sync()`, which sends now and skips the
  backoff wait, `waiting()`, and `wipe()` for sign-out. It throws at setup if a key in `queries`
  or `changes` is one of those three names, or if a query and a change share a key.
  `session: (store) => ({ user, headers }) | null` reads the sign-in from Exact's store, and each
  call brings its own `storage`. The app spreads `sources` into its generated `Sources`, so a
  Contract shape that doesn't match fails `tsc`, and writes its own literal `grants`
  (`net.fetch <url>`, `sqlite.open app:/data/sync.db`), since Exact reads them only from
  constants in `app.ts`.
- `createSync({ storage, db, url, kinds, session })`, made on each source call with that call's
  `storage` and `session: () => ({ user, headers }) | null`, then `enqueue`, `flush`, `pending`,
  `waiting`, `load`, `view` and `wipe`. `waiting()` is the signed-in user's line as
  `{ count, error, stuckSince }`, with `stuckSince` in Unix ms. `remember(query, params, rows)` saves an answer the app made itself, such as a new store's empty
  stock list. `remember`/`view` by key are the low-level layer under `load`.
- One outbox on the device, sent oldest first, up to 100 per request. A change is deleted once
  the server applies or refuses it. A stuck change never gives up: it waits at the head of the
  line with exponential backoff (2s doubling to 5 min, ±20% jitter, `Retry-After` honored), kept
  as a `retryAt` in the outbox because the library has no timer of its own: `flush` sends nothing
  before it, and `flush({ now: true })`, for launch and reconnect, skips the wait. No network
  doesn't grow the wait. A 4xx that resending can't fix (all but 401, 408, 425 and 429) waits for
  the next `flush({ now: true })`.
- Change IDs are UUIDs made on the device, so new items need no ID swap. `enqueue(change, { id })`
  keeps an ID the app gives instead, such as a change moved in from the app's own outbox; an install
  uses each ID once. Each change remembers
  its user, and `flush` sends only the signed-in user's changes. A 401 keeps everything and sets
  no wait, so the next send tries again with whatever token the app has then.
- A `seen` table holds the server's last answers, and `view` returns them with the signed-in
  user's waiting changes on top, each run through its kind's `optimistic` (older versions upgraded
  through `from`). `load(query, params)` flushes, fetches, saves and returns that view; when the
  fetch fails, it returns the saved answer with the changes on top instead. The answer is saved as
  the server sent it and checked against `rows` when read back, so a `rows` schema may transform
  it. A change the server has confirmed stays on top of the saved answers it touches until a fresh
  answer replaces them. Sign-out wipes the outbox and `seen`. The library migrates its own tables on the device.

Protocol: `POST /changes` with `{ v: 1, clientId, changes: [{ id, seq, userId, kind, payload }] }` answers
`{ results: [{ id, ok, error?, retry? }] }`, in order, stopping at the first `retry`. `clientId` is
one UUID per install and `seq` counts each user's line on it, so the server checks device order:
a resend gets the outcome stored the first time (refusals included), and a gap or an unknown `v`
answers `retry`.

Server helper (`exact-sync/server`): `changesHandler({ db, kinds, user })` is the whole route. It
applies each change once by its ID, recording the ID in the same transaction as `apply`, in the
order the device made them. `apply(tx, change, { user, id })` gets the change's ID, so an app can
record it in its own history or skip a change an older endpoint already took. It reaches the database through a small adapter (`transaction`,
`run`, `get`), and 0.x ships SQLite/libSQL only. In `apply`, `tx.get(sql, params, schema)` checks
the row with a Standard Schema and types it; without a schema its columns are `unknown`. Params
are SQL values (`SqlParam`). It creates its own tables, or with
`migrate: false` the app runs the SQL from `npx exact-sync migrations`.

Testing (`exact-sync/testing`): the real client and server in one process, with a fake network
(off, lost replies, duplicates) and restarts. `checkKinds()` fails when a kind's `optimistic` and
`apply` disagree.

Releases: 0.x on npm once Consign runs on the library. 1.0 once the API is stable and
there are adapters beyond SQLite.

Each PR's title is a [Conventional Commit](https://www.conventionalcommits.org) (`feat: …`,
`fix: …`, `feat!: …` for a breaking change), because the squash-merged title is the changelog line
and decides the next version. release-please keeps a release PR open; merging it tags the version
and publishes it to npm. Before 1.0, a breaking change or a feature raises the minor version and a fix
the patch.
