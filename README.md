# exact-sync

Offline-first sync for [Expo Exact](https://github.com/expo/exact) apps that talk to their own
backend. Changes are saved in an outbox on the device first, sent in order and in batches, and
applied by the server exactly once by their change ID. The screen shows the server's last answer
with the device's waiting changes on top.

Status: not started. This README is the design brief. It comes from Co-op Inventory
(`bmanquen/co-op-inventory-management`), whose offline +/− counting (PR #30) and its
generalization into one outbox and `POST /changes` are the first working version of this library.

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
  backoff wait, and `waiting()`. `session: (store) => ({ user, headers }) | null` reads the
  sign-in from Exact's store, and each call brings its own `storage`. The app spreads
  `sources` into its generated `Sources`, so a Contract shape that doesn't match fails `tsc`, and
  writes its own literal `grants` (`net.fetch <url>`, `sqlite.open app:/data/sync.db`), since
  Exact reads them only from constants in `app.ts`.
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
  its user, and `flush` sends only the signed-in user's changes. A 401 keeps everything and waits
  for a new token.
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

Releases: 0.x on npm once Co-op Inventory runs on the library. 1.0 once the API is stable and
there are adapters beyond SQLite.

Each PR's title is a [Conventional Commit](https://www.conventionalcommits.org) (`feat: …`,
`fix: …`, `feat!: …` for a breaking change), because the squash-merged title is the changelog line
and decides the next version. release-please keeps a release PR open; merging it tags the version
and publishes it to npm. Before 1.0, a breaking change or a feature raises the minor version and a fix
the patch.
