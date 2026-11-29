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

Client (the library's core):

- One outbox table: `seq, id, code, kind, payload` (JSON). `kind` names the change and doubles as
  its version.
- `enqueue(change)`, `pending()`, `flush()`: oldest first, up to 100 per request. Delete a change
  when the server applied or refused it; keep it and stop at no network, 5xx, 401, or `retry`.
- A `seen` table of the server's last answers, and a helper that returns them with pending changes
  applied on top.
- Wipe on sign-out, and migrations for the outbox table on the device.
- IDs made on the device (UUIDs), so new items need no ID swap.

Protocol: `POST /changes` with `{ changes: [{ id, kind, ... }] }` answers
`{ results: [{ id, ok, error?, retry? }] }`, in order, stopping at the first `retry`.

Server helper: apply a change once by its ID, recording the ID with its effect in one batch.
SQLite/libSQL first, Postgres later. Each kind has its own merge rule (add up deltas; latest
typed count wins by server arrival; same name means same item, with an alias).

## Before publishing

- Run it in Co-op Inventory for at least two kinds of change, including typed counts, on real
  phones.
- Ask Expo whether Snapback will serve existing REST backends, so this doesn't duplicate it.
- Fault tests: lost replies, duplicates, restarts mid-transaction, an older server.
