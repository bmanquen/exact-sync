# The `POST /changes` protocol

This is the wire protocol between an exact-sync client and a server. A backend written in any
language can implement it without the package. `changesHandler` from `exact-sync/server` is one
implementation of it.

The words MUST, MUST NOT and SHOULD are used as in RFC 2119.

## What the protocol guarantees

- Each change is applied at most once, however often the device sends it.
- Each user's changes from one install are applied in the order the device made them.
- A change the server refused stays refused: a resend gets the same refusal.
- Nothing is lost: a change the server can't handle yet waits on the device until it can.

## The request

```http
POST /changes
Content-Type: application/json
Authorization: Bearer …

{
  "v": 1,
  "clientId": "6f1c…",
  "changes": [
    {
      "id": "a3e0…",
      "seq": 7,
      "userId": "alex",
      "kind": "stock.adjust@1",
      "payload": { "storeId": "s1", "productId": "milk", "delta": 1 }
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `v` | The request version. This document describes `1`. |
| `clientId` | One non-empty string per install, usually a UUID. A sign-out that wipes the device starts a new one. |
| `changes` | Up to 100 changes, oldest first. It may be empty. |
| `changes[].id` | The change ID, made on the device (a UUID) or given by the app. It names the change for good. |
| `changes[].seq` | A whole number from 1 that counts this user's changes on this install: 1, 2, 3, … with no gaps. It never repeats for one `(clientId, userId)`, even after sent changes are deleted. A wipe starts a new `clientId`, and each user's count starts again at 1. |
| `changes[].userId` | The user who made the change. It MUST match the request's session. |
| `changes[].kind` | The kind and its version, joined by the last `@`: `stock.adjust@1`. |
| `changes[].payload` | The kind's own fields, as any JSON value. They are nested here so they may use any name, `id` and `kind` included. |

How the request is signed in is the app's choice, such as a bearer token or a cookie. The server
decides the session's user from it.

New fields arrive only with a new `v`. A server MUST NOT rely on fields that this version doesn't
list.

## The answer to the whole batch

The server checks the batch in this order and stops at the first rule that applies. It runs the
400 and 403 checks on each change in turn, so the first bad change decides which one the batch
gets. A batch answered with a 4xx applies nothing.

| Case | Status | Body |
| --- | --- | --- |
| No session | 401 | `{ "error": "…" }` |
| The body isn't a JSON object, or has no `v` | 400 | `{ "error": "…" }` |
| `v` is a version the server doesn't know | 200 | `{ "retry": true }` |
| `clientId` isn't a non-empty string, or `changes` isn't a list | 400 | `{ "error": "…" }` |
| A change has no string `id`, no whole-number `seq` from 1, or no string `kind` | 400 | `{ "error": "…" }` |
| A change's `userId` isn't the session's user | 403 | `{ "error": "…" }` |
| Otherwise | 200 | `{ "results": [ … ] }`, below |

The 403 covers the whole batch, so a client bug can't send changes under another user's name.
`{ "retry": true }` lets a newer app talk to an older server: the device keeps every change and
tries again later.

The server SHOULD give every error a short `error` string. The device shows it as the reason the
line is stuck.

## Each change's result

```json
{
  "results": [
    { "id": "a3e0…", "ok": true },
    { "id": "b81d…", "ok": false, "error": "Only 0 left." },
    { "id": "c02f…", "ok": false, "retry": true }
  ]
}
```

The server handles the changes one at a time, in request order, and answers each in the same
order with its `id`:

- `{ "id", "ok": true }`: applied, now or before.
- `{ "id", "ok": false, "error" }`: refused, now or before. `error` is a reason the app can show.
- `{ "id", "ok": false, "retry": true }`: not handled. The server MUST stop at the first
  `retry` and answer nothing after it.

The server keeps, for each `(clientId, userId)`, the highest `seq` it has stored an outcome for,
`last_seq`, starting at 0. It stores the outcome of every change it applies, and of every change
it refuses for its payload or the app's code, by `(id, clientId, userId)`. A refusal for a used
`seq` (rule 3) is not stored. For each change, in one database transaction:

1. **A gap.** When `seq > last_seq + 1`, answer `retry`. An earlier change hasn't arrived yet.
2. **A resend.** When an outcome is stored for this change, answer it again, `ok` or the same
   `error`, without applying anything, even when the resend carries a different `seq` that
   isn't a gap.
3. **A used `seq`.** When `seq <= last_seq` and this ID has no stored outcome, refuse the change
   with an error such as `seq 4 was already used by another change`. Applying it would break
   device order. Nothing is stored for it.
4. **A kind the server can't apply.** When the kind is unknown, or its version is newer than the
   server's, answer `retry`. It waits on the device until the server is deployed.
5. **An older version.** Upgrade the payload one version at a time to the newest, then go on.
6. **Apply.** Check the payload against the kind's schema, then run the app's code. Then store
   the outcome `ok` and set `last_seq` to `max(last_seq, seq)`, both in the same transaction as
   the change's effect.

A refusal comes from an invalid payload or from the app's code. The server MUST roll back the
change's own writes, then store the refusal and move `last_seq` in a transaction of its own. A
refusal that isn't stored would let a resend after a lost reply apply a change that was refused
the first time.

`last_seq` only moves up. A refusal stored late, after a concurrent request moved `last_seq`
past it, MUST NOT move it back.

When two requests carry the same change at once, it is applied once, and both answer with the
outcome that was stored.

Outcomes are kept for good. Pruning them would let a late resend apply a change twice.

### When the app's code fails

An error in the app's code that isn't a refusal, such as a lost database connection, fails the
request with a 5xx. That change's writes roll back and nothing is stored for it, so the device
sends it again later. Changes before it in the batch stay applied, and a resend gets their stored
outcomes.

## What the device does with the answer

This part is the client's, and a server can rely on it:

- It deletes changes answered `ok` or refused, and keeps the rest in order.
- It stops sending, keeping every change not yet answered, on no network, any error status, a
  `retry`, or an answer that doesn't line up with the request.
- A 401 sets no wait: the next send tries again, with whatever token the app has then.
- After a 5xx, a 408, 425 or 429, a `retry`, a timeout or an answer that doesn't line up, it waits
  before sending again: 2 s, doubling up to 5 minutes, with ±20% jitter. On a 5xx, 408, 425 or
  429, a `Retry-After` header sets the wait instead. Any other answer's `Retry-After` is ignored.
  No network doesn't grow the wait.
- A 4xx other than 401, 408, 425 and 429 waits until the app forces a send (`sync()`, which calls
  `flush({ now: true })`), such as on launch or reconnect, since sending the same request again
  can't change the answer.
- It sends only the signed-in user's changes. Other users' changes wait on the device.
- A resend after a lost reply carries the same `id` and `seq` values.

## CORS

A web build that calls the server from another origin needs CORS on this route. With
`changesHandler({ …, cors: { origin } })`, the handler:

- answers an `OPTIONS` preflight with 204;
- adds `Access-Control-Allow-Methods: POST, OPTIONS` and `Access-Control-Allow-Headers` (the
  preflight's requested headers, else `authorization, content-type`) to every response, errors
  included;
- sets `Access-Control-Allow-Origin` to `origin` when it's a string, such as `'*'`, or, when it's
  a list, echoes the request's `Origin` if the list has it, with `Vary: Origin`.

The app mounts the handler for `OPTIONS` as well as `POST`. A server that handles CORS itself
leaves the option off.

## The server's tables

`changesHandler` keeps `last_seq` and the outcomes in its own tables, which
`npx exact-sync migrations` prints as SQL:

- `sync_clients (client_id, user_id, last_seq)`, keyed by `(client_id, user_id)`.
- `sync_applied (change_id, user_id, client_id, seq, ok, error, applied_at)`, keyed by
  `(change_id, client_id, user_id)`.
- `sync_schema (id, version)`, one row with the tables' version.

Another implementation may keep the same facts however it likes.
