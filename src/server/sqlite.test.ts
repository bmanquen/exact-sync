import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import { DatabaseSync } from 'node:sqlite';
import { createClient } from '@libsql/client';
import { sqlite, migrations } from './sqlite.ts';
import { changesHandler, type SyncDb } from '../server.ts';
import type { SqlParam } from '../index.ts';
import { defineChange, refuse, type StandardSchemaV1 } from '../index.ts';

// Each client opens a file, so a test can close it and reopen the same database.
const clients = {
  'node:sqlite': (path: string) => {
    const db = new DatabaseSync(path);
    return { db: sqlite(db), exec: async (sql: string) => db.exec(sql), close: () => db.close() };
  },
  libsql: (path: string) => {
    const db = createClient({ url: `file:${path}` });
    return { db: sqlite(db), exec: async (sql: string) => void (await db.executeMultiple(sql)), close: () => db.close() };
  },
  'node:sqlite readBigInts': (path: string) => {
    const db = new DatabaseSync(path, { readBigInts: true });
    return { db: sqlite(db), exec: async (sql: string) => db.exec(sql), close: () => db.close() };
  },
  'libsql intMode bigint': (path: string) => {
    const db = createClient({ url: `file:${path}`, intMode: 'bigint' });
    return { db: sqlite(db), exec: async (sql: string) => void (await db.executeMultiple(sql)), close: () => db.close() };
  },
};

// oxlint-disable-next-line typescript/consistent-type-assertions -- a test schema that accepts any value as T
const anything = <T>(): StandardSchemaV1<T> => ({ '~standard': { version: 1, vendor: 'test', validate: (value) => ({ value: value as T }) } });
const add = defineChange('counter.add', 1, {
  payload: anything<{ by: number }>(),
  async apply(tx, c) {
    if (c.by < 0) throw refuse('no negatives');
    await tx.run('UPDATE counter SET n = n + ?', [c.by]);
  },
});

// The real POST /changes route on this adapter.
function route(db: SyncDb, options: { migrate?: boolean } = {}) {
  const handler = changesHandler({ db, kinds: [add], user: async (req) => req.headers.get('x-user'), ...options });
  return async (changes: { id: string; seq: number; by?: number }[], { user = 'u1', clientId = 'c1' } = {}) => {
    const body = { v: 1, clientId, changes: changes.map(({ id, seq, by = 1 }) => ({ id, seq, userId: user, kind: 'counter.add@1', payload: { by } })) };
    const res = await handler(new Request('http://x/changes', { method: 'POST', headers: { 'x-user': user }, body: JSON.stringify(body) }));
    assert.equal(res.status, 200);
    const { results }: { results: unknown[] } = await res.json();
    return results;
  };
}

const read = (db: SyncDb, sql: string, params?: SqlParam[]) => db.transaction((tx) => tx.get(sql, params));
const counter = async (db: SyncDb) => (await read(db, 'SELECT n FROM counter'))!.n;
const lastSeq = async (db: SyncDb, clientId = 'c1', user = 'u1') =>
  (await read(db, 'SELECT last_seq FROM sync_clients WHERE client_id = ? AND user_id = ?', [clientId, user]))?.last_seq;

for (const [name, open] of Object.entries(clients)) {
  const fresh = () => join(mkdtempSync(join(tmpdir(), 'exact-sync-')), 'server.db');
  const withCounter = async (path: string) => {
    const c = open(path);
    await c.exec('CREATE TABLE IF NOT EXISTS counter (n INTEGER); INSERT INTO counter SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM counter);');
    return c;
  };

  test(`${name}: a cold database gets the tables, and a warm one keeps its rows`, async () => {
    const path = fresh();
    let c = await withCounter(path);
    assert.deepEqual(await route(c.db)([{ id: 'a', seq: 1 }]), [{ id: 'a', ok: true }]);
    c.close();

    c = await withCounter(path);
    const send = route(c.db);
    assert.deepEqual(await send([{ id: 'a', seq: 1 }, { id: 'b', seq: 2 }]), [{ id: 'a', ok: true }, { id: 'b', ok: true }]);
    assert.equal(await counter(c.db), 2);
    const row = await read(c.db, 'SELECT version FROM sync_schema');
    assert.equal(row!.version, 1);
    const applied = await read(c.db, "SELECT applied_at FROM sync_applied WHERE change_id = 'a'");
    assert.match(String(applied!.applied_at), /^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$/);
    c.close();
  });

  test(`${name}: migrate: false fails at startup until the printed SQL is applied`, async () => {
    const c = open(fresh());
    await assert.rejects(c.db.setup({ migrate: false }), /missing.*npx exact-sync migrations/);
    assert.equal((await read(c.db, "SELECT count(*) AS n FROM sqlite_master WHERE name LIKE 'sync_%'"))!.n, 0);

    await c.exec(execFileSync(process.execPath, ['src/cli.ts', 'migrations'], { encoding: 'utf8' }));
    await c.db.setup({ migrate: false });

    await c.exec('UPDATE sync_schema SET version = 0');
    await assert.rejects(c.db.setup({ migrate: false }), /schema version 0, older than 1.*npx exact-sync migrations/);
    c.close();
  });

  test(`${name}: concurrent requests with the same change and seq apply it once`, async () => {
    const c = await withCounter(fresh());
    const send = route(c.db);
    const results = await Promise.all([1, 2, 3].map(() => send([{ id: 'a', seq: 1 }])));
    assert.deepEqual(results, [1, 2, 3].map(() => [{ id: 'a', ok: true }]));
    assert.equal(await counter(c.db), 1);
    assert.equal(await lastSeq(c.db), 1);
    c.close();
  });

  test(`${name}: another install or user reusing a change ID applies its own change`, async () => {
    const c = await withCounter(fresh());
    const send = route(c.db);
    await send([{ id: 'a', seq: 1 }]);
    assert.deepEqual(await send([{ id: 'a', seq: 1 }], { clientId: 'c2' }), [{ id: 'a', ok: true }]);
    assert.deepEqual(await send([{ id: 'a', seq: 1 }], { user: 'u2' }), [{ id: 'a', ok: true }]);
    assert.equal(await counter(c.db), 3);
    c.close();
  });

  test(`${name}: a failed transaction rolls back and the next one runs`, async () => {
    const c = open(fresh());
    await c.db.setup({ migrate: true });
    await assert.rejects(
      c.db.transaction(async (tx) => {
        await tx.run("INSERT INTO sync_clients VALUES ('c1', 'u1', 5)");
        throw new Error('apply failed');
      }),
      /apply failed/,
    );
    assert.equal(await lastSeq(c.db), undefined);
    c.close();
  });

  test(`${name}: a nested transaction rejects, and the next one still runs`, async () => {
    const c = open(fresh());
    await c.db.setup({ migrate: true });
    await assert.rejects(
      c.db.transaction(() => c.db.transaction(async () => {})),
      /cannot be nested; use the tx you were given/,
    );
    assert.equal(await lastSeq(c.db), undefined);
    c.close();
  });

  test(`${name}: a failing rollback keeps the original error`, async () => {
    const c = open(fresh());
    await c.db.setup({ migrate: true });
    await assert.rejects(
      c.db.transaction(async (tx) => {
        await tx.run('COMMIT'); // leaves nothing to roll back, so ROLLBACK fails
        throw new Error('apply failed');
      }),
      /apply failed/,
    );
    assert.equal(await lastSeq(c.db), undefined);
    c.close();
  });

  test(`${name}: a refusal's outcome and last_seq survive a reopen`, async () => {
    const path = fresh();
    let c = await withCounter(path);
    assert.deepEqual(await route(c.db)([{ id: 'a', seq: 1, by: -1 }]), [{ id: 'a', ok: false, error: 'no negatives' }]);
    c.close();

    c = await withCounter(path);
    // The resend carries a payload that would now succeed; the stored refusal still stands.
    assert.deepEqual(await route(c.db)([{ id: 'a', seq: 1, by: 1 }, { id: 'b', seq: 2 }]), [
      { id: 'a', ok: false, error: 'no negatives' },
      { id: 'b', ok: true },
    ]);
    assert.equal(await counter(c.db), 1);
    assert.equal(await lastSeq(c.db), 2);
    c.close();
  });
}

test('migrations is idempotent and never lowers the schema version', () => {
  const db = new DatabaseSync(':memory:');
  db.exec(migrations);
  db.exec('UPDATE sync_schema SET version = 99');
  db.exec(migrations);
  assert.equal(Number(db.prepare('SELECT version FROM sync_schema').get()?.version), 99);
});

for (const [name, open] of Object.entries(clients)) {
  test(`${name}: a Date binds as Unix ms and an ArrayBuffer as a blob, as libSQL does`, async () => {
    const c = open(join(mkdtempSync(join(tmpdir(), 'exact-sync-')), 'server.db'));
    await c.exec('CREATE TABLE t (at INTEGER, b BLOB, f INTEGER)');
    await c.db.transaction((tx) => tx.run('INSERT INTO t VALUES (?, ?, ?)', [new Date(1_800_000_000_000), new Uint8Array([1, 2]).buffer, false]));
    const row = await read(c.db, 'SELECT at, hex(b) AS b, f FROM t');
    assert.deepEqual({ ...row }, { at: 1_800_000_000_000, b: '0102', f: 0 });
    c.close();
  });
}
