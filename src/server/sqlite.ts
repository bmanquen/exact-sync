// exact-sync/server/sqlite: the SyncDb adapter (PRD D2) for node:sqlite and @libsql/client, and the
// library's own server tables (D15, D20).

import type { SyncTx } from '../index.ts';
import type { SyncDb } from '../server.ts';
import { AsyncLocalStorage } from 'node:async_hooks';

// Structural types, so neither client is a dependency of this package.
interface NodeSqlite {
  exec(sql: string): void;
  prepare(sql: string): { run(...params: any[]): unknown; get(...params: any[]): unknown };
}
interface Libsql {
  transaction(mode: 'write'): Promise<{
    execute(stmt: { sql: string; args: any[] }): Promise<{ rows: unknown[] }>;
    commit(): Promise<void>;
    rollback(): Promise<void>;
    close(): void;
  }>;
}

export const SCHEMA_VERSION = 1;

/** The SQL `npx exact-sync migrations` prints. Safe to run again. */
export const migrations = `CREATE TABLE IF NOT EXISTS sync_applied (
  change_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  client_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  ok INTEGER NOT NULL,
  error TEXT,
  applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (change_id, client_id, user_id)
);
CREATE TABLE IF NOT EXISTS sync_clients (
  client_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  last_seq INTEGER NOT NULL,
  PRIMARY KEY (client_id, user_id)
);
CREATE TABLE IF NOT EXISTS sync_schema (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  version INTEGER NOT NULL
);
INSERT INTO sync_schema (id, version) VALUES (1, ${SCHEMA_VERSION})
  ON CONFLICT (id) DO UPDATE SET version = excluded.version WHERE version < excluded.version;
`;

/**
 * Wraps a node:sqlite `DatabaseSync` or a libSQL `Client`. Transactions run one at a time per adapter,
 * since SQLite has one writer. For several processes on one file, give the client a busy timeout.
 * libSQL `intMode` must be 'number' (the default) or 'bigint'; 'string' is not supported.
 */
export function sqlite(client: NodeSqlite | Libsql): SyncDb {
  const begin = 'prepare' in client ? nodeTransaction(client) : libsqlTransaction(client);
  let queue: Promise<unknown> = Promise.resolve();
  // Marks code running inside one of this adapter's transactions; a flag would also reject concurrent requests.
  // Work started inside `fn` that outlives it, such as a timer, also counts as nested.
  const inside = new AsyncLocalStorage<true>();
  const transaction = <T>(fn: (tx: SyncTx) => Promise<T>): Promise<T> => {
    // It would wait on the queue behind its own parent forever.
    if (inside.getStore()) return Promise.reject(new Error('exact-sync: db.transaction cannot be nested; use the tx you were given'));
    const result = queue.then(() => begin((tx) => inside.run(true, () => fn(tx))));
    queue = result.catch(() => {});
    return result;
  };
  return {
    transaction,
    async setup({ migrate }) {
      if (migrate) {
        await transaction(async (tx) => {
          for (const sql of migrations.split(';\n').filter((s) => s.trim())) await tx.run(sql);
        });
      }
      const row = await transaction(async (tx) => {
        const tables = await tx.get<{ n: number }>(
          "SELECT count(*) AS n FROM sqlite_master WHERE type = 'table' AND name IN ('sync_applied', 'sync_clients', 'sync_schema')",
        );
        if (tables?.n !== 3) return undefined;
        return tx.get<{ version: number }>('SELECT version FROM sync_schema WHERE id = 1');
      });
      if (!row || row.version < SCHEMA_VERSION) {
        throw new Error(
          `exact-sync: the sync tables are ${row ? `at schema version ${row.version}, older than ${SCHEMA_VERSION}` : 'missing'}. ` +
            'Run `npx exact-sync migrations` and apply its SQL, or remove `migrate: false`.',
        );
      }
    },
  };
}

function nodeTransaction(db: NodeSqlite) {
  // node:sqlite rejects booleans; libSQL stores them as 1/0, so match it.
  const args = (params: unknown[] = []) => params.map((p) => (typeof p === 'boolean' ? Number(p) : p));
  const tx: SyncTx = {
    async run(sql, params) {
      db.prepare(sql).run(...args(params));
    },
    async get(sql, params) {
      // oxlint-disable-next-line typescript/consistent-type-assertions -- SyncTx.get<T> hands the untyped row to the caller as the T it asked for
      return numbers(db.prepare(sql).get(...args(params))) as any;
    },
  };
  return async <T>(fn: (tx: SyncTx) => Promise<T>): Promise<T> => {
    db.exec('BEGIN IMMEDIATE');
    try {
      const result = await fn(tx);
      db.exec('COMMIT');
      return result;
    } catch (e) {
      try {
        db.exec('ROLLBACK');
      } catch {} // keep the original error
      throw e;
    }
  };
}

function libsqlTransaction(client: Libsql) {
  return async <T>(fn: (tx: SyncTx) => Promise<T>): Promise<T> => {
    const t = await client.transaction('write');
    try {
      const result = await fn({
        async run(sql, params = []) {
          await t.execute({ sql, args: params });
        },
        async get(sql, params = []) {
          // oxlint-disable-next-line typescript/consistent-type-assertions -- SyncTx.get<T> hands the untyped row to the caller as the T it asked for
          return numbers((await t.execute({ sql, args: params })).rows[0]) as any;
        },
      });
      await t.commit();
      return result;
    } catch (e) {
      await t.rollback().catch(() => {}); // keep the original error
      throw e;
    } finally {
      t.close();
    }
  };
}

// With node:sqlite `readBigInts` or libSQL `intMode: 'bigint'`, integers come back as bigints; the library's
// code compares and adds numbers, so return them as numbers. Integers too big for a number stay bigints.
function numbers(row: unknown) {
  if (!row) return undefined;
  const number = (v: unknown) => (typeof v === 'bigint' && Number.isSafeInteger(Number(v)) ? Number(v) : v);
  return Object.fromEntries(Object.entries(row).map(([k, v]) => [k, number(v)]));
}
