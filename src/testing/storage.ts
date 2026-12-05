// The storage shim (#4): Exact's `storage.sqlite` over node:sqlite files in `dir`, with the same
// Database shape (execute, query, transaction, close). INTEGER results come back as bigint, as in Exact.
import { mkdirSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'

type Params = SQLInputValue[]

export function nodeStorage(dir: string) {
  return {
    sqlite: {
      async open(path: string) {
        const file = join(dir, path.replace(/^app:\//, ''))
        mkdirSync(dirname(file), { recursive: true })
        const db = new DatabaseSync(file)
        const execute = async (sql: string, params: Params = []) => db.prepare(sql).run(...params)
        return {
          execute,
          async query(sql: string, params: Params = []) {
            const stmt = db.prepare(sql)
            stmt.setReadBigInts(true)
            stmt.setReturnArrays(true)
            return { columns: stmt.columns().map((c) => c.name), rows: stmt.all(...params).map((row) => Object.values(row)) }
          },
          async transaction(commands: { sql: string; params?: Params }[]) {
            db.exec('BEGIN')
            try {
              const out = commands.map(({ sql, params = [] }) => db.prepare(sql).run(...params))
              db.exec('COMMIT')
              return out
            } catch (error) {
              db.exec('ROLLBACK')
              throw error
            }
          },
          async close() {
            if (db.isOpen) db.close()
          },
        }
      },
    },
  }
}

export type Storage = ReturnType<typeof nodeStorage>
