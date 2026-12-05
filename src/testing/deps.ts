// The harness's only link to the rest of the library. Each line is the real module.
export type { ChangeDef, Query } from '../index.ts'
export { changesHandler } from '../server.ts'
export { sqlite } from '../server/sqlite.ts'
export { createSync, type SyncClient } from '../client.ts'
export { nodeStorage } from './storage.ts'
