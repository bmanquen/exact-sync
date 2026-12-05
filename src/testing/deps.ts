// The harness's only link to the rest of the library. Swap each line for the real module as #1–#5 land.
export { defineChange, defineQuery, on, type ChangeDef, type Query } from '../index.ts'
export { changesHandler } from '../server.ts'
export { sqlite } from '../server/sqlite.ts'
export { createSync, type SyncClient } from './stubs/client.ts'
export { nodeStorage } from './stubs/storage.ts'
