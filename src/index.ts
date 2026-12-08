// exact-sync: shared definitions, imported by both the app and the server. See README.md for the design.
import { checkRows } from './rows.ts'

/** The Standard Schema interface (https://standardschema.dev), copied so the package has no runtime dependencies. Zod, Valibot and ArkType implement it. */
export interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly '~standard': {
    readonly version: 1
    readonly vendor: string
    readonly validate: (value: unknown) => StandardSchemaV1.Result<Output> | Promise<StandardSchemaV1.Result<Output>>
    readonly types?: { readonly input: Input; readonly output: Output } | undefined
  }
}
export declare namespace StandardSchemaV1 {
  type Result<Output> = { readonly value: Output; readonly issues?: undefined } | { readonly issues: ReadonlyArray<Issue> }
  interface Issue {
    readonly message: string
    readonly path?: ReadonlyArray<PropertyKey | { readonly key: PropertyKey }> | undefined
  }
  type InferInput<S extends StandardSchemaV1> = NonNullable<S['~standard']['types']>['input']
  type InferOutput<S extends StandardSchemaV1> = NonNullable<S['~standard']['types']>['output']
}

/** A row from `get`: its columns by name, unchecked. */
export type Row = Record<string, unknown>
/** A value `run` and `get` bind to a `?`. As libSQL does, a boolean is stored as 1/0, a Date as Unix ms and an ArrayBuffer as a blob. */
export type SqlParam = null | string | number | bigint | boolean | Uint8Array | ArrayBuffer | Date

/** What a database adapter gives each transaction (D2): plain SQL, no schemas. */
export interface AdapterTx {
  run(sql: string, params?: SqlParam[]): Promise<void>
  get(sql: string, params?: SqlParam[]): Promise<Row | undefined>
}

/** The transaction `apply` runs in. Give `get` a Standard Schema to check the row and type it; a row that
 * doesn't match throws, so the request fails and the change waits (D12). */
export interface SyncTx extends AdapterTx {
  get(sql: string, params?: SqlParam[]): Promise<Row | undefined>
  get<S extends StandardSchemaV1>(sql: string, params: SqlParam[], schema: S): Promise<StandardSchemaV1.InferOutput<S> | undefined>
}

/** What the client hands a query's `fetch`: the server's base URL and the signed-in headers (D21, Q13). */
export interface FetchContext {
  url: string
  headers: Record<string, string>
  fetch: Fetch
}
/** The fetch the client uses: the platform's, or a fake in tests. `exactTimeout` is Exact's own deadline. */
export type Fetch = (url: string, init?: RequestInit & { exactTimeout?: number }) => Promise<Response>

/** A read: the app's own REST GET, named and typed once (D13). */
export interface Query<Params, Rows> {
  readonly name: string
  readonly params: StandardSchemaV1<unknown, Params>
  /** Checks every answer, and every saved answer the client reads back. */
  readonly rows: StandardSchemaV1<unknown, Rows>
  /** The answer as the server sent it, before `rows` checks it: what the client saves. */
  readonly read: (params: Params, ctx: FetchContext) => Promise<unknown>
  readonly fetch: (params: Params, ctx: FetchContext) => Promise<Rows>
}
/** Any query, as a list such as `queries` holds it. Its `fetch` takes `never`, so nothing can call it unchecked. */
export interface SomeQuery {
  readonly name: string
  readonly params: StandardSchemaV1
  readonly rows: StandardSchemaV1
  readonly read: (params: never, ctx: FetchContext) => Promise<unknown>
  readonly fetch: (params: never, ctx: FetchContext) => Promise<unknown>
}

/** The simple form (D21): a GET path, and a schema the answer must match. The client adds the URL and headers. */
export function defineQuery<S extends StandardSchemaV1, R extends StandardSchemaV1>(
  name: string,
  def: { params: S; get: (params: StandardSchemaV1.InferOutput<S>) => string; rows: R },
): Query<StandardSchemaV1.InferOutput<S>, StandardSchemaV1.InferOutput<R>>
/** The escape hatch: any read, written by the app. Its answer is still checked against `rows`. */
export function defineQuery<S extends StandardSchemaV1, R extends StandardSchemaV1>(
  name: string,
  def: { params: S; rows: R; fetch: (params: StandardSchemaV1.InferOutput<S>, ctx: FetchContext) => Promise<StandardSchemaV1.InferInput<R>> },
): Query<StandardSchemaV1.InferOutput<S>, StandardSchemaV1.InferOutput<R>>
export function defineQuery(
  name: string,
  def:
    | { params: StandardSchemaV1; get: (params: unknown) => string; rows: StandardSchemaV1 }
    | { params: StandardSchemaV1; rows: StandardSchemaV1; fetch: (params: unknown, ctx: FetchContext) => Promise<unknown> },
): SomeQuery {
  const { rows } = def
  const read = 'fetch' in def ? def.fetch : getter(name, def.get)
  const fetch = async (params: unknown, ctx: FetchContext) => checkRows(name, rows, await read(params, ctx))
  return { name, params: def.params, rows, read, fetch }
}

const getter = (name: string, get: (params: unknown) => string) => async (params: unknown, ctx?: FetchContext): Promise<unknown> => {
  if (!ctx) throw new Error(`query ${name}: call it through the sync client, which knows the server's URL`)
  // Trim and join, not new URL(path, base), which would drop a base path like /api.
  const res = await ctx.fetch(`${ctx.url.replace(/\/+$/, '')}/${get(params).replace(/^\/+/, '')}`, { headers: ctx.headers })
  if (!res.ok) throw Object.assign(new Error(`query ${name}: the server answered ${res.status}`), { status: res.status })
  return res.json().catch(() => {
    throw Object.assign(new Error(`query ${name}: the server answered ${res.status} but not JSON`), { status: res.status })
  })
}

/** One saved answer a change alters on screen now, and how. */
export interface Optimistic<Params, Rows> {
  readonly query: Query<Params, Rows>
  readonly params: Params
  readonly update: (rows: Rows) => Rows
}
/** Any optimistic entry, as `optimistic` returns a list of them. */
export interface SomeOptimistic {
  readonly query: SomeQuery
  readonly params: unknown
  update(rows: unknown): unknown
}

/** For `optimistic`: `params` and `rows` are typed from the query. */
export function on<Params, Rows>(query: Query<Params, Rows>, params: Params, update: (rows: Rows) => Rows): Optimistic<Params, Rows> {
  return { query, params, update }
}

export interface ApplyContext {
  user: string
  id: string
}

/** What a kind's constructor returns, ready for `sync.enqueue`. `kind` is the wire name, e.g. `stock.adjust@1`. */
export interface Change<Kind extends string = string, Payload = unknown> {
  readonly kind: Kind
  readonly payload: Payload
}

/** A kind of change, defined once and imported by the app and the server (D9). Call it to make a change. */
export interface ChangeDef<Kind extends string = string, Version extends number = number, S extends StandardSchemaV1 = StandardSchemaV1> {
  (payload: StandardSchemaV1.InferInput<S>): Change<`${Kind}@${Version}`, StandardSchemaV1.InferInput<S>>
  readonly kind: Kind
  readonly version: Version
  readonly payload: S
  // A function of the change, not an array of on(query, (c) => …): TypeScript can't infer `c` inside a nested call.
  readonly optimistic: (change: StandardSchemaV1.InferOutput<S>) => readonly SomeOptimistic[]
  readonly apply: (tx: SyncTx, change: StandardSchemaV1.InferOutput<S>, ctx: ApplyContext) => unknown
  /** `from[n]` upgrades a version n payload to version n + 1 (D14). */
  readonly from: { readonly [version: number]: Upgrade }
}

/** A `from` step. Its input is the old version's payload, not checked by a schema, so an untyped step gets
 * `unknown`; a step that declares its input's type is trusted with it (method syntax lets it fit). */
type Upgrade = { step(old: unknown): unknown }['step']

/** Any kind, as a list such as `kinds` holds it: the parts the library calls, with the payload unchecked by type. */
export interface KindDef {
  readonly kind: string
  readonly version: number
  readonly payload: StandardSchemaV1
  // Methods, so a kind's typed functions fit; the library calls them only with a payload its schema checked.
  optimistic(change: unknown): readonly SomeOptimistic[]
  apply(tx: SyncTx, change: unknown, ctx: ApplyContext): unknown
  readonly from: { readonly [version: number]: Upgrade }
}

export function defineChange<const Kind extends string, const Version extends number, S extends StandardSchemaV1>(
  kind: Kind,
  version: Version,
  def: {
    payload: S
    optimistic?: (change: StandardSchemaV1.InferOutput<S>) => readonly SomeOptimistic[]
    apply: (tx: SyncTx, change: StandardSchemaV1.InferOutput<S>, ctx: ApplyContext) => unknown
    from?: { [version: number]: Upgrade }
  },
): ChangeDef<Kind, Version, S> {
  const name: `${Kind}@${Version}` = `${kind}@${version}`
  if (!kind || kind.includes('@')) throw new Error(`defineChange: kind "${kind}" must be non-empty and can't contain "@"`)
  if (!Number.isInteger(version) || version < 1) throw new Error(`defineChange ${name}: version must be a whole number from 1`)
  const from = def.from ?? {}
  for (let v = 1; v < version; v++) {
    if (typeof from[v] !== 'function')
      throw new Error(`defineChange ${name}: from[${v}] is missing, so version ${v} changes can't be upgraded to ${version}. Add from: { ${v}: (v${v}) => v${v + 1} }.`)
  }
  const make = (payload: StandardSchemaV1.InferInput<S>) => ({ kind: name, payload })
  return Object.assign(make, { kind, version, payload: def.payload, optimistic: def.optimistic ?? (() => []), apply: def.apply, from })
}
export { refuse, Refusal } from './refuse.ts'
