// exact-sync: shared definitions, imported by both the app and the server. See README.md for the design.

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

/** A server transaction from the database adapter (D2). `apply` runs inside one. */
export interface SyncTx {
  run(sql: string, params?: unknown[]): Promise<void>
  get<T>(sql: string, params?: unknown[]): Promise<T | undefined>
}

/** What the client hands a query's `fetch`: the server's base URL and the signed-in headers (D21, Q13). */
export interface FetchContext {
  url: string
  headers: Record<string, string>
  fetch: typeof globalThis.fetch
}

/** A read: the app's own REST GET, named and typed once (D13). */
export interface Query<Params = any, Rows = any> {
  readonly name: string
  readonly params: StandardSchemaV1<unknown, Params>
  readonly fetch: (params: Params, ctx: FetchContext) => Promise<Rows>
}

/** The simple form (D21): a GET path, and a schema the answer must match. The client adds the URL and headers. */
export function defineQuery<S extends StandardSchemaV1, R extends StandardSchemaV1>(
  name: string,
  def: { params: S; get: (params: StandardSchemaV1.InferOutput<S>) => string; rows: R },
): Query<StandardSchemaV1.InferOutput<S>, StandardSchemaV1.InferOutput<R>>
/** The escape hatch: any read, written by the app. */
export function defineQuery<S extends StandardSchemaV1, Rows>(
  name: string,
  def: { params: S; fetch: (params: StandardSchemaV1.InferOutput<S>, ctx?: FetchContext) => Promise<Rows> },
): Query<StandardSchemaV1.InferOutput<S>, Rows>
export function defineQuery(name: string, def: any): Query {
  if (def.fetch) return { name, params: def.params, fetch: def.fetch }
  const fetch = async (params: unknown, ctx?: FetchContext) => {
    if (!ctx) throw new Error(`query ${name}: call it through the sync client, which knows the server's URL`)
    // Trim and join, not new URL(path, base), which would drop a base path like /api.
    const res = await ctx.fetch(`${ctx.url.replace(/\/+$/, '')}/${def.get(params).replace(/^\/+/, '')}`, { headers: ctx.headers })
    if (!res.ok) throw Object.assign(new Error(`query ${name}: the server answered ${res.status}`), { status: res.status })
    const body = await res.json().catch(() => {
      throw Object.assign(new Error(`query ${name}: the server answered ${res.status} but not JSON`), { status: res.status })
    })
    const checked = await def.rows['~standard'].validate(body)
    if (checked.issues) throw new Error(`query ${name}: the server's answer doesn't match rows: ${checked.issues[0]?.message ?? 'invalid'}`)
    return checked.value
  }
  return { name, params: def.params, fetch }
}

/** One saved answer a change alters on screen now, and how. */
export interface Optimistic<Params = any, Rows = any> {
  readonly query: Query<Params, Rows>
  readonly params: Params
  readonly update: (rows: Rows) => Rows
}

/** For `optimistic`: `params` and `rows` are typed from the query. */
export function on<Params, Rows>(query: Query<Params, Rows>, params: Params, update: (rows: Rows) => Rows): Optimistic<Params, Rows> {
  return { query, params, update }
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
  readonly optimistic: (change: StandardSchemaV1.InferOutput<S>) => readonly Optimistic[]
  readonly apply: (tx: SyncTx, change: StandardSchemaV1.InferOutput<S>, ctx: { user: string }) => unknown
  /** `from[n]` upgrades a version n payload to version n + 1 (D14). */
  readonly from: { readonly [version: number]: (old: any) => unknown }
}

export function defineChange<const Kind extends string, const Version extends number, S extends StandardSchemaV1>(
  kind: Kind,
  version: Version,
  def: {
    payload: S
    optimistic?: (change: StandardSchemaV1.InferOutput<S>) => readonly Optimistic[]
    apply: (tx: SyncTx, change: StandardSchemaV1.InferOutput<S>, ctx: { user: string }) => unknown
    from?: { [version: number]: (old: any) => unknown }
  },
): ChangeDef<Kind, Version, S> {
  const name = `${kind}@${version}` as const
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
