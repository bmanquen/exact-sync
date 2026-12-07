import type { KindDef } from './index.ts'

export function upgrade(byName: Map<string, KindDef>, kind: string, payload: unknown): { def: KindDef; value: unknown } | undefined {
  const at = kind.lastIndexOf('@')
  const def = byName.get(kind.slice(0, at))
  const version = Number(kind.slice(at + 1))
  if (at < 0 || !def || !Number.isInteger(version) || version < 1 || version > def.version) return undefined
  let value = payload
  for (let v = version; v < def.version; v++) {
    const step = def.from?.[v]
    if (!step) throw new Error(`${def.kind}: no \`from\` step for version ${v}`)
    value = step(value)
  }
  return { def, value }
}

export const newestByKind = (kinds: readonly KindDef[]) => new Map([...kinds].sort((a, b) => a.version - b.version).map((def) => [def.kind, def]))
