import type { StandardSchemaV1 } from './index.ts'

export async function checkRows<Rows>(name: string, rows: StandardSchemaV1<unknown, Rows>, answer: unknown): Promise<Rows> {
  const checked = await rows['~standard'].validate(answer)
  if (checked.issues) throw new Error(`query ${name}: the server's answer doesn't match rows: ${checked.issues[0]?.message ?? 'invalid'}`)
  return checked.value
}
