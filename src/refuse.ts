// Shared (no server code), so `changes.ts` can import it on the phone too.
// A global brand, not plain instanceof: an app and its server may load two copies of exact-sync.
const BRAND: unique symbol = Symbol.for('exact-sync.refusal')
export class Refusal extends Error {
  override name = 'Refusal'
  constructor(reason: string) {
    super(reason)
    Object.defineProperty(this, BRAND, { value: true })
  }
  static [Symbol.hasInstance](e: unknown): boolean {
    return typeof e === 'object' && e !== null && BRAND in e && e[BRAND] === true
  }
}

/**
 * Refuse a change from a kind's `apply`: `throw refuse('item removed')`.
 * The change's writes roll back, the device gets `{ ok: false, error: 'item removed' }`
 * and drops the change, and a resend gets the same answer. Any other error thrown
 * from `apply` is a bug: the request fails with a 500 and the change waits (D12).
 */
export const refuse = (reason: string) => new Refusal(reason)
