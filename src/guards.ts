/** For values the library doesn't control (request bodies, server answers, thrown errors): read their fields as unknown. */
export const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null
