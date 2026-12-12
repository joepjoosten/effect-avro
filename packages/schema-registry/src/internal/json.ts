export const stableStringify = (value: unknown): string => JSON.stringify(sortJson(value))

const sortJson = (value: unknown): unknown => {
  if (Array.isArray(value)) {
    return value.map(sortJson)
  }
  if (value !== null && typeof value === "object") {
    const out: Record<string, unknown> = {}
    for (const key of Object.keys(value).sort()) {
      setOwn(out, key, sortJson((value as Record<string, unknown>)[key]))
    }
    return out
  }
  return value
}

const setOwn = <A>(object: Record<string, A>, key: string, value: A): void => {
  Object.defineProperty(object, key, { value, enumerable: true, writable: true, configurable: true })
}
