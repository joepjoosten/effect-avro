import { describe, expect, it } from "@effect/vitest"
import { decode } from "../src/index.js"

describe("Avro binary reader", () => {
  it("counts array items across positive and sized blocks without charging maxValues twice", () => {
    const schema = { type: "array", items: "int" } as const
    for (const bytes of [[2, 2, 2, 4, 0], [1, 2, 2, 1, 2, 4, 0], [2, 2, 1, 2, 4, 0]]) {
      const input = new Uint8Array(bytes)
      expect(() => decode(schema, input, { limits: { maxCollectionItems: 1 } })).toThrow("maxCollectionItems")
      expect(decode(schema, input, { limits: { maxCollectionItems: 2, maxValues: 3 } })).toEqual([1, 2])
    }
  })

  it("counts map entries across sized and positive blocks", () => {
    const schema = { type: "map", values: "int" } as const
    const input = new Uint8Array([1, 6, 2, 97, 2, 2, 2, 98, 4, 0])
    expect(() => decode(schema, input, { limits: { maxCollectionItems: 1 } })).toThrow("maxCollectionItems")
    expect(decode(schema, input, { limits: { maxCollectionItems: 2 } })).toEqual({ a: 1, b: 2 })
  })

  it("tracks nested collections independently", () => {
    const schema = { type: "array", items: { type: "array", items: "int" } } as const
    const input = new Uint8Array([2, 2, 2, 0, 0])
    expect(decode(schema, input, { limits: { maxCollectionItems: 1 } })).toEqual([[1]])
  })

  it("accepts only zero and one as booleans", () => {
    expect(decode("boolean", new Uint8Array([0]))).toBe(false)
    expect(decode("boolean", new Uint8Array([1]))).toBe(true)
    expect(() => decode("boolean", new Uint8Array([2]))).toThrow("Invalid Avro boolean")
  })

  it("rejects malformed UTF-8 in strings and map keys and preserves a leading BOM", () => {
    expect(() => decode("string", new Uint8Array([2, 255]))).toThrow("Invalid UTF-8")
    const map = { type: "map", values: "null" } as const
    expect(() => decode(map, new Uint8Array([2, 2, 195, 0]))).toThrow("Invalid UTF-8")
    expect(decode("string", new Uint8Array([6, 239, 187, 191]))).toBe("\ufeff")
  })
})
