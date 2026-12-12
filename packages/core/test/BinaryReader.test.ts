import { describe, expect, it } from "@effect/vitest"
import { decode, encode, parse } from "../src/index.js"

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

it("bounds zero-width collections, nesting and partial decoding work", () => {
  const schema = { type: "array", items: "null" } as const
  const bytes = new Uint8Array([...encode("long", 100000), 0])
  expect(() => decode(schema, bytes, { limits: { maxCollectionItems: 10 } })).toThrow("maxCollectionItems")
  expect(() => decode(schema, encode(schema, [null, null]), { limits: { maxValues: 2 } })).toThrow("maxValues")
  expect(() => decode(schema, encode(schema, [null]), { limits: { maxDepth: 1 } })).toThrow("maxDepth")
  expect(decode(schema, encode(schema, [null, null]))).toEqual([null, null])
  expect(() => decode("string", encode("string", "hello"), { limits: { maxBytes: 2 } })).toThrow("maxBytes")
  expect(() => decode("null", new Uint8Array(), { limits: { maxValues: NaN } })).toThrow("Invalid decode limit")
  expect(() => decode({ type: "array", items: "int" }, new Uint8Array([1, 0, 2, 0]))).toThrow("block size mismatch")
})

it("rejects invalid fixed sizes and partial-decode offsets before reading", () => {
  for (const size of [-1, 0.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    expect(() => parse({ type: "fixed", name: "F", size })).toThrow("Invalid Avro fixed size")
  }
  const type = parse("boolean")
  for (const offset of [-1, 0.5, NaN, Infinity, 2]) {
    expect(() => type.decodePartial(new Uint8Array([1]), offset)).toThrow("Invalid Avro decode offset")
  }
  expect(parse({ type: "fixed", name: "Empty", size: 0 }).decodePartial(new Uint8Array())).toEqual({
    value: new Uint8Array(),
    offset: 0
  })
  expect(parse("null").decodePartial(new Uint8Array([1]), 1)).toEqual({ value: null, offset: 1 })
})

it("rejects malformed variable-length integers and invalid discriminants", () => {
  expect(() => decode("long", new Uint8Array(10).fill(128))).toThrow("variable-length integer")
  expect(() => decode("long", Uint8Array.of(128))).toThrow("Truncated")
  expect(() => decode("bytes", Uint8Array.of(1))).toThrow("negative bytes length")
  expect(() => decode(["null", "boolean"], Uint8Array.of(4))).toThrow("Invalid union branch index")
  expect(() => decode({ type: "enum", name: "Only", symbols: ["A"] }, Uint8Array.of(1))).toThrow("Invalid enum index")
})
