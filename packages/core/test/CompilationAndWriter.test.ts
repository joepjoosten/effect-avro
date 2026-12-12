import { describe, expect, it } from "@effect/vitest"
import { parse } from "../src/index.js"

describe("reference linking", () => {
  it("rejects unknown roots, nested references and unused definitions at parse time", () => {
    const nested = { type: "map", values: { type: "array", items: { type: "Missing" } } } as const
    const options = { namespace: "app" }
    for (const schema of ["Missing", nested]) {
      expect(() => parse(schema, options)).toThrow("Unknown Avro type reference app.Missing")
    }
    expect(() => parse("int", { ...options, definitions: [nested] })).toThrow("Unknown Avro type reference app.Missing")
  })

  it("links earlier definitions to later aliases for traversal and union identity", () => {
    const later = { type: "enum", name: "app.Status", aliases: ["State"], symbols: ["Ready"] } as const
    const record = {
      type: "record",
      name: "app.Event",
      fields: [{ name: "state", type: { type: "State" } }]
    } as const
    const codec = parse("app.Event", { definitions: [record, later] })
    expect(codec.decode(codec.encode({ state: "Ready" }))).toEqual({ state: "Ready" })
    expect(() => parse("null", { definitions: [["app.State", "app.Status"], later] }))
      .toThrow("Duplicate Avro union branch app.Status")
  })
})

describe("binary writer", () => {
  it("preserves zigzag bytes across the signed 32-bit boundary", () => {
    const codec = parse("long")
    for (
      const [value, bytes] of [
        [-2147483649, [129, 128, 128, 128, 16]],
        [-2147483648, [255, 255, 255, 255, 15]],
        [2147483647, [254, 255, 255, 255, 15]],
        [2147483648, [128, 128, 128, 128, 16]]
      ] as const
    ) {
      expect([...codec.encode(value)]).toEqual(bytes)
    }
  })

  it("refreshes floating-point views after growth and returns independent exact-size buffers", () => {
    const codec = parse({
      type: "record",
      name: "Sample",
      fields: [
        { name: "start", type: "float" },
        { name: "payload", type: "bytes" },
        { name: "end", type: "double" }
      ]
    })
    const payload = new Uint8Array(1024).fill(42)
    const bytes = codec.encode({ start: 1.5, payload, end: Math.PI })
    payload.fill(0)
    expect(bytes.buffer.byteLength).toBe(bytes.length)
    expect(codec.decode(bytes)).toEqual({ start: 1.5, payload: new Uint8Array(1024).fill(42), end: Math.PI })
  })
})
