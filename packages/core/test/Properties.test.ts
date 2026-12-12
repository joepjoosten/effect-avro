import { expect, it } from "@effect/vitest"
import * as fc from "fast-check"
import { AvroError, type AvroSchema, parse } from "../src/index.js"

type Sample = { schema: AvroSchema; value: unknown }
const integer = fc.oneof(fc.integer(), fc.constantFrom(-2147483648, -64, 63, 64, 2147483647))
const text = fc.string({ unit: "grapheme", maxLength: 20 })

// Build the value and schema together so shrinking preserves a valid datum.
const sample: fc.Arbitrary<Sample> = fc.tuple(
  fc.oneof(
    integer.map((value) => ({ schema: "int", value })),
    fc.maxSafeInteger().map((value) => ({ schema: "long", value })),
    fc.uint8Array().map((value) => ({ schema: "bytes", value })),
    text.map((value) => ({ schema: "string", value }))
  ),
  fc.array(fc.constantFrom("array", "map", "record"), { maxLength: 5 })
).map(([leaf, layers]) =>
  layers.reduce<Sample>(({ schema, value }, kind, index) => {
    const nullable: AvroSchema = ["null", schema]
    switch (kind) {
      case "array":
        return { schema: { type: kind, items: nullable }, value: [null, value] }
      case "map":
        return { schema: { type: kind, values: nullable }, value: { a: value, b: null } }
      case "record":
        return {
          schema: { type: kind, name: `R${index}`, fields: [{ name: "v", type: nullable }] },
          value: { v: value }
        }
    }
  }, leaf)
)

it("preserves generated data, respects offsets and rejects truncated prefixes", () => {
  fc.assert(
    fc.property(sample, fc.uint8Array({ maxLength: 8 }), ({ schema, value }, prefix) => {
      const type = parse(schema)
      const bytes = type.encode(value)
      const framed = Uint8Array.of(...prefix, ...bytes, 0)
      expect(type.isValid(value)).toBe(true)
      expect(type.decodePartial(framed, prefix.length)).toEqual({ value, offset: framed.length - 1 })
      expect(() => type.decode(bytes.subarray(0, -1))).toThrow(AvroError)
      expect(() => type.decode(framed.subarray(prefix.length))).toThrow(AvroError)
    }),
    { numRuns: 200 }
  )
})

it("preserves recursive records with generated values and branching", () => {
  type Tree = { id: number; children: Array<Tree> }
  const type = parse<Tree>({
    type: "record",
    name: "Tree",
    fields: [{ name: "id", type: "int" }, { name: "children", type: { type: "array", items: "Tree" } }]
  })
  const tree = (depth: number): fc.Arbitrary<Tree> =>
    fc.record({
      id: integer,
      children: depth === 0 ? fc.constant([]) : fc.array(tree(depth - 1), { maxLength: 3 })
    })
  fc.assert(fc.property(tree(4), (value) => {
    expect(type.decode(type.encode(value))).toEqual(value)
  }))
})
