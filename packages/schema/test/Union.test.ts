import * as Avro from "@effect-avro/core"
import { expect, it } from "@effect/vitest"
import { Schema } from "effect"
import { avro, fromAvroSchema, Long } from "../src/index.js"

it("preserves identical tagged union branches, including nested arrays", () => {
  const Event = Schema.Union([
    Schema.TaggedStruct("A", { id: Long }),
    Schema.TaggedStruct("B", { id: Long })
  ])
  const first = { _tag: "B", id: 1 } as const
  const events = [first, { _tag: "A", id: 2 }] as const
  const single = avro(Event)
  const array = avro(Schema.Array(Event))
  expect(Schema.encodeSync(single)(first)).toEqual(Uint8Array.of(2, 2))
  expect(Schema.decodeSync(single)(Uint8Array.of(2, 2))).toEqual(first)
  expect(Schema.decodeSync(array)(Schema.encodeSync(array)(events))).toEqual(events)
})

it("normalizes missing optional fields through nested unions", () => {
  const Event = Schema.Union([
    Schema.TaggedStruct("Optional", { x: Schema.optionalKey(Schema.String) }),
    Schema.TaggedStruct("Other", { id: Long })
  ])
  const codec = avro(Schema.Struct({ events: Schema.Array(Event) }))
  const value = { events: [{ _tag: "Optional" as const }, { _tag: "Optional" as const, x: "ok" }] }
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)(value))).toEqual(value)
  const nullable = avro(Schema.Struct({ x: Schema.optionalKey(Schema.NullOr(Schema.String)) }))
  expect(Schema.decodeUnknownSync(nullable)(Schema.encodeSync(nullable)({ x: null }))).toEqual({ x: null })
  const optional = avro(Schema.Struct({ x: Schema.optional(Schema.String) }))
  expect(Schema.decodeUnknownSync(optional)(Schema.encodeSync(optional)({ x: undefined }))).toEqual({})
})

it("keeps all fields of overlapping native record unions", () => {
  const codec = avro(Schema.Union([Schema.Struct({ x: Long }), Schema.Struct({ x: Long, y: Long })]))
  const bytes = Uint8Array.of(2, 2, 4)
  const value = { x: 1, y: 2 }
  expect(Schema.decodeUnknownSync(codec)(bytes)).toEqual(value)
  expect(Schema.encodeSync(codec)(value)).toEqual(bytes)
})

it("keeps the wider record in nested unions even when the first record accepts its common fields", () => {
  const schema = {
    type: "array",
    items: {
      type: "map",
      values: [
        { type: "record", name: "Small", fields: [{ name: "x", type: "int" }] },
        { type: "record", name: "Large", fields: [{ name: "x", type: "int" }, { name: "y", type: "int" }] }
      ]
    }
  } as const
  const codec = avro(fromAvroSchema(schema))
  const value = [{ a: { x: 1 }, b: { x: 2, y: 3 } }]
  const bytes = Uint8Array.of(2, 4, 2, 97, 0, 2, 2, 98, 2, 4, 6, 0, 0)
  expect(Schema.decodeUnknownSync(codec)(bytes)).toEqual(value)
  expect(Schema.encodeSync(codec)(value)).toEqual(bytes)
})

it("applies optional metadata only from the branch selected on the wire", () => {
  const schema = [
    { type: "record", name: "Required", fields: [{ name: "x", type: ["null", "string"] }] },
    {
      type: "record",
      name: "Optional",
      fields: [
        { name: "x", type: ["null", "string"], default: null, "x-effect-optional": true }
      ]
    }
  ] as const
  const codec = avro(fromAvroSchema(schema))
  expect(Avro.parse(schema).fromBuffer(Uint8Array.of(2, 0))).toEqual({ x: null })
  expect(Schema.decodeUnknownSync(codec)(Uint8Array.of(0, 0))).toEqual({ x: null })
  expect(Schema.decodeUnknownSync(codec)(Uint8Array.of(2, 0))).toEqual({})
  expect(Schema.encodeSync(codec)({})).toEqual(Uint8Array.of(2, 0))
})
