import { expect, it } from "@effect/vitest"
import { Schema } from "effect"
import { avro, fromAvroSchema, toAvroSchema } from "../src/index.js"

it("imports Avro JSON schemas into Effect schemas", () => {
  const Imported = fromAvroSchema({
    type: "record",
    name: "Blob",
    fields: [
      { name: "id", type: "long" },
      { name: "payload", type: "bytes" },
      { name: "kind", type: { type: "enum", name: "Kind", symbols: ["A", "B"] } }
    ]
  })

  const BlobAvro = avro(Imported, { name: "Blob" })
  const encode = Schema.encodeSync(BlobAvro)
  const decode = Schema.decodeUnknownSync(BlobAvro)
  const value = { id: 1, payload: new Uint8Array([1, 2, 3]), kind: "A" }

  expect(decode(encode(value))).toEqual(value)
})

it("supports recursive Avro schemas imported to Effect", () => {
  const Tree = fromAvroSchema({
    type: "record",
    name: "Tree",
    fields: [
      { name: "value", type: "string" },
      { name: "children", type: { type: "array", items: "Tree" } }
    ]
  })
  const TreeAvro = avro(Tree)
  const encode = Schema.encodeSync(TreeAvro)
  const decode = Schema.decodeUnknownSync(TreeAvro)
  const value = { value: "root", children: [{ value: "leaf", children: [] }] }

  expect(decode(encode(value))).toEqual(value)
})

it("keeps same-named records in separate namespaces through the schema adapter", () => {
  const schema = {
    type: "record",
    name: "a.Root",
    fields: [
      { name: "first", type: { type: "record", name: "Item", fields: [{ name: "x", type: "int" }] } },
      { name: "other", type: { type: "record", name: "b.Item", fields: [{ name: "x", type: "string" }] } },
      { name: "again", type: "Item" }
    ]
  } as const
  const codec = avro(fromAvroSchema(schema))
  const value = { first: { x: 1 }, other: { x: "other" }, again: { x: 2 } }
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)(value))).toEqual(value)
})

it("preserves special record keys through imported codecs", () => {
  const schema = { type: "record", name: "Special", fields: [{ name: "__proto__", type: "string" }] } as const
  const codec = avro(fromAvroSchema(schema))
  const value = { ["__proto__"]: "data" }
  const result = Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)(value))
  expect(Object.getOwnPropertyDescriptor(result, "__proto__")).toMatchObject({ enumerable: true, value: "data" })
})

it("imports enum and fixed references in their defining namespaces", () => {
  const schema = {
    type: "record",
    name: "a.R",
    fields: [
      { name: "a", type: { type: "enum", name: "E", symbols: ["X"] } },
      { name: "b", type: "E" },
      { name: "c", type: { type: "fixed", name: "F", size: 1, aliases: ["Alias"] } },
      { name: "d", type: "Alias" },
      { name: "other", type: { type: "enum", name: "b.E", symbols: ["Y"] } },
      { name: "again", type: "a.E" }
    ]
  } as const
  const codec = avro(fromAvroSchema(schema))
  const value = { a: "X", b: "X", c: new Uint8Array([1]), d: new Uint8Array([2]), other: "Y", again: "X" }
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)(value))).toEqual(value)
})

it("preserves imported defaults, logical types and metadata when recompiling", () => {
  const schema = {
    type: "record",
    name: "R",
    doc: "record",
    fields: [
      { name: "x", type: "int", default: 42, aliases: ["oldX"], order: "descending" },
      { name: "date", type: { type: "int", logicalType: "date" } },
      { name: "kind", type: { type: "enum", name: "Kind", symbols: ["A", "B"], default: "A" } }
    ]
  } as const
  const imported = fromAvroSchema(schema)
  expect(toAvroSchema(imported)).toEqual(schema)
  expect(() => Schema.decodeUnknownSync(imported)({ date: 1, kind: "A" })).toThrow("x")
  const codec = avro(imported)
  const value = { x: 42, date: 1, kind: "B" }
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)(value))).toEqual(value)
  expect(toAvroSchema(fromAvroSchema({ type: "int", logicalType: "date" }))).toEqual({
    type: "int",
    logicalType: "date"
  })
  expect(toAvroSchema(Schema.Struct({ embedded: imported, again: imported }))).toMatchObject({
    fields: [{ type: schema }, { type: "R" }]
  })
})
