import { expect, it } from "@effect/vitest"
import { Schema } from "effect"
import {
  avro,
  AvroLogicalTypeAnnotationId,
  avroName,
  AvroPrecisionAnnotationId,
  Bytes,
  Fixed,
  Long,
  toAvroSchema
} from "../src/index.js"

it("omits a literal tag only when it can be restored from metadata", () => {
  const Post = Schema.TaggedStruct("Post", { id: Long }).pipe(avroName("Post"))
  expect(toAvroSchema(Post)).toMatchObject({
    name: "Post",
    fields: [{ name: "id", type: "long" }],
    "x-effect-tag": "Post"
  })
  expect(toAvroSchema(Post, { omitTags: false })).toMatchObject({
    fields: [{ name: "_tag", type: { type: "enum", symbols: ["Post"] } }, { name: "id", type: "long" }]
  })
  expect(toAvroSchema(Schema.Struct({ _tag: Schema.String }))).toMatchObject({
    fields: [{ name: "_tag", type: "string" }]
  })
})

it("compiles record, array and map fields under the enclosing namespace", () => {
  const source = Schema.Struct({
    author: Schema.Struct({ id: Long }),
    tags: Schema.Array(Schema.String),
    metadata: Schema.Record(Schema.String, Bytes)
  }).pipe(avroName("news.Post", "ignored"))
  expect(toAvroSchema(source)).toMatchObject({
    name: "Post",
    namespace: "news",
    type: "record",
    fields: [
      { name: "author", type: { name: "Root_author", namespace: "news", fields: [{ name: "id", type: "long" }] } },
      { name: "tags", type: { type: "array", items: "string" } },
      { name: "metadata", type: { type: "map", values: "bytes" } }
    ]
  })
})

it("interns enum/fixed definitions", () => {
  const E = Schema.Literals(["A", "B"]).annotate({ identifier: "E" })
  const schema = toAvroSchema(Schema.Struct({ first: E, second: E, a: Fixed("F", 2), b: Fixed("F", 2) }))
  expect(schema).toMatchObject({
    fields: [
      { type: { type: "enum", name: "E" } },
      { type: "E" },
      { type: { type: "fixed", name: "F" } },
      { type: "F" }
    ]
  })
  expect(() => toAvroSchema(Schema.Struct({ a: Fixed("F", 2), b: Fixed("F", 3) }))).toThrow("Conflicting Avro name")
})

it("generates distinct names from the full nested path", () => {
  const source = Schema.Struct({
    a: Schema.Struct({ item: Schema.Struct({ x: Schema.String }) }),
    b: Schema.Struct({ item: Schema.Struct({ y: Schema.String }) })
  })
  const codec = avro(source)
  expect(codec.avro).toMatchObject({
    fields: [
      { type: { fields: [{ type: { name: "Root_a_item" } }] } },
      { type: { fields: [{ type: { name: "Root_b_item" } }] } }
    ]
  })
  const value = { a: { item: { x: "x" } }, b: { item: { y: "y" } } }
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)(value))).toEqual(value)
})

it("rejects unsupported native bigint and numeric enum mappings at construction", () => {
  expect(() => avro(Schema.BigInt)).toThrow("BigInt schemas require an explicit encoding")
  expect(() => avro(Schema.Literal(1n))).toThrow("BigInt literals require an explicit encoding")
  expect(() => avro(Schema.Enum({ A: 0, B: 1 }))).toThrow("Numeric enums require an explicit encoding")
  const codec = avro(Schema.Enum({ A: "A", B: "B" }))
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)("B"))).toBe("B")
})

it("rejects distinct array and map alternatives instead of discarding values", () => {
  expect(() => avro(Schema.Union([Schema.Array(Schema.String), Schema.Array(Long)]))).toThrow(
    "Distinct array alternatives"
  )
  expect(() =>
    avro(Schema.Union([
      Schema.Record(Schema.String, Schema.String),
      Schema.Record(Schema.String, Long)
    ]))
  ).toThrow("Distinct map alternatives")
  const codec = avro(Schema.NullOr(Schema.Array(Long)))
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)([1]))).toEqual([1])
})

it("attaches logical attributes directly to fixed definitions", () => {
  const source = Fixed("Decimal", 4).annotate({
    [AvroLogicalTypeAnnotationId]: "decimal",
    [AvroPrecisionAnnotationId]: 4
  })
  expect(toAvroSchema(source)).toEqual({
    type: "fixed",
    name: "Decimal",
    size: 4,
    logicalType: "decimal",
    precision: 4
  })
  const codec = avro(source)
  const value = new Uint8Array([0, 0, 0, 1])
  expect(Schema.decodeUnknownSync(codec)(Schema.encodeSync(codec)(value))).toEqual(value)
})
