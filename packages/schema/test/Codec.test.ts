import { expect, it } from "@effect/vitest"
import { Schema } from "effect"
import { avro, Bytes, Long } from "../src/index.js"

class User extends Schema.Class<User>("User")({
  id: Long,
  name: Schema.String,
  email: Schema.String
}) {}

class Post extends Schema.TaggedClass<Post>()("Post", {
  id: Long,
  author: User,
  tags: Schema.Array(Schema.String),
  metadata: Schema.Record(Schema.String, Schema.String)
}) {}

it("round-trips Effect classes through Avro binary", () => {
  const PostAvro = avro(Post)
  const encode = Schema.encodeSync(PostAvro)
  const decode = Schema.decodeUnknownSync(PostAvro)
  const post = new Post({
    id: 1,
    author: new User({ id: 2, name: "Ada", email: "ada@example.com" }),
    tags: ["effect", "avro"],
    metadata: { source: "test" }
  })

  const buffer = encode(post)
  const decoded = decode(buffer)

  expect(decoded).toBeInstanceOf(Post)
  expect(decoded.author).toBeInstanceOf(User)
  expect(decoded).toEqual(post)
})

it("round-trips tagged unions through native Avro unions", () => {
  class Deleted extends Schema.TaggedClass<Deleted>()("Deleted", {
    id: Long
  }) {}
  const Event = Schema.Union([Post, Deleted])
  const EventAvro = avro(Event)
  const encode = Schema.encodeSync(EventAvro)
  const decode = Schema.decodeUnknownSync(EventAvro)
  const deleted = new Deleted({ id: 42 })

  expect(encode(deleted)).toEqual(Uint8Array.of(2, 84))
  const decoded = decode(Uint8Array.of(2, 84))
  expect(decoded).toBeInstanceOf(Deleted)
  expect(decoded).toEqual(deleted)
})

it("encodes bytes from Uint8Array-compatible values", () => {
  const Payload = Schema.Struct({
    data: Bytes
  }).annotate({ identifier: "Payload" })
  const PayloadAvro = avro(Payload)
  const encode = Schema.encodeSync(PayloadAvro)
  const decode = Schema.decodeUnknownSync(PayloadAvro)
  const value = { data: new Uint8Array([1, 2, 3]) }

  expect(encode(value)).toEqual(Uint8Array.of(6, 1, 2, 3))
  expect(decode(encode(value))).toEqual(value)
})

it("exposes decode budget overrides through the schema codec", () => {
  const source = Schema.Array(Schema.String)
  const limited = avro(source, { limits: { maxValues: 2 } })
  const expanded = avro(source, { limits: { maxValues: 3 } })
  const bytes = Schema.encodeSync(expanded)(["a", "b"])
  expect(() => Schema.decodeUnknownSync(limited)(bytes)).toThrow("maxValues")
  expect(Schema.decodeUnknownSync(expanded)(bytes)).toEqual(["a", "b"])
})

it("runs transformations in both directions inside competing branches", () => {
  const codec = avro(Schema.Union([
    Schema.TaggedStruct("Text", { value: Schema.String }),
    Schema.TaggedStruct("Count", { value: Schema.NumberFromString })
  ]))
  const bytes = Uint8Array.of(2, 4, 52, 50)
  expect(Schema.encodeSync(codec)({ _tag: "Count", value: 42 })).toEqual(bytes)
  expect(Schema.decodeSync(codec)(bytes)).toEqual({ _tag: "Count", value: 42 })
})

it("uses the supplied wire type and reports binary failures as schema errors", () => {
  const codec = avro(Schema.Number, { avroSchema: "int" })
  expect(Schema.encodeSync(codec)(42)).toEqual(Uint8Array.of(84))
  expect(() => Schema.encodeSync(codec)(1.5)).toThrow("Unable to encode Avro buffer")
  expect(() => Schema.decodeSync(codec)(Uint8Array.of(128))).toThrow("Unable to decode Avro buffer")
})
