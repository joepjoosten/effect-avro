import { expect, it } from "@effect/vitest"
import { Schema } from "effect"
import { avro, fromAvroSchema } from "../src/index.js"

it("reads and writes Apache Avro union fixtures with overlapping field names", () => {
  const schema = [
    { type: "record", name: "A", fields: [{ name: "x", type: "int" }] },
    { type: "record", name: "B", fields: [{ name: "x", type: "string" }, { name: "y", type: "string" }] }
  ] as const
  const codec = avro(fromAvroSchema(schema))
  // Generated with Apache Avro Python 1.12.2 using DatumWriter(schema).write(value, BinaryEncoder(buffer)).
  const fixtures = [
    { value: { x: -65 }, bytes: [0, 129, 1] },
    { value: { x: "hello", y: "世界" }, bytes: [2, 10, 104, 101, 108, 108, 111, 12, 228, 184, 150, 231, 149, 140] }
  ]
  for (const { bytes, value } of fixtures) {
    expect(Schema.decodeUnknownSync(codec)(new Uint8Array(bytes))).toEqual(value)
    expect([...Schema.encodeSync(codec)(value)]).toEqual(bytes)
  }
})
