import * as Avro from "@effect-avro/core"
import { Schema } from "effect"
import { invalidRegistryFrame, schemaRegistryError } from "./errors.js"

export const ConfluentFrame = Schema.Struct({
  schemaId: Schema.Number,
  payload: Schema.Uint8Array
})
export type ConfluentFrame = typeof ConfluentFrame.Type

export const SubjectNameStrategy = Schema.Literals([
  "TopicNameStrategy",
  "RecordNameStrategy",
  "TopicRecordNameStrategy"
])
export type SubjectNameStrategy = typeof SubjectNameStrategy.Type

export const SubjectNameInput = Schema.Struct({
  topic: Schema.String,
  isKey: Schema.optionalKey(Schema.Boolean),
  schema: Avro.AvroSchema
})
export type SubjectNameInput = typeof SubjectNameInput.Type

const magicByte = 0

/** Prefixes the payload with the magic byte and an unsigned big-endian schema ID. Throws InvalidRegistryFrame for invalid IDs. */
export const encodeConfluentFrame = (schemaId: number, payload: Uint8Array): Uint8Array => {
  if (!Number.isInteger(schemaId) || schemaId < 0 || schemaId > 0xffffffff) {
    throw invalidRegistryFrame(`Schema id must be an unsigned 32-bit integer, got ${schemaId}`)
  }
  const frame = new Uint8Array(5 + payload.length)
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength)
  view.setUint8(0, magicByte)
  view.setUint32(1, schemaId, false)
  frame.set(payload, 5)
  return frame
}

/** Validates the frame header and returns a payload view into the input. Throws InvalidRegistryFrame on malformed headers. */
export const decodeConfluentFrame = (input: Uint8Array): ConfluentFrame => {
  const buffer = input
  if (buffer.length < 5) {
    throw invalidRegistryFrame(`Confluent frame must contain at least 5 bytes, got ${buffer.length}`)
  }
  const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
  const magic = view.getUint8(0)
  if (magic !== magicByte) {
    throw invalidRegistryFrame(`Invalid Confluent magic byte ${magic}`)
  }
  return {
    schemaId: view.getUint32(1, false),
    payload: buffer.subarray(5)
  }
}

/** Derives the registry subject from a topic, a named schema or both. */
export const subjectName = (strategy: SubjectNameStrategy, input: SubjectNameInput): string => {
  switch (strategy) {
    case "TopicNameStrategy":
      return `${input.topic}-${input.isKey === true ? "key" : "value"}`
    case "RecordNameStrategy":
      return schemaFullName(input.schema)
    case "TopicRecordNameStrategy":
      return `${input.topic}-${schemaFullName(input.schema)}`
  }
}

const schemaFullName = (schema: Avro.AvroSchema): string => {
  const named = findNamedSchema(schema)
  if (named === undefined) {
    throw schemaRegistryError("Record-based subject name strategies require a named Avro schema")
  }
  return named.namespace === undefined || named.name.includes(".") ? named.name : `${named.namespace}.${named.name}`
}

const findNamedSchema = (schema: Avro.AvroSchema): Avro.AvroNamedSchema | undefined => {
  if (typeof schema === "string") {
    return undefined
  }
  if (Array.isArray(schema)) {
    for (const member of schema) {
      const named = findNamedSchema(member)
      if (named !== undefined) {
        return named
      }
    }
    return undefined
  }
  const objectSchema = schema as Exclude<Avro.AvroSchema, string | Avro.AvroUnionSchema>
  if (
    objectSchema.type === "record" ||
    objectSchema.type === "error" ||
    objectSchema.type === "enum" ||
    objectSchema.type === "fixed"
  ) {
    return objectSchema as Avro.AvroNamedSchema
  }
  return typeof objectSchema.type === "string" ? undefined : findNamedSchema(objectSchema.type)
}
