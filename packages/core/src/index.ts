import { Effect, Schema } from "effect"
import { BinaryReader, BinaryWriter } from "./internal/binary.js"
import { DecodeBudget } from "./internal/budget.js"
import { compileSchema } from "./internal/compiler.js"
import { avroError } from "./internal/errors.js"
import type { AvroSchema, ParseOptions } from "./internal/schema.js"
import { matchesNode, readNode, writeNode } from "./internal/traversal.js"

export { DecodeBudget, DecodeLimits, defaultDecodeLimits } from "./internal/budget.js"
export { AvroError } from "./internal/errors.js"
export * from "./internal/schema.js"

/** Reusable codec for a single Avro schema. Full decodes reject trailing bytes. */
export interface Type<A = unknown> {
  readonly schema: AvroSchema
  readonly toUint8Array: (value: A) => Uint8Array
  readonly fromUint8Array: (buffer: Uint8Array) => A
  readonly toBuffer: (value: A) => Uint8Array
  readonly fromBuffer: (buffer: Uint8Array) => A
  /** Pass the same budget to accumulate usage across successive reads. */
  readonly decodePartial: (buffer: Uint8Array, offset?: number, budget?: DecodeBudget) => DecodeResult<A>
  readonly encode: (value: A) => Uint8Array
  readonly decode: (buffer: Uint8Array) => A
  readonly isValid: (value: unknown) => value is A
  readonly getSchema: () => string
}

/** A decoded value and the absolute byte offset immediately following it. */
export const DecodeResult = <A>(value: Schema.Schema<A>) =>
  Schema.Struct({
    value,
    offset: Schema.Number
  })

export type DecodeResult<A = unknown> = {
  readonly value: A
  readonly offset: number
}

/** Compile a reusable codec. Unknown references and invalid unions throw AvroError before traversal. */
export const parse = <A = unknown>(schema: AvroSchema, options: ParseOptions = {}): Type<A> => {
  const node = compileSchema(schema, options)

  const api: Type<A> = {
    schema,
    toUint8Array: (value) => {
      const writer = new BinaryWriter()
      writeNode(node, value, writer)
      return writer.toUint8Array()
    },
    fromUint8Array: (input) => {
      const reader = new BinaryReader(input, 0, options.restoreTags, new DecodeBudget(options.limits))
      const value = readNode(node, reader) as A
      if (!reader.done) {
        throw avroError(`Trailing Avro data at offset ${reader.offset}`)
      }
      return value
    },
    toBuffer(value) {
      return api.toUint8Array(value)
    },
    fromBuffer(input) {
      return api.fromUint8Array(input)
    },
    decodePartial: (input, offset = 0, budget = new DecodeBudget(options.limits)) => {
      const reader = new BinaryReader(input, offset, options.restoreTags, budget)
      return {
        value: readNode(node, reader) as A,
        offset: reader.offset
      }
    },
    encode(value) {
      return api.toBuffer(value)
    },
    decode(buffer) {
      return api.fromBuffer(buffer)
    },
    isValid: (value): value is A => matchesNode(node, value),
    getSchema: () => JSON.stringify(schema)
  }
  return api
}

/** Compile the schema and encode one datum as raw Avro bytes. */
export const encode = <A>(schema: AvroSchema, value: A, options?: ParseOptions): Uint8Array =>
  parse<A>(schema, options).toBuffer(value)

/** Compile the schema and decode exactly one datum, rejecting trailing bytes. */
export const decode = <A = unknown>(schema: AvroSchema, buffer: Uint8Array, options?: ParseOptions): A =>
  parse<A>(schema, options).fromBuffer(buffer)

/** Read one datum starting at offset and return the next absolute byte offset. */
export const decodePartial = <A = unknown>(
  schema: AvroSchema,
  buffer: Uint8Array,
  offset = 0,
  options?: ParseOptions
): DecodeResult<A> => parse<A>(schema, options).decodePartial(buffer, offset)

/** Encode one datum, reporting compilation and encoding failures as AvroError. */
export const encodeEffect = <A>(schema: AvroSchema, value: A, options?: ParseOptions) =>
  Effect.try({
    try: () => encode(schema, value, options),
    catch: (error) => avroError(`Unable to encode Avro value: ${message(error)}`, error)
  })

/** Decode one complete datum, reporting compilation and decoding failures as AvroError. */
export const decodeEffect = <A = unknown>(schema: AvroSchema, buffer: Uint8Array, options?: ParseOptions) =>
  Effect.try({
    try: () => decode<A>(schema, buffer, options),
    catch: (error) => avroError(`Unable to decode Avro value: ${message(error)}`, error)
  })

const message = (error: unknown): string => error instanceof Error ? error.message : String(error)
