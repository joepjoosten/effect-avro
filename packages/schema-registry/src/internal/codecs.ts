import * as Avro from "@effect-avro/core"
import { Effect, Schema } from "effect"
import {
  codecCaches,
  type RegisteredSchema,
  SchemaReference,
  SchemaRegistry,
  type SchemaRegistryClient
} from "./client.js"
import { registryOrAvroError, type SchemaRegistryClientError } from "./errors.js"
import { decodeConfluentFrame, encodeConfluentFrame } from "./framing.js"
import { resolveDefinitions } from "./references.js"

/** Writer schema, subject, datum and optional registration and codec settings. */
export const RegistryEncodeOptions = Schema.Struct({
  subject: Schema.String,
  schema: Avro.AvroSchema,
  schemaType: Schema.optionalKey(Schema.Literal("AVRO")),
  references: Schema.optionalKey(Schema.Array(SchemaReference)),
  value: Schema.Unknown,
  autoRegister: Schema.optionalKey(Schema.Boolean),
  parseOptions: Schema.optionalKey(Avro.ParseOptions)
})
export type RegistryEncodeOptions<A> = Omit<typeof RegistryEncodeOptions.Type, "value"> & {
  readonly value: A
}

/** Registers the writer schema by default, resolves references and encodes a Confluent frame. Set autoRegister to false for lookup only. */
export const encodeWithRegistry = <A>(
  client: SchemaRegistryClient,
  options: RegistryEncodeOptions<A>
): Effect.Effect<Uint8Array, SchemaRegistryClientError | Avro.AvroError> =>
  Effect.gen(function*() {
    const registered = yield* (options.autoRegister === false ? client.getId(options) : client.register(options))
    const codec = yield* getCodec(client, registered, options.schema, options.parseOptions)
    return yield* Effect.try({
      try: () =>
        encodeConfluentFrame(
          registered.id,
          codec === undefined ? rawBytes(options.value) : codec.encode(options.value)
        ),
      catch: registryOrAvroError
    })
  })

/** Encodes a Confluent frame using the SchemaRegistry service. */
export const encode = <A>(
  options: RegistryEncodeOptions<A>
): Effect.Effect<Uint8Array, SchemaRegistryClientError | Avro.AvroError, SchemaRegistry> =>
  SchemaRegistry.use((registry) => encodeWithRegistry(registry, options))

/** Looks up the writer schema by frame ID and decodes the payload with its referenced definitions. */
export const decodeWithRegistry = <A = unknown>(
  client: SchemaRegistryClient,
  input: Uint8Array,
  options?: Avro.ParseOptions
): Effect.Effect<A, SchemaRegistryClientError | Avro.AvroError> =>
  Effect.gen(function*() {
    const frame = yield* Effect.try({
      try: () => decodeConfluentFrame(input),
      catch: registryOrAvroError
    })
    const registered = yield* client.getById(frame.schemaId)
    const codec = yield* getCodec(client, registered, registered.schema, options)
    return yield* Effect.try({
      try: () => {
        if (codec !== undefined) return codec.decode(frame.payload) as A
        const budget = new Avro.DecodeBudget(options?.limits)
        budget.enter()
        budget.consumeBytes(frame.payload.byteLength)
        budget.leave()
        return frame.payload as A
      },
      catch: registryOrAvroError
    })
  })

/** Decodes a Confluent frame using the SchemaRegistry service. */
export const decode = <A = unknown>(
  input: Uint8Array,
  options?: Avro.ParseOptions
): Effect.Effect<A, SchemaRegistryClientError | Avro.AvroError, SchemaRegistry> =>
  SchemaRegistry.use((registry) => decodeWithRegistry<A>(registry, input, options))

// Only reuse the registered writer schema with default options. A registry can
// return a different schema, and caller-supplied definitions and limits can vary.
const getCodec = (
  client: SchemaRegistryClient,
  registered: RegisteredSchema,
  schema: Avro.AvroSchema,
  options?: Avro.ParseOptions
) => {
  const cache = options === undefined && schema === registered.schema ? codecCaches.get(client) : undefined
  const cached = cache?.get(registered)
  if (cached !== undefined) return Effect.succeed(cached)
  return Effect.gen(function*() {
    const definitions = registered.references.length === 0 ? [] : yield* resolveDefinitions(client, registered)
    return yield* Effect.try({
      try: () => {
        if (isBytesSchema(schema)) return undefined
        const codec = Avro.parse(schema, {
          ...options,
          definitions: [...(options?.definitions ?? []), ...definitions]
        })
        cache?.set(registered, codec)
        return codec
      },
      catch: registryOrAvroError
    })
  })
}

const isBytesSchema = (schema: Avro.AvroSchema): boolean =>
  typeof schema === "string" ? schema === "bytes" : !Array.isArray(schema) &&
    isBytesSchema((schema as Exclude<Avro.AvroSchema, string | Avro.AvroUnionSchema>).type)

const rawBytes = (value: unknown): Uint8Array => {
  if (!(value instanceof Uint8Array)) throw new Avro.AvroError({ message: "Expected Avro bytes to be Uint8Array" })
  return value
}
