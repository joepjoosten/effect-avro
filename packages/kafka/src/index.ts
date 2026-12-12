import * as Avro from "@effect-avro/core"
import * as Registry from "@effect-avro/schema-registry"
import { Context, Effect, Layer, Schema } from "effect"

/** Kafka payloads and optional metadata used for decode errors. */
export const KafkaMessage = Schema.Struct({
  topic: Schema.String,
  partition: Schema.optionalKey(Schema.Number),
  offset: Schema.optionalKey(Schema.Union([Schema.String, Schema.Number])),
  key: Schema.optionalKey(Schema.NullOr(Schema.Uint8Array)),
  value: Schema.optionalKey(Schema.NullOr(Schema.Uint8Array)),
  headers: Schema.optionalKey(Schema.Record(
    Schema.String,
    Schema.Union([Schema.Uint8Array, Schema.String, Schema.Undefined])
  ))
})
export type KafkaMessage = typeof KafkaMessage.Type

export type KafkaPayloadLocation = "key" | "value"

/** Message decode or subject resolution failure with available context and cause. */
export class KafkaAvroError extends Schema.TaggedError<KafkaAvroError>()("KafkaAvroError", {
  message: Schema.String,
  topic: Schema.optional(Schema.String),
  partition: Schema.optional(Schema.Number),
  offset: Schema.optional(Schema.Union([Schema.String, Schema.Number])),
  location: Schema.optional(Schema.Literals(["key", "value"])),
  cause: Schema.optional(Schema.Defect())
}) {}

export const KafkaErrorContext = Schema.Struct({
  topic: Schema.optionalKey(Schema.String),
  partition: Schema.optionalKey(Schema.Number),
  offset: Schema.optionalKey(Schema.Union([Schema.String, Schema.Number])),
  location: Schema.optionalKey(Schema.Literals(["key", "value"])),
  cause: Schema.optionalKey(Schema.Defect())
})
export type KafkaErrorContext = typeof KafkaErrorContext.Type

export const AvroSerializerOptions = Schema.Struct({
  parseOptions: Schema.optionalKey(Avro.ParseOptions)
})
export type AvroSerializerOptions = typeof AvroSerializerOptions.Type

/** Encode a raw Avro datum synchronously without a registry frame. Encoding errors throw. */
export const avroSerializer = <A>(
  schema: Avro.AvroSchema,
  options: AvroSerializerOptions = {}
) =>
(value: A): Uint8Array => Avro.encode(schema, value, options.parseOptions)

/** Decode a raw Avro datum synchronously. The caller supplies the expected result type. */
export const avroDeserializer = <A = unknown>(
  schema: Avro.AvroSchema,
  options: AvroSerializerOptions = {}
) =>
(payload: Uint8Array): A => Avro.decode<A>(schema, payload, options.parseOptions)

/** An explicit subject takes precedence over topic-based subject naming. */
export const RegistrySerializerOptions = Schema.Struct({
  schema: Avro.AvroSchema,
  schemaType: Schema.optionalKey(Schema.Literal("AVRO")),
  references: Schema.optionalKey(Schema.Array(Registry.SchemaReference)),
  subject: Schema.optionalKey(Schema.String),
  topic: Schema.optionalKey(Schema.String),
  isKey: Schema.optionalKey(Schema.Boolean),
  subjectNameStrategy: Schema.optionalKey(Registry.SubjectNameStrategy),
  autoRegister: Schema.optionalKey(Schema.Boolean),
  parseOptions: Schema.optionalKey(Avro.ParseOptions)
})
export type RegistrySerializerOptions = typeof RegistrySerializerOptions.Type

/** Resolve a subject and encode a Confluent frame using the supplied registry client. */
export const registrySerializer = <A>(
  client: Registry.SchemaRegistryClient,
  options: RegistrySerializerOptions
) =>
(value: A): Effect.Effect<Uint8Array, Registry.SchemaRegistryClientError | Avro.AvroError | KafkaAvroError> =>
  Effect.gen(function*() {
    const subject = yield* Effect.try({
      try: () => resolveSubject(options),
      catch: (error) =>
        error instanceof KafkaAvroError
          ? error
          : kafkaAvroError(message(error), { cause: error })
    })
    return yield* Registry.encodeWithRegistry(client, {
      subject,
      schema: options.schema,
      value,
      ...(options.schemaType === undefined ? {} : { schemaType: options.schemaType }),
      ...(options.references === undefined ? {} : { references: options.references }),
      ...(options.autoRegister === undefined ? {} : { autoRegister: options.autoRegister }),
      ...(options.parseOptions === undefined ? {} : { parseOptions: options.parseOptions })
    })
  })

export const registryKeySerializer = <A>(
  client: Registry.SchemaRegistryClient,
  options: Omit<RegistrySerializerOptions, "isKey">
) => registrySerializer<A>(client, { ...options, isKey: true })

export const registryValueSerializer = <A>(
  client: Registry.SchemaRegistryClient,
  options: Omit<RegistrySerializerOptions, "isKey">
) => registrySerializer<A>(client, { ...options, isKey: false })

/** Decode by embedded schema ID, retaining registry and Avro errors. */
export const registryDeserializer = <A = unknown>(
  client: Registry.SchemaRegistryClient,
  options?: Avro.ParseOptions
) =>
(payload: Uint8Array): Effect.Effect<A, Registry.SchemaRegistryClientError | Avro.AvroError> =>
  Registry.decodeWithRegistry<A>(client, payload, options)

export const registryKeyDeserializer = registryDeserializer
export const registryValueDeserializer = registryDeserializer

/** Decode a framed key or value and attach message coordinates to failures. */
export const decodeMessagePayload = <A = unknown>(
  client: Registry.SchemaRegistryClient,
  message: KafkaMessage,
  location: KafkaPayloadLocation,
  options?: Avro.ParseOptions
): Effect.Effect<A, KafkaAvroError> =>
  Effect.gen(function*() {
    const payload = location === "key" ? message.key : message.value
    if (payload === null || payload === undefined) {
      return yield* Effect.fail(kafkaAvroError(`Kafka message ${location} is empty`, messageContext(message, location)))
    }
    return yield* Registry.decodeWithRegistry<A>(client, payload, options).pipe(
      Effect.mapError((error) => kafkaAvroError(error.message, { ...messageContext(message, location), cause: error }))
    )
  })

export const decodeMessageKey = <A = unknown>(
  client: Registry.SchemaRegistryClient,
  message: KafkaMessage,
  options?: Avro.ParseOptions
) => decodeMessagePayload<A>(client, message, "key", options)

export const decodeMessageValue = <A = unknown>(
  client: Registry.SchemaRegistryClient,
  message: KafkaMessage,
  options?: Avro.ParseOptions
) => decodeMessagePayload<A>(client, message, "value", options)

/** Encode a framed payload using the message topic and key or value location. */
export const encodeMessagePayload = <A>(
  client: Registry.SchemaRegistryClient,
  message: Pick<KafkaMessage, "topic">,
  location: KafkaPayloadLocation,
  schema: Avro.AvroSchema,
  value: A,
  options: Omit<RegistrySerializerOptions, "topic" | "schema" | "isKey"> = {}
) =>
  registrySerializer<A>(client, {
    ...options,
    topic: message.topic,
    schema,
    isKey: location === "key"
  })(value)

/** Bind the registry helpers to a client for use without an Effect layer. */
export const makeKafkaAvro = (registry: Registry.SchemaRegistryClient) => ({
  registrySerializer: <A>(options: RegistrySerializerOptions) => registrySerializer<A>(registry, options),
  registryKeySerializer: <A>(options: Omit<RegistrySerializerOptions, "isKey">) =>
    registryKeySerializer<A>(registry, options),
  registryValueSerializer: <A>(options: Omit<RegistrySerializerOptions, "isKey">) =>
    registryValueSerializer<A>(registry, options),
  registryDeserializer: <A = unknown>(options?: Avro.ParseOptions) => registryDeserializer<A>(registry, options),
  registryKeyDeserializer: <A = unknown>(options?: Avro.ParseOptions) => registryKeyDeserializer<A>(registry, options),
  registryValueDeserializer: <A = unknown>(options?: Avro.ParseOptions) =>
    registryValueDeserializer<A>(registry, options),
  decodeMessagePayload: <A = unknown>(
    message: KafkaMessage,
    location: KafkaPayloadLocation,
    options?: Avro.ParseOptions
  ) => decodeMessagePayload<A>(registry, message, location, options),
  decodeMessageKey: <A = unknown>(message: KafkaMessage, options?: Avro.ParseOptions) =>
    decodeMessageKey<A>(registry, message, options),
  decodeMessageValue: <A = unknown>(message: KafkaMessage, options?: Avro.ParseOptions) =>
    decodeMessageValue<A>(registry, message, options),
  encodeMessagePayload: <A>(
    message: Pick<KafkaMessage, "topic">,
    location: KafkaPayloadLocation,
    schema: Avro.AvroSchema,
    value: A,
    options: Omit<RegistrySerializerOptions, "topic" | "schema" | "isKey"> = {}
  ) => encodeMessagePayload<A>(registry, message, location, schema, value, options)
} as const)

/** Operations available from the KafkaAvro service. */
export interface KafkaAvroService extends ReturnType<typeof makeKafkaAvro> {}

/** Kafka codecs backed by the SchemaRegistry supplied to KafkaAvro.layer. */
export class KafkaAvro extends Context.Service<KafkaAvro, KafkaAvroService>()(
  "@effect-avro/kafka/KafkaAvro"
) {
  static readonly layer: Layer.Layer<KafkaAvro, never, Registry.SchemaRegistry> = Layer.effect(
    KafkaAvro,
    Effect.map(Registry.SchemaRegistry, makeKafkaAvro)
  )
}

/** Encode a Confluent frame using the KafkaAvro service. */
export const serializeRegistry = <A>(
  options: RegistrySerializerOptions,
  value: A
): Effect.Effect<Uint8Array, Registry.SchemaRegistryClientError | Avro.AvroError | KafkaAvroError, KafkaAvro> =>
  KafkaAvro.use((kafka) => kafka.registrySerializer<A>(options)(value))

export const serializeRegistryKey = <A>(
  options: Omit<RegistrySerializerOptions, "isKey">,
  value: A
): Effect.Effect<Uint8Array, Registry.SchemaRegistryClientError | Avro.AvroError | KafkaAvroError, KafkaAvro> =>
  KafkaAvro.use((kafka) => kafka.registryKeySerializer<A>(options)(value))

export const serializeRegistryValue = <A>(
  options: Omit<RegistrySerializerOptions, "isKey">,
  value: A
): Effect.Effect<Uint8Array, Registry.SchemaRegistryClientError | Avro.AvroError | KafkaAvroError, KafkaAvro> =>
  KafkaAvro.use((kafka) => kafka.registryValueSerializer<A>(options)(value))

/** Decode a Confluent frame using KafkaAvro, preserving the original error type. */
export const deserializeRegistry = <A = unknown>(
  payload: Uint8Array,
  options?: Avro.ParseOptions
): Effect.Effect<A, Registry.SchemaRegistryClientError | Avro.AvroError, KafkaAvro> =>
  KafkaAvro.use((kafka) => kafka.registryDeserializer<A>(options)(payload))

export const deserializeRegistryKey = deserializeRegistry
export const deserializeRegistryValue = deserializeRegistry

/** Decode the message key using KafkaAvro. Missing and null keys fail with KafkaAvroError. */
export const decodeKey = <A = unknown>(
  message: KafkaMessage,
  options?: Avro.ParseOptions
): Effect.Effect<A, KafkaAvroError, KafkaAvro> => KafkaAvro.use((kafka) => kafka.decodeMessageKey<A>(message, options))

/** Decode the message value using KafkaAvro. Tombstones fail with KafkaAvroError. */
export const decodeValue = <A = unknown>(
  message: KafkaMessage,
  options?: Avro.ParseOptions
): Effect.Effect<A, KafkaAvroError, KafkaAvro> =>
  KafkaAvro.use((kafka) => kafka.decodeMessageValue<A>(message, options))

/** Encode a message key using KafkaAvro and the configured subject strategy. */
export const encodeKey = <A>(
  message: Pick<KafkaMessage, "topic">,
  schema: Avro.AvroSchema,
  value: A,
  options?: Omit<RegistrySerializerOptions, "topic" | "schema" | "isKey">
): Effect.Effect<Uint8Array, Registry.SchemaRegistryClientError | Avro.AvroError | KafkaAvroError, KafkaAvro> =>
  KafkaAvro.use((kafka) => kafka.encodeMessagePayload(message, "key", schema, value, options))

/** Encode a message value using KafkaAvro and the configured subject strategy. */
export const encodeValue = <A>(
  message: Pick<KafkaMessage, "topic">,
  schema: Avro.AvroSchema,
  value: A,
  options?: Omit<RegistrySerializerOptions, "topic" | "schema" | "isKey">
): Effect.Effect<Uint8Array, Registry.SchemaRegistryClientError | Avro.AvroError | KafkaAvroError, KafkaAvro> =>
  KafkaAvro.use((kafka) => kafka.encodeMessagePayload(message, "value", schema, value, options))

const resolveSubject = (options: RegistrySerializerOptions): string => {
  if (options.subject !== undefined) {
    return options.subject
  }
  if (options.topic === undefined) {
    throw kafkaAvroError("Kafka registry serializer requires either subject or topic")
  }
  return Registry.subjectName(options.subjectNameStrategy ?? "TopicNameStrategy", {
    topic: options.topic,
    schema: options.schema,
    ...(options.isKey === undefined ? {} : { isKey: options.isKey })
  })
}

const messageContext = (message: KafkaMessage, location: KafkaPayloadLocation): KafkaErrorContext => ({
  topic: message.topic,
  location,
  ...(message.partition === undefined ? {} : { partition: message.partition }),
  ...(message.offset === undefined ? {} : { offset: message.offset })
})

const kafkaAvroError = (message: string, context: KafkaErrorContext = {}): KafkaAvroError =>
  new KafkaAvroError({
    message,
    ...(context.topic === undefined ? {} : { topic: context.topic }),
    ...(context.partition === undefined ? {} : { partition: context.partition }),
    ...(context.offset === undefined ? {} : { offset: context.offset }),
    ...(context.location === undefined ? {} : { location: context.location }),
    ...(context.cause === undefined ? {} : { cause: context.cause })
  })

const message = (error: unknown): string => error instanceof Error ? error.message : String(error)
