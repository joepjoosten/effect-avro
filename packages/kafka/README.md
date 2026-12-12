# @effect-avro/kafka

Kafka serializers and deserializers for the `@effect-avro` packages.

This package is Kafka-client agnostic. It returns functions that work with message buffers, so applications can plug them into KafkaJS, node-rdkafka, or custom Effect Stream consumers.

## Install

```sh
pnpm add @effect-avro/kafka @effect-avro/core @effect-avro/schema-registry effect
```

## Registry-backed messages

```ts
import { decodeValue, KafkaAvro, serializeRegistryValue } from "@effect-avro/kafka"
import { SchemaRegistry } from "@effect-avro/schema-registry"
import { Effect, Layer } from "effect"

const schema = {
  type: "record",
  name: "Event",
  fields: [{ name: "id", type: "long" }]
} as const

const KafkaAvroLive = KafkaAvro.layer.pipe(
  Layer.provide(SchemaRegistry.layer({ endpoint: "http://localhost:8081" }))
)

const program = Effect.gen(function*() {
  const value = yield* serializeRegistryValue({ topic: "events", schema }, { id: 1 })

  return yield* decodeValue<{ id: number }>({
    topic: "events",
    value
  })
}).pipe(
  Effect.provide(KafkaAvroLive)
)
```

The example registers the schema under `events-value` and decodes the resulting bytes by the schema ID in the Confluent frame. In a producer, pass those bytes to your Kafka client. In a consumer, pass the received message and its topic to `decodeValue`. Use `serializeRegistryKey` and `decodeKey` for keys. The default key subject is `events-key`. An explicit `subject` overrides the naming strategy.

`KafkaAvro.layer` requires `SchemaRegistry`. If you already have a registry client, `makeKafkaAvro(client)` binds the same operations without requiring a layer.

```ts
import { makeKafkaAvro } from "@effect-avro/kafka"
import { makeClient } from "@effect-avro/schema-registry"

const kafka = makeKafkaAvro(makeClient({ endpoint: "http://localhost:8081" }))
const serialize = kafka.registryKeySerializer<string>({ topic: "events", schema: "string" })
const encodedKey = serialize("event-1") // Effect producing Uint8Array
```

## Raw Avro

For topics carrying unframed data, use the same writer schema on both sides. These functions run synchronously and throw on failure.

```ts
import { avroDeserializer, avroSerializer } from "@effect-avro/kafka"

const bytes = avroSerializer<string>("string")("event-1")
const key = avroDeserializer<string>("string")(bytes)
```

## Errors and limits

- Message decoders fail with `KafkaAvroError` for absent or null payloads. Handle tombstones before calling `decodeValue` if null means deletion. Errors include the topic, key or value location, and available partition and offset. Registry and Avro failures are retained in `cause`.
- Use `deserializeRegistry` or `registryDeserializer(client)` on framed bytes to handle registry and Avro errors directly.
- Pass parse limits as the second argument to `decodeValue(message, { limits: { maxBytes: 1024 } })`. Serializers accept the same settings under `parseOptions`. Configure broker and client message size limits separately.
- Decoding defaults to `unknown`. A generic type argument describes the expected result to TypeScript. Validate untrusted data against your application schema when you need runtime guarantees.
- Your Kafka client manages connections, delivery, retries and offset commits.
