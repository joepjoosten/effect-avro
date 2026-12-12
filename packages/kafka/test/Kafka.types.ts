import type { AvroError } from "@effect-avro/core"
import type { SchemaRegistry, SchemaRegistryClient, SchemaRegistryClientError } from "@effect-avro/schema-registry"
import { Effect, type Layer } from "effect"
import { expectTypeOf } from "vitest"
import {
  decodeValue,
  deserializeRegistryKey,
  KafkaAvro,
  type KafkaAvroError,
  makeKafkaAvro,
  serializeRegistryValue
} from "../src/index.js"

type Event = { readonly id: number }
type DecodeError = SchemaRegistryClientError | AvroError
type EncodeError = DecodeError | KafkaAvroError

// Checked by tsc only. No registry calls are run.
export const checkKafkaTypes = (client: SchemaRegistryClient, payload: Uint8Array) => {
  const kafka = makeKafkaAvro(client)
  const options = { topic: "events", schema: "int" } as const
  const serialize = kafka.registryKeySerializer<number>(options)
  expectTypeOf(serialize(1)).toEqualTypeOf<Effect.Effect<Uint8Array, EncodeError>>()
  expectTypeOf(serialize).parameter(0).toEqualTypeOf<number>()
  expectTypeOf<string>().not.toExtend<Parameters<typeof serialize>[0]>()
  expectTypeOf(kafka.registryDeserializer()(payload)).toEqualTypeOf<Effect.Effect<unknown, DecodeError>>()
  expectTypeOf(kafka.registryKeyDeserializer<number>()(payload)).toEqualTypeOf<Effect.Effect<number, DecodeError>>()
  expectTypeOf(kafka.decodeMessageValue<Event>({ topic: "events", value: payload }))
    .toEqualTypeOf<Effect.Effect<Event, KafkaAvroError>>()
  expectTypeOf(serializeRegistryValue<number>(options, 1)).toEqualTypeOf<
    Effect.Effect<Uint8Array, EncodeError, KafkaAvro>
  >()
  expectTypeOf(deserializeRegistryKey<number>(payload)).toEqualTypeOf<Effect.Effect<number, DecodeError, KafkaAvro>>()
  const decoded = decodeValue<Event>({ topic: "events", value: payload })
  expectTypeOf(decoded).toEqualTypeOf<Effect.Effect<Event, KafkaAvroError, KafkaAvro>>()
  expectTypeOf(decoded).not.toExtend<Effect.Effect<Event, DecodeError, KafkaAvro>>()
  expectTypeOf(decoded).not.toExtend<Effect.Effect<Event, KafkaAvroError>>()
  expectTypeOf(KafkaAvro.layer).toEqualTypeOf<Layer.Layer<KafkaAvro, never, SchemaRegistry>>()
  const provided = Effect.provide(decoded, KafkaAvro.layer)
  expectTypeOf(provided).toEqualTypeOf<Effect.Effect<Event, KafkaAvroError, SchemaRegistry>>()
  expectTypeOf(provided).not.toExtend<Effect.Effect<Event, KafkaAvroError>>()
}
