import { encodeConfluentFrame, makeClient, SchemaRegistry } from "@effect-avro/schema-registry"
import { describe, expect, it } from "@effect/vitest"
import { Effect, Layer } from "effect"
import {
  avroDeserializer,
  avroSerializer,
  decodeKey,
  decodeMessageKey,
  decodeMessageValue,
  decodeValue,
  KafkaAvro,
  KafkaAvroError,
  makeKafkaAvro,
  registryDeserializer,
  serializeRegistryKey,
  serializeRegistryValue
} from "../src/index.js"

describe("@effect-avro/kafka", () => {
  const schema = {
    type: "record",
    name: "Event",
    fields: [{ name: "id", type: "long" }]
  } as const

  it("serializes plain Avro payloads", () => {
    const serialize = avroSerializer(schema)
    const deserialize = avroDeserializer(schema)

    expect(deserialize(serialize({ id: 1 }))).toEqual({ id: 1 })
  })

  it.effect("fails before registry access for missing payloads or subject information", () =>
    Effect.gen(function*() {
      const kafka = makeKafkaAvro(makeClient({
        endpoint: "http://registry.test",
        fetch: async () => {
          throw new Error("unexpected registry request")
        }
      }))
      const message = { topic: "events", partition: 0, offset: 0, value: null }
      for (const location of ["key", "value"] as const) {
        const error = yield* Effect.flip(kafka.decodeMessagePayload(message, location))
        expect(error).toBeInstanceOf(KafkaAvroError)
        expect(error).toMatchObject({
          message: `Kafka message ${location} is empty`,
          topic: "events",
          partition: 0,
          offset: 0,
          location
        })
        expect(error.cause).toBeUndefined()
      }
      const error = yield* Effect.flip(kafka.registrySerializer({ schema })({ id: 1 }))
      expect(error).toMatchObject({
        _tag: "KafkaAvroError",
        message: "Kafka registry serializer requires either subject or topic"
      })
    }))

  it.effect("uses the supplied registry for distinct key and value subjects", () => {
    const requests: Array<{ readonly method: string; readonly path: string }> = []
    const fetch = async (input: string | URL, init?: RequestInit) => {
      const url = new URL(String(input))
      requests.push({ method: init?.method ?? "GET", path: url.pathname })
      if (url.pathname === "/subjects/events-value/versions") {
        return json({ id: 5, subject: "events-value", version: 1 })
      }
      if (url.pathname === "/subjects/events-key/versions") {
        return json({ id: 4, subject: "events-key", version: 1 })
      }
      return new Response("not found", { status: 404 })
    }

    const layer = KafkaAvro.layer.pipe(
      Layer.provide(SchemaRegistry.layer({ endpoint: "http://registry.test", fetch }))
    )

    return Effect.gen(function*() {
      const topic = "events"
      const key = yield* serializeRegistryKey({ topic, schema: "string" }, "event-4")
      const value = yield* serializeRegistryValue({ topic, schema }, { id: 4 })
      const message = { topic, key, value }
      expect(yield* decodeKey<string>(message)).toBe("event-4")
      expect(yield* decodeValue<{ id: number }>(message)).toEqual({ id: 4 })
      expect(requests).toEqual([
        { method: "POST", path: "/subjects/events-key/versions" },
        { method: "POST", path: "/subjects/events-value/versions" }
      ])
    }).pipe(Effect.provide(layer))
  })
})

const json = (body: unknown) =>
  new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" }
  })

it.effect("attaches message context while preserving the underlying decode error", () =>
  Effect.gen(function*() {
    const cases = [
      { payload: new Uint8Array([1]), response: new Response("missing", { status: 404 }), tag: "InvalidRegistryFrame" },
      {
        payload: new Uint8Array([0, 0, 0, 0, 1]),
        response: new Response("missing", { status: 404 }),
        tag: "SchemaRegistryHttpError"
      },
      {
        payload: new Uint8Array([0, 0, 0, 0, 1, 2]),
        response: json({ schema: JSON.stringify("string") }),
        tag: "AvroError"
      }
    ]
    for (const entry of cases) {
      const client = makeClient({ endpoint: "http://test", fetch: async () => entry.response })
      const error = yield* Effect.flip(decodeMessageValue(client, {
        topic: "t",
        partition: 2,
        offset: "3",
        value: entry.payload
      }))
      expect(error).toMatchObject({
        _tag: "KafkaAvroError",
        topic: "t",
        partition: 2,
        offset: "3",
        location: "value",
        cause: { _tag: entry.tag }
      })
    }
  }))

it.effect("propagates raw bytes limits and wraps failures with Kafka message context", () =>
  Effect.gen(function*() {
    const client = makeClient({ endpoint: "http://test", fetch: async () => json({ schema: JSON.stringify("bytes") }) })
    const payload = encodeConfluentFrame(1, new Uint8Array([1, 2, 3]))
    const options = { limits: { maxBytes: 1 } }
    const error = yield* Effect.flip(registryDeserializer(client, options)(payload))
    expect(error._tag).toBe("AvroError")
    const message = { topic: "t", key: payload, value: payload }
    for (const location of ["key", "value"] as const) {
      const decode = location === "key" ? decodeMessageKey : decodeMessageValue
      const failure: KafkaAvroError = yield* Effect.flip(decode(client, message, options))
      expect(failure).toMatchObject({
        _tag: "KafkaAvroError",
        topic: "t",
        location,
        cause: { _tag: "AvroError", message: error.message }
      })
    }
  }))
