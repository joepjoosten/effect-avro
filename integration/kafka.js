import { Effect } from "effect"
import kafkajs from "kafkajs"
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { makeKafkaAvro } from "../packages/kafka/dist/index.js"
import { makeClient } from "../packages/schema-registry/dist/index.js"

// Use a disposable broker and registry. The topic and its subjects are unique to this run.
const { KAFKA_BROKER: broker, SCHEMA_REGISTRY_URL: endpoint } = process.env
assert(broker && endpoint, "Set KAFKA_BROKER and SCHEMA_REGISTRY_URL to disposable test services")
const topic = "avro-" + randomUUID()
const kafka = new kafkajs.Kafka({ brokers: [broker], logLevel: kafkajs.logLevel.ERROR })
const admin = kafka.admin()
const producer = kafka.producer()
const consumer = kafka.consumer({ groupId: topic })
const writer = makeKafkaAvro(makeClient({ endpoint }))
// A separate client forces a real schema ID lookup on the consumer.
const reader = makeKafkaAvro(makeClient({ endpoint }))
const schema = { type: "record", name: "Event", fields: [{ name: "id", type: "long" }] }
const event = { id: 12345 }
const key = Uint8Array.of(0, 1, 255)
await admin.connect()
try {
  assert(await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] }))
  try {
    const encodedKey = await Effect.runPromise(writer.registryKeySerializer({ topic, schema: "bytes" })(key))
    const encodedValue = await Effect.runPromise(writer.registryValueSerializer({ topic, schema })(event))
    await producer.connect()
    await producer.send({ topic, messages: [{ key: Buffer.from(encodedKey), value: Buffer.from(encodedValue) }] })
    await consumer.connect()
    await consumer.subscribe({ topic, fromBeginning: true })
    const { promise, resolve, reject } = Promise.withResolvers()
    const timer = setTimeout(() => reject(new Error("Timed out waiting for Kafka")), 30000)
    try {
      await consumer.run({ eachMessage: async ({ message }) => resolve({ ...message, topic }) })
      const message = await promise
      const decoded = await Effect.runPromise(reader.decodeMessageKey(message))
      assert.deepEqual(new Uint8Array(decoded), key)
      assert.deepEqual(await Effect.runPromise(reader.decodeMessageValue(message)), event)
    } finally {
      clearTimeout(timer)
    }
  } finally {
    await Promise.all([consumer.disconnect(), producer.disconnect()])
    await admin.deleteTopics({ topics: [topic] })
    for (const suffix of ["key", "value"]) {
      const result = await fetch(new URL(`/subjects/${topic}-${suffix}`, endpoint), { method: "DELETE" })
      assert(result.ok || result.status === 404, `Subject cleanup failed: ${result.status}`)
    }
  }
} finally {
  await admin.disconnect()
}
