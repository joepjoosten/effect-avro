import { Effect } from "effect"
import { performance } from "node:perf_hooks"
import { parse } from "../packages/core/dist/index.js"
import { decodeWithRegistry, encodeWithRegistry, makeClient } from "../packages/schema-registry/dist/index.js"

// Build first. Report medians to reduce sensitivity to JIT compilation and garbage collection.
const measure = (label, iterations, run) => {
  const samples = []
  let checksum = 0
  for (let round = 0; round < 8; round++) {
    const start = performance.now()
    for (let i = 0; i < iterations; i++) checksum += run()
    if (round > 0) samples.push((performance.now() - start) * 1e6 / iterations)
  }
  samples.sort((a, b) => a - b)
  process.stdout.write(`${label}: ${Math.round(samples[3])} ns/op (checksum ${checksum})\n`)
}

const schema = {
  type: "record",
  name: "Reading",
  fields: [
    { name: "id", type: "long" },
    { name: "sensor", type: "string" },
    { name: "value", type: "double" },
    { name: "calibrated", type: "boolean" }
  ]
}
const value = { id: 123456789, sensor: "temp-🌡", value: 21.3, calibrated: true }
const record = parse(schema)
const bytes = record.encode(value)
const array = parse({ type: "array", items: "int" })
const readings = Array.from({ length: 256 }, (_, i) => i - 128)
const integer = parse("int")

measure("encode int", 50000, () => integer.encode(-65).length)
measure("encode record", 20000, () => record.encode(value).length)
measure("decode record", 20000, () => record.decode(bytes).id)
measure("encode 256 ints", 1000, () => array.encode(readings).length)

// Exclude HTTP latency. Exercise a warm registry client and the same Effect runtime on each run.
const client = makeClient({ endpoint: "http://in-memory", fetch: async () => Response.json({ id: 1 }) })
const encode = encodeWithRegistry(client, { schema, subject: "readings-value", value })
const frame = await Effect.runPromise(encode)
const decode = decodeWithRegistry(client, frame)
measure("registry encode", 5000, () => Effect.runSync(encode).length)
measure("registry decode", 5000, () => Effect.runSync(decode).id)
