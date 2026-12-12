import { describe, expect, it } from "@effect/vitest"
import { Effect, Fiber } from "effect"
import {
  decode,
  decodeConfluentFrame,
  decodeWithRegistry,
  encode,
  encodeConfluentFrame,
  encodeWithRegistry,
  type InvalidRegistryFrame,
  makeClient,
  SchemaRegistry,
  subjectName
} from "../src/index.js"

describe("@effect-avro/schema-registry", () => {
  const schema = {
    type: "record",
    name: "Event",
    namespace: "example",
    fields: [{ name: "id", type: "long" }]
  } as const

  it("encodes and decodes Confluent frames", () => {
    const frame = encodeConfluentFrame(258, new Uint8Array([1, 2, 3]))

    expect([...frame.subarray(0, 5)]).toEqual([0, 0, 0, 1, 2])
    expect(decodeConfluentFrame(frame)).toEqual({
      schemaId: 258,
      payload: new Uint8Array([1, 2, 3])
    })
  })

  it("builds subject names", () => {
    expect(subjectName("TopicNameStrategy", { topic: "events", schema })).toBe("events-value")
    expect(subjectName("TopicNameStrategy", { topic: "events", isKey: true, schema })).toBe("events-key")
    expect(subjectName("RecordNameStrategy", { topic: "events", schema })).toBe("example.Event")
    expect(subjectName("TopicRecordNameStrategy", { topic: "events", schema })).toBe("events-example.Event")
  })

  it.effect("exposes frame errors as tagged errors", () =>
    Effect.try({
      try: () => decodeConfluentFrame(new Uint8Array()),
      catch: (error) => error as InvalidRegistryFrame
    }).pipe(
      Effect.catchTag("InvalidRegistryFrame", (error) => Effect.succeed(error._tag)),
      Effect.map((tag) => {
        expect(tag).toBe("InvalidRegistryFrame")
      })
    ))

  it.effect("registers schemas and decodes by schema id", () =>
    Effect.gen(function*() {
      const requests: Array<{ readonly method: string; readonly path: string }> = []
      const fetch = async (input: string | URL, init?: RequestInit) => {
        const url = new URL(String(input))
        requests.push({ method: init?.method ?? "GET", path: url.pathname })
        if (url.pathname === "/subjects/events-value/versions") {
          return json({ id: 7, subject: "events-value", version: 1 })
        }
        if (url.pathname === "/schemas/ids/7") {
          return json({ schema: JSON.stringify(schema) })
        }
        return new Response("not found", { status: 404 })
      }
      const client = makeClient({ endpoint: "http://registry.test", fetch })

      const encoded = yield* encodeWithRegistry(client, {
        subject: "events-value",
        schema,
        value: { id: 42 }
      })
      const decoded = yield* decodeWithRegistry(client, encoded)

      expect(decoded).toEqual({ id: 42 })
      expect(requests).toEqual([
        { method: "POST", path: "/subjects/events-value/versions" }
      ])
    }))

  it.effect("uses subject/schema cache for repeated registration", () =>
    Effect.gen(function*() {
      let calls = 0
      const client = makeClient({
        endpoint: "http://registry.test",
        fetch: async () => {
          calls += 1
          return json({ id: 9, subject: "events-value", version: 1 })
        }
      })

      yield* client.register({ subject: "events-value", schema })
      yield* client.register({ subject: "events-value", schema })

      expect(calls).toBe(1)
    }))

  it.effect("exposes the registry through a service layer", () => {
    const requests: Array<{ readonly method: string; readonly path: string }> = []
    const fetch = async (input: string | URL, init?: RequestInit) => {
      const url = new URL(String(input))
      requests.push({ method: init?.method ?? "GET", path: url.pathname })
      if (url.pathname === "/subjects/events-value/versions") {
        return json({ id: 11, subject: "events-value", version: 1 })
      }
      if (url.pathname === "/schemas/ids/11") {
        return json({ schema: JSON.stringify(schema) })
      }
      return new Response("not found", { status: 404 })
    }

    return Effect.gen(function*() {
      const encoded = yield* encode({
        subject: "events-value",
        schema,
        value: { id: 42 }
      })
      const decoded = yield* decode(encoded)

      expect(decoded).toEqual({ id: 42 })
      expect(requests).toEqual([
        { method: "POST", path: "/subjects/events-value/versions" }
      ])
    }).pipe(
      Effect.provide(SchemaRegistry.layer({ endpoint: "http://registry.test", fetch }))
    )
  })
})

const json = (body: unknown) =>
  new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" }
  })

it.effect("reports invalid registry responses through the typed error channel", () =>
  Effect.gen(function*() {
    for (
      const body of [
        { schema: "invalid" },
        {},
        { schema: "42" },
        { schema: JSON.stringify("string"), schemaType: "JSON" },
        { schema: JSON.stringify("string"), id: -1 },
        { schema: JSON.stringify("string"), id: 1.5 }
      ]
    ) {
      const client = makeClient({ endpoint: "http://test", fetch: async () => json(body) })
      const result = yield* client.getById(1).pipe(
        Effect.catchTag("SchemaRegistryError", () => Effect.succeed("caught"))
      )
      expect(result).toBe("caught")
    }
    const missingId = makeClient({ endpoint: "http://test", fetch: async () => json({}) })
    expect(
      yield* missingId.register({ subject: "s", schema: "string" }).pipe(
        Effect.catchTag("SchemaRegistryError", () => Effect.succeed("caught"))
      )
    ).toBe("caught")
    const valid = makeClient({ endpoint: "http://test", fetch: async () => json({ schema: JSON.stringify("string") }) })
    expect((yield* valid.getById(1)).schemaType).toBe("AVRO")
  }))

it.effect("rejects malformed compatibility results through the typed error channel", () =>
  Effect.gen(function*() {
    const request = { subject: "s", schema: "string" }
    for (const body of [null, false, [], {}, { is_compatible: "false" }]) {
      const client = makeClient({ endpoint: "http://test", fetch: async () => json(body) })
      expect(yield* Effect.flip(client.checkCompatibility(request))).toMatchObject({
        _tag: "SchemaRegistryError",
        message: "Invalid compatibility response"
      })
    }
    for (const body of [{ isCompatible: false }, { is_compatible: false }]) {
      const client = makeClient({ endpoint: "http://test", fetch: async () => json(body) })
      expect(yield* client.checkCompatibility(request)).toEqual({ isCompatible: false })
    }
  }))

it.effect("checks the schema ID cache on each execution of the same lookup", () =>
  Effect.gen(function*() {
    for (const cache of [true, false]) {
      let calls = 0
      const client = makeClient({
        endpoint: "http://test",
        cache,
        fetch: async () => {
          calls++
          return json({ schema: JSON.stringify("string") })
        }
      })
      const lookup = client.getById(1)
      yield* lookup
      yield* lookup
      expect(calls).toBe(cache ? 1 : 2)
    }
  }))

it.effect("keys registration caches by normalized references and reads caches lazily", () =>
  Effect.gen(function*() {
    let calls = 0
    const client = makeClient({ endpoint: "http://test", fetch: async () => json({ id: ++calls }) })
    const base = { subject: "s", schema: "E" }
    const first = client.register({ ...base, references: [{ name: "E", subject: "e", version: 1 }] })
    expect((yield* first).id).toBe(1)
    expect((yield* first).id).toBe(1)
    expect((yield* client.getId({ ...base, references: [{ name: "E", subject: "e", version: 2 }] })).id).toBe(2)
    expect((yield* client.register({ ...base, references: [{ name: "E", subject: "other", version: 2 }] })).id).toBe(3)
    const references = [{ name: "E", subject: "e", version: 1 }, { name: "F", subject: "f", version: 1 }]
    const registered = yield* client.register({ ...base, references })
    expect((yield* client.getId({ ...base, references: [...references].reverse() })).id).toBe(registered.id)
    expect(calls).toBe(4)
  }))

it.effect("resolves transitive references and caches exact subject versions", () =>
  Effect.gen(function*() {
    const root = { type: "record", name: "Root", fields: [{ name: "outer", type: "Outer" }] } as const
    const outer = { type: "record", name: "Outer", fields: [{ name: "leaf", type: "Leaf" }] } as const
    const leaf = { type: "enum", name: "Leaf", symbols: ["X"] } as const
    const references = [{ name: "Outer", subject: "outer", version: 1 }]
    const paths: Array<string> = []
    const client = makeClient({
      endpoint: "http://test",
      fetch: async (url) => {
        const path = new URL(url).pathname
        paths.push(path)
        if (path === "/subjects/s/versions") return json({ id: 1 })
        if (path === "/subjects/outer/versions/1") {
          return json({
            id: 2,
            schema: JSON.stringify(outer),
            references: [{ name: "Leaf", subject: "leaf", version: 2 }]
          })
        }
        if (path === "/subjects/leaf/versions/2") return json({ id: 3, schema: JSON.stringify(leaf) })
        return new Response("missing", { status: 404 })
      }
    })
    const value = { outer: { leaf: "X" } }
    const bytes = yield* encodeWithRegistry(client, { subject: "s", schema: root, references, value })
    expect(yield* decodeWithRegistry(client, bytes)).toEqual(value)
    expect(paths).toEqual(["/subjects/s/versions", "/subjects/outer/versions/1", "/subjects/leaf/versions/2"])
  }))

it.effect("resolves cyclic named dependencies without recursive fetching", () =>
  Effect.gen(function*() {
    const a = { type: "record", name: "A", fields: [{ name: "next", type: ["null", "B"] }] } as const
    const b = { type: "record", name: "B", fields: [{ name: "next", type: ["null", "A"] }] } as const
    const client = makeClient({
      endpoint: "http://test",
      fetch: async (url) => {
        const path = new URL(url).pathname
        if (path === "/subjects/s/versions") return json({ id: 1 })
        if (path === "/subjects/b/versions/1") {
          return json({ id: 2, schema: JSON.stringify(b), references: [{ name: "A", subject: "a", version: 1 }] })
        }
        return json({ id: 1, schema: JSON.stringify(a), references: [{ name: "B", subject: "b", version: 1 }] })
      }
    })
    const value = { next: { next: null } }
    const bytes = yield* encodeWithRegistry(client, {
      subject: "s",
      schema: a,
      references: [{ name: "B", subject: "b", version: 1 }],
      value
    })
    expect(yield* decodeWithRegistry(client, bytes)).toEqual(value)
  }))

it.effect("uses Confluent raw bytes only for top-level bytes schemas", () =>
  Effect.gen(function*() {
    for (const schema of ["bytes", { type: "bytes" }] as const) {
      const client = makeClient({ endpoint: "http://test", fetch: async () => json({ id: 1 }) })
      for (const value of [new Uint8Array(), new Uint8Array([1, 2, 3]), new Uint8Array([255, 0])]) {
        const expected = new Uint8Array([0, 0, 0, 0, 1, ...value])
        expect(yield* encodeWithRegistry(client, { subject: "s", schema, value })).toEqual(expected)
        expect(yield* decodeWithRegistry(client, expected)).toEqual(value)
      }
    }
    const client = makeClient({ endpoint: "http://test", fetch: async () => json({ id: 2 }) })
    const frame = yield* encodeWithRegistry(client, {
      subject: "record",
      schema: { type: "record", name: "R", fields: [{ name: "data", type: "bytes" }] },
      value: { data: new Uint8Array([1, 2, 3]) }
    })
    expect([...frame.subarray(5)]).toEqual([6, 1, 2, 3])
  }))

it.effect("counts a raw Confluent payload as one value without charging the frame header", () =>
  Effect.gen(function*() {
    for (const schema of ["bytes", { type: "bytes" }] as const) {
      const client = makeClient({
        endpoint: "http://test",
        fetch: async () => json({ schema: JSON.stringify(schema) })
      })
      const payload = new Uint8Array([1, 2, 3])
      const frame = encodeConfluentFrame(1, payload)
      expect(yield* decodeWithRegistry(client, frame, { limits: { maxBytes: 3 } })).toEqual(payload)
      for (const limits of [{ maxBytes: 1 }, { maxDepth: 0 }, { maxValues: 0 }, { maxBytes: -1 }]) {
        const error = yield* Effect.flip(decodeWithRegistry(client, frame, { limits }))
        expect(error._tag).toBe("AvroError")
        expect(error.message).toContain(Object.keys(limits)[0])
      }
    }
  }))

it.effect("aborts an in-flight fetch when its Effect is interrupted", () =>
  Effect.gen(function*() {
    let started!: () => void
    const ready = new Promise<void>((resolve) => {
      started = resolve
    })
    let signal: AbortSignal | undefined
    let aborts = 0
    const client = makeClient({
      endpoint: "http://test",
      fetch: (_url, init) =>
        new Promise((_resolve, reject) => {
          signal = init?.signal ?? undefined
          signal?.addEventListener("abort", () => {
            aborts++
            reject(new Error("aborted"))
          }, { once: true })
          started()
        })
    })
    const fiber = yield* client.getById(1).pipe(Effect.forkChild)
    yield* Effect.promise(() => ready)
    yield* Fiber.interrupt(fiber)
    expect(signal?.aborted).toBe(true)
    expect(aborts).toBe(1)
  }))
