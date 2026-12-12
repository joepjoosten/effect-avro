import { describe, expect, it } from "@effect/vitest"
import { Effect, Fiber } from "effect"
import {
  decode,
  decodeConfluentFrame,
  decodeWithRegistry,
  encode,
  encodeConfluentFrame,
  encodeWithRegistry,
  InvalidRegistryFrame,
  makeClient,
  SchemaRegistry,
  subjectName
} from "../src/index.js"

const json = (body: unknown) =>
  new Response(JSON.stringify(body), {
    status: 200,
    headers: { "Content-Type": "application/json" }
  })

const schema = {
  type: "record",
  name: "Event",
  namespace: "example",
  fields: [{ name: "id", type: "long" }]
} as const

describe("framing and subjects", () => {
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

  it("rejects invalid IDs, truncated frames and invalid magic bytes", () => {
    for (const id of [-1, 0x100000000, 1.5]) {
      expect(() => encodeConfluentFrame(id, new Uint8Array())).toThrow(InvalidRegistryFrame)
    }
    expect(() => decodeConfluentFrame(new Uint8Array(4))).toThrow(/at least 5 bytes/)
    expect(() => decodeConfluentFrame(new Uint8Array([1, 0, 0, 0, 1]))).toThrow(/magic byte 1/)
  })

  it.effect("fails before registry lookup for an invalid frame", () =>
    Effect.gen(function*() {
      let calls = 0
      const fetch = async () => json({ id: ++calls })
      const client = makeClient({ endpoint: "http://test", fetch })
      expect(yield* Effect.flip(decodeWithRegistry(client, new Uint8Array()))).toMatchObject({
        _tag: "InvalidRegistryFrame",
        message: expect.stringContaining("at least 5 bytes")
      })
      expect(calls).toBe(0)
    }))
})

describe("registry service", () => {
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

describe("registry responses and transport", () => {
  it.effect("reports invalid registry responses through the typed error channel", () =>
    Effect.gen(function*() {
      for (
        const [body, message] of [
          [{ schema: "invalid" }, /Unable to parse registry schema JSON/],
          [{}, /did not include a schema/],
          [{ schema: "42" }, /Unable to parse registry schema JSON/],
          [{ schema: JSON.stringify("string"), schemaType: "JSON" }, /AVRO/],
          [{ schema: JSON.stringify("string"), id: -1 }, /unsigned 32-bit schema id/],
          [{ schema: JSON.stringify("string"), id: 1.5 }, /unsigned 32-bit schema id/]
        ] as const
      ) {
        const client = makeClient({ endpoint: "http://test", fetch: async () => json(body) })
        expect(yield* Effect.flip(client.getById(1))).toMatchObject({
          _tag: "SchemaRegistryError",
          message: expect.stringMatching(message)
        })
      }
      const missingId = makeClient({ endpoint: "http://test", fetch: async () => json({}) })
      expect(yield* Effect.flip(missingId.register({ subject: "s", schema: "string" }))).toMatchObject({
        _tag: "SchemaRegistryError",
        message: expect.stringContaining("unsigned 32-bit schema id")
      })
      const valid = makeClient({
        endpoint: "http://test",
        fetch: async () => json({ schema: JSON.stringify("string") })
      })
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
})

describe("registry caches", () => {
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
      expect((yield* client.register({ ...base, references: [{ name: "E", subject: "other", version: 2 }] })).id).toBe(
        3
      )
      const references = [{ name: "E", subject: "e", version: 1 }, { name: "F", subject: "f", version: 1 }]
      const registered = yield* client.register({ ...base, references })
      expect((yield* client.getId({ ...base, references: [...references].reverse() })).id).toBe(registered.id)
      expect(calls).toBe(4)
    }))

  it.effect("refreshes latest while keeping exact versions cached", () =>
    Effect.gen(function*() {
      let calls = 0
      const client = makeClient({
        endpoint: "http://test",
        fetch: async () => json({ id: ++calls, schema: JSON.stringify("int") })
      })
      const exact = client.getVersion("s", 1)
      const latest = client.getLatest("s")
      expect((yield* exact).id).toBe(1)
      expect((yield* latest).id).toBe(2)
      expect((yield* latest).id).toBe(3)
      expect((yield* exact).id).toBe(1)
    }))

  it.effect("isolates compiled codecs by client even when IDs coincide", () =>
    Effect.gen(function*() {
      const make = (schema: string) =>
        makeClient({ endpoint: "http://test", fetch: async () => json({ schema: JSON.stringify(schema) }) })
      const integers = make("int")
      const booleans = make("boolean")
      const frame = encodeConfluentFrame(1, new Uint8Array([1]))
      expect(yield* decodeWithRegistry(integers, frame)).toBe(-1)
      expect(yield* decodeWithRegistry(booleans, frame)).toBe(true)
      expect(yield* decodeWithRegistry(integers, frame)).toBe(-1)
    }))

  it.effect("keeps per-call limits separate from the default codec", () =>
    Effect.gen(function*() {
      const client = makeClient({ endpoint: "http://test", fetch: async () => json({ id: 1 }) })
      const frame = yield* encodeWithRegistry(client, { subject: "s", schema: "string", value: "hello" })
      const limits = { maxBytes: 1 }
      const lookup = decodeWithRegistry(client, frame, { limits })
      expect(yield* Effect.flip(lookup)).toMatchObject({
        _tag: "AvroError",
        message: expect.stringContaining("maxBytes")
      })
      expect(yield* decodeWithRegistry(client, frame)).toBe("hello")
      limits.maxBytes = 10
      expect(yield* lookup).toBe("hello")
    }))

  it.effect("uses the supplied definitions for each encoding and decoding", () =>
    Effect.gen(function*() {
      const client = makeClient({ endpoint: "http://test", fetch: async () => json({ id: 1 }) })
      for (const value of ["A", "B"]) {
        const parseOptions = { definitions: [{ type: "enum", name: "E", symbols: [value] }] } as const
        const frame = yield* encodeWithRegistry(client, { subject: "s", schema: "E", value, parseOptions })
        expect(yield* decodeWithRegistry(client, frame, parseOptions)).toBe(value)
      }
      expect(yield* Effect.flip(encodeWithRegistry(client, { subject: "s", schema: "E", value: "A" }))).toMatchObject({
        _tag: "AvroError",
        message: expect.stringContaining("E")
      })
    }))

  it.effect("reuses a resolved codec only with caching enabled", () =>
    Effect.gen(function*() {
      for (const cache of [true, false]) {
        const references = [{ name: "E", subject: "enum", version: 1 }]
        const client = makeClient({
          endpoint: "http://test",
          cache,
          fetch: async (url) => {
            const path = new URL(url).pathname
            if (path === "/subjects/enum/versions/1") {
              return json({ id: 2, schema: JSON.stringify({ type: "enum", name: "E", symbols: ["A"] }) })
            }
            return json({ id: 1, schema: JSON.stringify("E"), references })
          }
        })
        // Count reference traversal even when the version lookup itself hits the HTTP cache.
        let lookups = 0
        const getVersion = client.getVersion
        Object.assign(client, {
          getVersion: (...args: Parameters<typeof getVersion>) => {
            lookups++
            return getVersion(...args)
          }
        })
        const encode = encodeWithRegistry(client, {
          subject: "s",
          schema: "E",
          value: "A",
          references,
          autoRegister: false
        })
        expect(lookups).toBe(0)
        const frame = yield* encode
        expect(yield* encode).toEqual(frame)
        const decode = decodeWithRegistry(client, frame)
        expect(yield* decode).toBe("A")
        expect(yield* decode).toBe("A")
        expect(lookups).toBe(cache ? 1 : 4)
      }
    }))

  it.effect("does not cache failed reference lookups", () =>
    Effect.gen(function*() {
      let attempts = 0
      const client = makeClient({
        endpoint: "http://test",
        fetch: async (url) => {
          if (new URL(url).pathname === "/subjects/s/versions") return json({ id: 1 })
          if (++attempts === 1) return new Response("unavailable", { status: 503 })
          return json({ id: 2, schema: JSON.stringify({ type: "enum", name: "E", symbols: ["A"] }) })
        }
      })
      const encode = encodeWithRegistry(client, {
        subject: "s",
        schema: "E",
        value: "A",
        references: [{ name: "E", subject: "enum", version: 1 }]
      })
      expect(yield* Effect.flip(encode)).toMatchObject({
        _tag: "SchemaRegistryHttpError",
        status: 503,
        body: "unavailable"
      })
      expect(yield* decodeWithRegistry(client, yield* encode)).toBe("A")
      expect(attempts).toBe(2)
    }))
})

describe("schema references", () => {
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
})

describe("raw bytes", () => {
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
})
