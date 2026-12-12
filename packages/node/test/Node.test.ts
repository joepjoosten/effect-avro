import { describe, expect, it } from "@effect/vitest"
import { Effect, FileSystem } from "effect"
import { randomBytes } from "node:crypto"
import * as Fs from "node:fs/promises"
import * as Os from "node:os"
import * as Path from "node:path"
import {
  AvroContainerError,
  AvroNode,
  decodeContainer,
  encodeContainer,
  readContainerFile,
  readContainerIterable,
  readFile,
  writeContainerFile,
  writeFile
} from "../src/index.js"

describe("@effect-avro/node", () => {
  const schema = {
    type: "record",
    name: "Event",
    fields: [
      { name: "id", type: "long" },
      { name: "name", type: "string" }
    ]
  } as const
  const values = [
    { id: 1, name: "created" },
    { id: 2, name: "updated" }
  ]

  it("round-trips object container buffers", () => {
    const syncMarker = Buffer.alloc(16, 1)
    const buffer = encodeContainer(schema, values, { syncMarker, blockSize: 1 })
    const decoded = decodeContainer(buffer)

    expect(decoded.schema).toEqual(schema)
    expect(decoded.codec).toBe("null")
    expect(decoded.syncMarker).toEqual(syncMarker)
    expect(decoded.values).toEqual(values)
  })

  it("round-trips deflate encoded blocks", () => {
    const buffer = encodeContainer(schema, values, {
      codec: "deflate",
      syncMarker: randomBytes(16)
    })

    expect(decodeContainer(buffer).values).toEqual(values)
  })

  it.effect("preserves the underlying stream failure in the typed error channel", () =>
    Effect.gen(function*() {
      const cause = new Error("storage disconnected")
      const input = {
        async *[Symbol.asyncIterator]() {
          yield Uint8Array.of(79)
          throw cause
        }
      }
      const error = yield* Effect.flip(readContainerIterable(input))
      expect(error).toBeInstanceOf(AvroContainerError)
      expect(error.cause).toBe(cause)
      expect(error.message).toContain(cause.message)
    }))

  it.effect("uses the supplied filesystem for both writing and reading", () => {
    const files = new Map<string, Uint8Array>()
    const memory = FileSystem.layerNoop({
      readFile: (path) => Effect.sync(() => files.get(path)!),
      writeFile: (path, data) =>
        Effect.sync(() => {
          files.set(path, data)
        })
    })
    return Effect.gen(function*() {
      yield* writeContainerFile("events.avro", schema, values)
      expect(files.get("events.avro")?.subarray(0, 4)).toEqual(Buffer.from("Obj\x01"))
      expect((yield* readContainerFile("events.avro")).values).toEqual(values)
    }).pipe(Effect.provide(memory))
  })

  it.effect("writes and reads a file through the default Node layer", () =>
    Effect.gen(function*() {
      const dir = yield* Effect.acquireRelease(
        Effect.tryPromise(() => Fs.mkdtemp(Path.join(Os.tmpdir(), "effect-avro-"))),
        (dir) => Effect.promise(() => Fs.rm(dir, { recursive: true, force: true }))
      )
      const file = Path.join(dir, "events.avro")
      yield* writeFile(file, schema, values)
      expect((yield* readFile(file)).values).toEqual(values)
    }).pipe(Effect.scoped, Effect.provide(AvroNode.layer)))

  it.effect("reads async iterables", () =>
    Effect.gen(function*() {
      const buffer = encodeContainer(schema, values)
      const decoded = yield* readContainerIterable(async function*() {
        yield buffer.subarray(0, 8)
        yield buffer.subarray(8)
      }())

      expect(decoded.values).toEqual(values)
    }))
})

it("preserves special metadata keys", () => {
  const metadata = JSON.parse("{\"__proto__\":\"data\",\"constructor\":\"ctor\"}")
  const result = decodeContainer(encodeContainer("null", [], { metadata })).metadata
  expect(Object.getPrototypeOf(result)).toBe(Object.prototype)
  expect(Object.hasOwn(result, "__proto__")).toBe(true)
  expect(result["__proto__"].toString()).toBe("data")
})

it("shares decode budgets across container blocks and bounds inflation", () => {
  const file = encodeContainer({ type: "array", items: "null" }, [[null, null], [null, null]], { blockSize: 1 })
  expect(() => decodeContainer(file, { limits: { maxValues: 5 } })).toThrow("maxValues")
  const compressed = encodeContainer("string", ["a".repeat(1024)], { codec: "deflate" })
  expect(() => decodeContainer(compressed, { limits: { maxBlockBytes: 32 } })).toThrow()
  expect(decodeContainer(compressed, { limits: { maxBlockBytes: 2048 } }).values).toEqual(["a".repeat(1024)])
})
