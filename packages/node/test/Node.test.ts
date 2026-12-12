import { describe, expect, it } from "@effect/vitest"
import { Effect, Fiber, FileSystem, PlatformError } from "effect"
import { randomBytes } from "node:crypto"
import * as Fs from "node:fs/promises"
import * as Os from "node:os"
import * as Path from "node:path"
import { buffer } from "node:stream/consumers"
import {
  type AvroContainerError,
  AvroNode,
  decodeContainer,
  decodeContainerRecords,
  encodeContainer,
  encodeContainerIterable,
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

  it.effect("exposes container errors as tagged errors", () =>
    Effect.try({
      try: () => decodeContainer(new Uint8Array()),
      catch: (error) => error as AvroContainerError
    }).pipe(
      Effect.catchTag("AvroContainerError", (error) => Effect.succeed(error._tag)),
      Effect.map((tag) => {
        expect(tag).toBe("AvroContainerError")
      })
    ))

  it.effect("writes and reads files", () =>
    Effect.gen(function*() {
      const dir = yield* Effect.tryPromise(() => Fs.mkdtemp(Path.join(Os.tmpdir(), "effect-avro-")))
      const file = Path.join(dir, "events.avro")

      yield* writeContainerFile(file, schema, values)
      const decoded = yield* readContainerFile(file)

      expect(decoded.values).toEqual(values)
    }).pipe(Effect.provide(nodeFileSystem)))

  it.effect("exposes file helpers through an AvroNode service layer", () =>
    Effect.gen(function*() {
      const dir = yield* Effect.tryPromise(() => Fs.mkdtemp(Path.join(Os.tmpdir(), "effect-avro-")))
      const file = Path.join(dir, "events.avro")

      yield* writeFile(file, schema, values)
      const decoded = yield* readFile(file)

      expect(decoded.values).toEqual(values)
    }).pipe(Effect.provide(AvroNode.layer)))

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

const nodeFileSystem = FileSystem.layerNoop({
  readFile: (path) =>
    Effect.tryPromise({
      try: () => Fs.readFile(path),
      catch: (error) => platformError("readFile", path, error)
    }),
  writeFile: (path, data) =>
    Effect.tryPromise({
      try: () => Fs.writeFile(path, data),
      catch: (error) => platformError("writeFile", path, error)
    })
})

const platformError = (method: string, path: string, cause: unknown) =>
  PlatformError.systemError({
    _tag: "Unknown",
    module: "FileSystem",
    method,
    pathOrDescriptor: path,
    cause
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

it("streams records before EOF and closes an abandoned source", async () => {
  const file = encodeContainer("int", [1, 2], { blockSize: 1 })
  let pulls = 0
  let closed = false
  const source = async function*() {
    try {
      pulls++
      yield file
      pulls++
      await new Promise(() => {})
    } finally {
      closed = true
    }
  }
  const records = decodeContainerRecords<number>(source())
  expect(await records.next()).toMatchObject({ value: 1, done: false })
  expect(pulls).toBe(1)
  await records.return(undefined)
  expect(closed).toBe(true)
})

it("decodes arbitrary chunk boundaries and applies writer backpressure", async () => {
  for (const codec of ["null", "deflate"] as const) {
    let produced = 0
    let closed = false
    const source = async function*() {
      try {
        for (const value of [1, 2, 3]) {
          produced++
          yield value
        }
      } finally {
        closed = true
      }
    }
    const output = encodeContainerIterable("int", source(), { blockSize: 1, codec })
    const header = await output.next()
    expect(produced).toBe(0)
    const block = await output.next()
    expect(produced).toBe(1)
    const chunks = [header.value!, block.value!]
    for await (const chunk of output) chunks.push(chunk)
    expect(closed).toBe(true)
    const file = Buffer.concat(chunks)
    const values: Array<unknown> = []
    for await (
      const value of decodeContainerRecords(async function*() {
        for (const byte of file) yield new Uint8Array([byte])
      }())
    ) values.push(value)
    expect(values).toEqual([1, 2, 3])
    expect(decodeContainer(file).values).toEqual(values)
  }
})

it.effect("closes a pending input iterator when interrupted", () =>
  Effect.gen(function*() {
    let started!: () => void
    const ready = new Promise<void>((resolve) => {
      started = resolve
    })
    let returned = 0
    const input: AsyncIterable<Uint8Array> = {
      [Symbol.asyncIterator]: () => ({
        next: () => {
          started()
          return new Promise(() => {})
        },
        return: async () => {
          returned++
          return { done: true, value: undefined }
        }
      })
    }
    const fiber = yield* readContainerIterable(input).pipe(Effect.forkChild)
    yield* Effect.promise(() => ready)
    yield* Fiber.interrupt(fiber)
    expect(returned).toBe(1)
  }))

const streamRecords = async (file: Buffer, limits: { maxBlockBytes?: number; maxCollectionItems?: number }) => {
  const input = async function*() {
    yield file
  }
  const values = []
  for await (const value of decodeContainerRecords(input(), { limits })) values.push(value)
  return values
}

it("splits buffered blocks at the default uncompressed byte limit", () => {
  const value = Buffer.alloc(8 * 1024 * 1024)
  const file = encodeContainer("bytes", [value, value], { codec: "deflate" })
  expect(decodeContainer<Uint8Array>(file).values.map((bytes) => bytes.length)).toEqual([value.length, value.length])
})

it("applies the same block boundaries and record limits to both writers", async () => {
  for (const codec of ["null", "deflate"] as const) {
    const options = { codec, syncMarker: Buffer.alloc(16), maxBlockBytes: 4, blockSize: 2 }
    const values = ["aa", "bbb", "", "", "cc"]
    const chunks: Array<Buffer> = []
    for await (const chunk of encodeContainerIterable("string", values, options)) chunks.push(chunk)
    expect(chunks).toHaveLength(5)
    const file = encodeContainer("string", values, options)
    expect(file).toEqual(Buffer.concat(chunks))
    const limits = { maxBlockBytes: 4 }
    expect(decodeContainer(file, { limits }).values).toEqual(values)
    expect(await streamRecords(file, limits)).toEqual(values)
    expect(() => encodeContainer("string", ["hello"], options)).toThrow("record exceeds maxBlockBytes")
    await expect(buffer(encodeContainerIterable("string", ["hello"], options))).rejects.toThrow(
      "record exceeds maxBlockBytes"
    )
  }
})

it("allows only zero-byte records at a zero block limit", async () => {
  for (const codec of ["null", "deflate"] as const) {
    const limits = { maxBlockBytes: 0 }
    const options = { codec, syncMarker: Buffer.alloc(16), ...limits }
    const file = encodeContainer("null", [null, null], options)
    expect(await buffer(encodeContainerIterable("null", [null, null], options))).toEqual(file)
    expect(decodeContainer(file, { limits }).values).toEqual([null, null])
    expect(await streamRecords(file, limits)).toEqual([null, null])
    expect(() => encodeContainer("int", [0], options)).toThrow("maxBlockBytes")
    await expect(buffer(encodeContainerIterable("int", [0], options))).rejects.toThrow("maxBlockBytes")
    const nonempty = encodeContainer("int", [0], { codec })
    expect(() => decodeContainer(nonempty, { limits })).toThrow("maxBlockBytes")
    await expect(streamRecords(nonempty, limits)).rejects.toThrow("maxBlockBytes")
  }
})

it("validates writer limits before emitting an empty container", async () => {
  for (const options of [{ blockSize: 0 }, { blockSize: 2 ** 53 }, { maxBlockBytes: -1 }, { maxBlockBytes: 0.5 }]) {
    expect(() => encodeContainer("int", [], options)).toThrow("Invalid Avro")
    await expect(encodeContainerIterable("int", [], options).next()).rejects.toThrow("Invalid Avro")
  }
})

it("counts metadata and records separately across blocks in both readers", async () => {
  const limits = { maxCollectionItems: 2 }
  const file = encodeContainer("int", [1, 2], { blockSize: 1 })
  expect(decodeContainer(file, { limits }).values).toEqual([1, 2])
  expect(await streamRecords(file, limits)).toEqual([1, 2])
  // Insert a sized map block with one entry ("x", empty bytes) before the two standard metadata entries.
  const extraMetadata = Buffer.concat([file.subarray(0, 4), Buffer.from([1, 6, 2, 120, 0]), file.subarray(4)])
  const extraRecord = encodeContainer("int", [1, 2, 3], { blockSize: 1 })
  for (const input of [extraMetadata, extraRecord]) {
    expect(() => decodeContainer(input, { limits })).toThrow("maxCollectionItems")
    await expect(streamRecords(input, limits)).rejects.toThrow("maxCollectionItems")
  }
})

it("closes a cancelled writer", async () => {
  let closed = false
  const source = async function*() {
    try {
      yield 1
      await new Promise(() => {})
    } finally {
      closed = true
    }
  }
  const writer = encodeContainerIterable("int", source(), { blockSize: 1 })
  await writer.next()
  await writer.next()
  await writer.return(undefined)
  expect(closed).toBe(true)
})
