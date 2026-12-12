import { expect, it } from "@effect/vitest"
import { buffer } from "node:stream/consumers"
import { decodeContainer, decodeContainerRecords, encodeContainer, encodeContainerIterable } from "../src/index.js"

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
