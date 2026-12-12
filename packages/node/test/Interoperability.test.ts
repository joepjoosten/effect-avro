import { expect, it } from "@effect/vitest"
import { decodeContainer, decodeContainerRecords, encodeContainer } from "../src/index.js"

// Apache Avro Python 1.12.2 DataFileWriter, sync_marker = bytes(range(16)), sync after each string.
const marker = "000102030405060708090a0b0c0d0e0f"
const prefix = "4f626a0104146176726f2e636f646563"
const schema = "166176726f2e736368656d611022737472696e672200"
const files = [
  [prefix + "086e756c6c" + schema, "02040241", "020e0ce4b896e7958c", "020200", ""],
  [prefix + "0e6465666c617465" + schema, "020e63720400004700", "0218e379b263daf3a93d00100e04", "020c630000000100", ""]
]

async function* split(file: Buffer) {
  for (const byte of file) yield Uint8Array.of(byte)
}

const stream = async (file: Buffer) => {
  const values = []
  for await (const datum of decodeContainerRecords(split(file))) values.push(datum)
  return values
}

it("reads Apache Avro null and deflate files one byte at a time", async () => {
  for (const parts of files) {
    const file = Buffer.from(parts.join(marker), "hex")
    const expected = ["A", "世界", ""]
    expect(decodeContainer(file).values).toEqual(expected)
    expect(await stream(file)).toEqual(expected)
  }
})

it("rejects malformed metadata, truncated data and mismatched sync markers in both readers", async () => {
  const file = encodeContainer("int", [1], { syncMarker: Buffer.alloc(16) })
  const withMetadata = (...bytes: Array<number>) =>
    Buffer.concat([file.subarray(0, 4), Buffer.from(bytes), file.subarray(4)])
  const brokenSync = Buffer.from(file)
  brokenSync[brokenSync.length - 1] = 1
  const badSchema = Buffer.from(file)
  badSchema.write("false", file.indexOf("\"int\""))
  for (
    const [invalid, reason] of [
      [withMetadata(1, 1, 2, 120, 0), "Invalid metadata block size"],
      [withMetadata(1, 4, 2, 120, 0), "Metadata block size mismatch"],
      [withMetadata(2, 2, 255, 0), "Invalid UTF-8"],
      [badSchema, "Unable to parse"],
      [file.subarray(0, -1), "Truncated"],
      [brokenSync, "sync marker mismatch"]
    ] as const
  ) {
    expect(() => decodeContainer(invalid)).toThrow(reason)
    await expect(stream(invalid)).rejects.toThrow(reason)
  }
})

it("validates embedded schemas without losing wrapped logical definitions", async () => {
  const schema = { type: { type: "fixed", name: "Amount", size: 2 }, logicalType: "decimal", precision: 2 } as const
  const values = [Buffer.from([0, 5])]
  const file = encodeContainer(schema, values)
  expect(decodeContainer(file)).toMatchObject({ schema, values })
  expect(await stream(file)).toEqual(values)
})
