import * as Avro from "@effect-avro/core"
import { Schema } from "effect"
import { Buffer } from "node:buffer"
import { randomBytes } from "node:crypto"
import * as Zlib from "node:zlib"
import type { ContainerEncodeOptions } from "../index.js"
export type ContainerCodec = "null" | "deflate"

export class AvroContainerError extends Schema.TaggedError<AvroContainerError>()("AvroContainerError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect())
}) {}
export const magic = Buffer.from([0x4f, 0x62, 0x6a, 0x01])
export const schemaMetadataKey = "avro.schema"
export const codecMetadataKey = "avro.codec"
export const syncMarkerSize = 16

export const makeContainerWriter = <A>(schema: Avro.AvroSchema, options: ContainerEncodeOptions) => {
  const codec = options.codec ?? "null"
  const syncMarker = options.syncMarker === undefined ? randomBytes(syncMarkerSize) : toBuffer(options.syncMarker)
  if (syncMarker.length !== syncMarkerSize) throw avroContainerError(`Avro sync marker must be ${syncMarkerSize} bytes`)
  const blockSize = options.blockSize ?? 1000
  const maxBlockBytes = options.maxBlockBytes ?? Avro.defaultDecodeLimits.maxBlockBytes
  if (!Number.isSafeInteger(blockSize) || blockSize <= 0) throw avroContainerError("Invalid Avro block size")
  if (!Number.isSafeInteger(maxBlockBytes) || maxBlockBytes < 0) throw avroContainerError("Invalid Avro maxBlockBytes")
  const type = Avro.parse<A>(schema, options.parseOptions)
  const metadata = normalizeMetadata(options.metadata)
  metadata[schemaMetadataKey] = Buffer.from(JSON.stringify(schema), "utf8")
  metadata[codecMetadataKey] = Buffer.from(codec, "utf8")
  const header = new BinaryWriter()
  header.writeBuffer(magic)
  writeMetadata(metadata, header)
  header.writeBuffer(syncMarker)

  let chunks: Array<Buffer> = []
  let bytes = 0
  const flush = () => {
    const encoded = encodeBlock(codec, Buffer.concat(chunks))
    const writer = new BinaryWriter()
    writer.writeLong(chunks.length)
    writer.writeLong(encoded.length)
    writer.writeBuffer(encoded)
    writer.writeBuffer(syncMarker)
    chunks = []
    bytes = 0
    return writer.toBuffer()
  }
  function* append(value: A): Generator<Buffer> {
    const encoded = Buffer.from(type.toBuffer(value))
    if (encoded.length > maxBlockBytes) throw avroContainerError("Avro record exceeds maxBlockBytes")
    if (chunks.length > 0 && bytes + encoded.length > maxBlockBytes) yield flush()
    chunks.push(encoded)
    bytes += encoded.length
    if (chunks.length >= blockSize || bytes >= maxBlockBytes) yield flush()
  }
  function* finish(): Generator<Buffer> {
    if (chunks.length > 0) yield flush()
  }
  return { header: header.toBuffer(), append, finish }
}

const encodeBlock = (codec: ContainerCodec, block: Buffer): Buffer => {
  switch (codec) {
    case "null":
      return block
    case "deflate":
      return Zlib.deflateRawSync(block)
  }
}

export const decodeBlock = (
  codec: ContainerCodec,
  block: Buffer,
  maxOutputLength = Avro.defaultDecodeLimits.maxBlockBytes
): Buffer => {
  switch (codec) {
    case "null":
      if (block.length > maxOutputLength) throw avroContainerError("Avro block exceeds maxBlockBytes")
      return block
    case "deflate": {
      const inflated = Zlib.inflateRawSync(block, { maxOutputLength: Math.max(1, maxOutputLength) })
      if (inflated.length > maxOutputLength) throw avroContainerError("Avro block exceeds maxBlockBytes")
      return inflated
    }
  }
}

export const normalizeMetadata = (
  metadata: Record<string, Buffer | Uint8Array | string> = {}
): Record<string, Buffer> => {
  const out: Record<string, Buffer> = {}
  for (const [key, value] of Object.entries(metadata)) {
    setOwn(out, key, typeof value === "string" ? Buffer.from(value, "utf8") : toBuffer(value))
  }
  return out
}

export const writeMetadata = (metadata: Record<string, Buffer>, writer: BinaryWriter) => {
  const entries = Object.entries(metadata)
  if (entries.length > 0) {
    writer.writeLong(entries.length)
    for (const [key, value] of entries) {
      writer.writeString(key)
      writer.writeBytes(value)
    }
  }
  writer.writeLong(0)
}

export const countCollectionItems = (limit: number, name: "metadata" | "records") => {
  let remaining = limit
  return (count: number) => {
    if (count > remaining) throw avroContainerError(`Avro ${name} maxCollectionItems exceeded`)
    remaining -= count
  }
}

export const readMetadata = (reader: BinaryReader): Record<string, Buffer> => {
  const out: Record<string, Buffer> = {}
  const countMetadata = countCollectionItems(reader.budget.limits.maxCollectionItems, "metadata")
  while (true) {
    const count = reader.readLong()
    if (count === 0) {
      return out
    }
    const actualCount = count < 0 ? -count : count
    countMetadata(actualCount)
    const end = count < 0
      ? metadataBlockEnd(reader.readLong(), reader.offset, reader.budget.limits.maxBytes)
      : undefined
    for (let index = 0; index < actualCount; index++) {
      setOwn(out, reader.readString(), reader.readBytes())
    }
    if (end !== undefined && reader.offset !== end) throw avroContainerError("Metadata block size mismatch")
  }
}

export const metadataBlockEnd = (size: number, position: number, maxBytes: number): number => {
  if (size < 0 || size > maxBytes - position) throw avroContainerError("Invalid metadata block size")
  return position + size
}

const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true })

export const metadataText = (bytes: Buffer): string => {
  try {
    return utf8.decode(bytes)
  } catch (cause) {
    throw avroContainerError("Invalid UTF-8 in Avro container metadata", cause)
  }
}

export const parseMetadata = (metadata: Record<string, Buffer>) => {
  const schema = metadata[schemaMetadataKey]
  if (schema === undefined) throw avroContainerError("Avro object container is missing avro.schema metadata")
  const codec = metadata[codecMetadataKey]
  return {
    schema: parseSchema(metadataText(schema)),
    codec: codec === undefined ? "null" as const : parseCodec(metadataText(codec))
  }
}

const parseSchema = (text: string): Avro.AvroSchema => {
  try {
    return Schema.decodeUnknownSync(Avro.AvroSchema)(JSON.parse(text))
  } catch (error) {
    throw avroContainerError(`Unable to parse Avro object container schema: ${message(error)}`, error)
  }
}

const parseCodec = (codec: string): ContainerCodec => {
  if (codec === "null" || codec === "deflate") {
    return codec
  }
  throw avroContainerError(`Unsupported Avro object container codec ${JSON.stringify(codec)}`)
}

export class BinaryWriter {
  private readonly chunks: Array<Buffer> = []

  writeLong(value: number) {
    if (!Number.isSafeInteger(value)) {
      throw avroContainerError(`Avro long value is outside the JavaScript safe integer range: ${value}`)
    }
    let encoded = (BigInt(value) << 1n) ^ (BigInt(value) >> 63n)
    const bytes: Array<number> = []
    while ((encoded & ~0x7fn) !== 0n) {
      bytes.push(Number((encoded & 0x7fn) | 0x80n))
      encoded >>= 7n
    }
    bytes.push(Number(encoded))
    this.chunks.push(Buffer.from(bytes))
  }

  writeBuffer(value: Buffer) {
    this.chunks.push(value)
  }

  writeBytes(value: Buffer) {
    this.writeLong(value.length)
    this.writeBuffer(value)
  }

  writeString(value: string) {
    this.writeBytes(Buffer.from(value, "utf8"))
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.chunks)
  }
}

export class BinaryReader {
  readonly budget: Avro.DecodeBudget
  readonly buffer: Buffer
  offset = 0

  constructor(buffer: Buffer, budget = new Avro.DecodeBudget()) {
    this.budget = budget
    this.buffer = buffer
  }

  get done(): boolean {
    return this.offset === this.buffer.length
  }

  readLong(): number {
    let shift = 0n
    let value = 0n
    while (true) {
      const byte = this.readByte()
      value |= BigInt(byte & 0x7f) << shift
      if ((byte & 0x80) === 0) {
        break
      }
      shift += 7n
      if (shift > 63n) {
        throw avroContainerError("Invalid Avro variable-length integer")
      }
    }
    const decoded = (value >> 1n) ^ -(value & 1n)
    const number = Number(decoded)
    if (!Number.isSafeInteger(number)) {
      throw avroContainerError(`Decoded Avro long is outside the JavaScript safe integer range: ${decoded}`)
    }
    return number
  }

  readBytes(): Buffer {
    const size = this.readLong()
    if (size < 0) {
      throw avroContainerError(`Invalid negative bytes length ${size}`)
    }
    return this.readFixed(size)
  }

  readString(): string {
    return metadataText(this.readBytes())
  }

  readFixed(size: number): Buffer {
    this.ensure(size)
    const value = this.buffer.subarray(this.offset, this.offset + size)
    this.offset += size
    return value
  }

  private readByte(): number {
    this.ensure(1)
    return this.buffer[this.offset++]
  }

  private ensure(bytes: number) {
    if (this.offset + bytes > this.buffer.length) {
      throw avroContainerError("Truncated Avro object container data")
    }
  }
}

export const toBuffer = (value: Buffer | Uint8Array): Buffer =>
  Buffer.isBuffer(value) ? value : Buffer.from(value.buffer, value.byteOffset, value.byteLength)

export const avroContainerError = (message: string, cause?: unknown): AvroContainerError =>
  cause === undefined ? new AvroContainerError({ message }) : new AvroContainerError({ message, cause })

export const message = (error: unknown): string => error instanceof Error ? error.message : String(error)

export const setOwn = <A>(object: Record<string, A>, key: string, value: A): void => {
  Object.defineProperty(object, key, { value, enumerable: true, writable: true, configurable: true })
}
