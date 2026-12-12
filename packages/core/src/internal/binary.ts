import { DecodeBudget } from "./budget.js"
import { avroError } from "./errors.js"

const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true })

export class BinaryWriter {
  private buffer = new Uint8Array(64)
  private offset = 0
  private view: DataView | undefined

  private reserve(size: number) {
    const end = this.offset + size
    if (end <= this.buffer.length) return
    const next = new Uint8Array(Math.max(end, this.buffer.length * 2))
    next.set(this.buffer)
    this.buffer = next
    this.view = undefined
  }

  writeByte(byte: number) {
    this.reserve(1)
    this.buffer[this.offset++] = byte
  }

  writeLong(value: number) {
    // Zigzag fits in an unsigned word for signed 32-bit inputs.
    if ((value | 0) === value) {
      let encoded = ((value << 1) ^ (value >> 31)) >>> 0
      while (encoded >= 128) {
        this.writeByte((encoded & 127) | 128)
        encoded >>>= 7
      }
      this.writeByte(encoded)
      return
    }
    if (!Number.isSafeInteger(value)) {
      throw avroError(`Avro long value is outside the JavaScript safe integer range: ${value}`)
    }
    // Larger safe integers can require 54 bits after zigzag encoding.
    const long = BigInt(value)
    let encoded = (long << 1n) ^ (long >> 63n)
    while (encoded >= 128n) {
      this.writeByte(Number(encoded & 127n) | 128)
      encoded >>= 7n
    }
    this.writeByte(Number(encoded))
  }

  writeFloat(value: number) {
    this.reserve(4)
    this.view ??= new DataView(this.buffer.buffer)
    this.view.setFloat32(this.offset, value, true)
    this.offset += 4
  }

  writeDouble(value: number) {
    this.reserve(8)
    this.view ??= new DataView(this.buffer.buffer)
    this.view.setFloat64(this.offset, value, true)
    this.offset += 8
  }

  writeBytes(value: Uint8Array) {
    this.writeLong(value.length)
    this.writeFixed(value, value.length)
  }

  writeFixed(value: Uint8Array, size: number) {
    if (value.length !== size) {
      throw avroError(`Expected fixed value of size ${size}, got ${value.length}`)
    }
    this.reserve(size)
    this.buffer.set(value, this.offset)
    this.offset += size
  }

  writeString(value: string) {
    this.writeBytes(textEncoder.encode(value))
  }

  toUint8Array(): Uint8Array {
    // Return an exact-sized backing buffer, including for empty values.
    return this.offset === this.buffer.length ? this.buffer : this.buffer.slice(0, this.offset)
  }
}

export class BinaryReader {
  readonly restoreTags: boolean
  readonly budget: DecodeBudget
  readonly buffer: Uint8Array
  offset: number

  constructor(buffer: Uint8Array, offset = 0, restoreTags = false, budget = new DecodeBudget()) {
    this.restoreTags = restoreTags
    this.budget = budget
    if (!Number.isSafeInteger(offset) || offset < 0 || offset > buffer.length) {
      throw avroError(`Invalid Avro decode offset ${offset}`)
    }
    if (buffer.length > budget.limits.maxBytes) throw avroError("Avro decode maxBytes exceeded")
    this.buffer = buffer
    this.offset = offset
  }

  get done(): boolean {
    return this.offset === this.buffer.length
  }

  readByte(): number {
    this.ensure(1)
    return this.buffer[this.offset++]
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
        throw avroError("Invalid Avro variable-length integer")
      }
    }
    const decoded = (value >> 1n) ^ -(value & 1n)
    const number = Number(decoded)
    if (!Number.isSafeInteger(number)) {
      throw avroError(`Decoded Avro long is outside the JavaScript safe integer range: ${decoded}`)
    }
    return number
  }

  readFloat(): number {
    this.ensure(4)
    const value = new DataView(this.buffer.buffer, this.buffer.byteOffset + this.offset, 4).getFloat32(0, true)
    this.offset += 4
    return value
  }

  readDouble(): number {
    this.ensure(8)
    const value = new DataView(this.buffer.buffer, this.buffer.byteOffset + this.offset, 8).getFloat64(0, true)
    this.offset += 8
    return value
  }

  readBytes(): Uint8Array {
    const length = this.readLong()
    if (length < 0) {
      throw avroError(`Invalid negative bytes length ${length}`)
    }
    return this.readFixed(length)
  }

  readFixed(size: number): Uint8Array {
    this.ensure(size)
    const value = this.buffer.subarray(this.offset, this.offset + size)
    this.offset += size
    return value
  }

  readString(): string {
    const bytes = this.readBytes()
    try {
      return textDecoder.decode(bytes)
    } catch (cause) {
      throw avroError("Invalid UTF-8 in Avro string", cause)
    }
  }

  private ensure(bytes: number) {
    if (!Number.isSafeInteger(bytes) || bytes < 0) throw avroError(`Invalid Avro read size ${bytes}`)
    this.budget.consumeBytes(bytes)
    if (this.offset + bytes > this.buffer.length) {
      throw avroError("Truncated Avro buffer")
    }
  }
}
