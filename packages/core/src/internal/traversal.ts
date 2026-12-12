import type { BinaryReader, BinaryWriter } from "./binary.js"
import { type FieldNode, type Node, resolveNode } from "./compiler.js"
import { avroError } from "./errors.js"

export const readNode = (inputNode: Node, reader: BinaryReader): unknown => {
  reader.budget.enter()
  try {
    const node = resolveNode(inputNode)
    switch (node._tag) {
      case "null":
        return null
      case "boolean": {
        const value = reader.readByte()
        if (value !== 0 && value !== 1) throw avroError(`Invalid Avro boolean byte: ${value}`)
        return value === 1
      }
      case "int": {
        const value = reader.readLong()
        if (!isAvroInt(value)) throw avroError(`Avro int is outside the signed 32-bit range: ${value}`)
        return value
      }
      case "long":
        return reader.readLong()
      case "float":
        return reader.readFloat()
      case "double":
        return reader.readDouble()
      case "bytes":
        return reader.readBytes()
      case "string":
        return reader.readString()
      case "fixed":
        return reader.readFixed(node.size)
      case "enum": {
        const index = reader.readLong()
        const symbol = node.symbols[index]
        if (symbol === undefined) {
          throw avroError(`Invalid enum index ${index} for ${node.name}`)
        }
        return symbol
      }
      case "array": {
        const out: Array<unknown> = []
        readBlocks(reader, (count) => {
          for (let index = 0; index < count; index++) {
            out.push(readNode(node.item, reader))
          }
        })
        return out
      }
      case "map": {
        const out: Record<string, unknown> = {}
        readBlocks(reader, (count) => {
          for (let index = 0; index < count; index++) {
            setOwn(out, reader.readString(), readNode(node.value, reader))
          }
        })
        return out
      }
      case "record": {
        const out: Record<string, unknown> = {}
        for (const field of node.fields) {
          const item = readNode(field.node, reader)
          if (!field.omitNull || item !== null) setOwn(out, field.name, item)
        }
        if (reader.restoreTags && typeof node.schema["x-effect-tag"] === "string") {
          out._tag = node.schema["x-effect-tag"]
        }
        return out
      }
      case "union": {
        const index = reader.readLong()
        const branch = node.branches[index]
        if (branch === undefined) {
          throw avroError(`Invalid union branch index ${index}`)
        }
        return readNode(branch, reader)
      }
    }
  } finally {
    reader.budget.leave()
  }
}

export const writeNode = (node: Node, value: unknown, writer: BinaryWriter): void => {
  node = resolveNode(node)
  switch (node._tag) {
    case "null":
      if (value !== null) {
        throw expected(node, value)
      }
      return
    case "boolean":
      if (typeof value !== "boolean") {
        throw expected(node, value)
      }
      writer.writeByte(value ? 1 : 0)
      return
    case "int":
      if (!isAvroInt(value)) {
        throw expected(node, value)
      }
      writer.writeLong(value)
      return
    case "long":
      if (!Number.isSafeInteger(value)) {
        throw expected(node, value)
      }
      writer.writeLong(value as number)
      return
    case "float":
      if (typeof value !== "number") {
        throw expected(node, value)
      }
      writer.writeFloat(value)
      return
    case "double":
      if (typeof value !== "number") {
        throw expected(node, value)
      }
      writer.writeDouble(value)
      return
    case "bytes":
      writer.writeBytes(toBuffer(value, "bytes"))
      return
    case "fixed":
      writer.writeFixed(toBuffer(value, node.name), node.size)
      return
    case "string":
      if (typeof value !== "string") {
        throw expected(node, value)
      }
      writer.writeString(value)
      return
    case "enum": {
      if (typeof value !== "string") {
        throw expected(node, value)
      }
      const index = node.symbols.indexOf(value)
      if (index === -1) {
        throw expected(node, value)
      }
      writer.writeLong(index)
      return
    }
    case "array":
      if (!Array.isArray(value)) {
        throw expected(node, value)
      }
      if (value.length > 0) {
        writer.writeLong(value.length)
        for (const item of value) {
          writeNode(node.item, item, writer)
        }
      }
      writer.writeLong(0)
      return
    case "map": {
      if (!isRecordLike(value)) {
        throw expected(node, value)
      }
      const entries = Object.entries(value)
      if (entries.length > 0) {
        writer.writeLong(entries.length)
        for (const [key, item] of entries) {
          writer.writeString(key)
          writeNode(node.value, item, writer)
        }
      }
      writer.writeLong(0)
      return
    }
    case "record": {
      if (!isRecordLike(value)) {
        throw expected(node, value)
      }
      for (const field of node.fields) {
        writeNode(field.node, recordFieldValue(field, value), writer)
      }
      return
    }
    case "union": {
      const index = node.branches.findIndex((branch) => matchesNode(branch, value))
      if (index === -1) {
        throw expected(node, value)
      }
      writer.writeLong(index)
      writeNode(node.branches[index], value, writer)
      return
    }
  }
}

const recordFieldValue = (field: FieldNode, value: Record<string, unknown>): unknown => {
  if (!Object.hasOwn(value, field.name)) return field.defaultValue
  const item = value[field.name]
  return field.undefinedAsNull && item === undefined ? null : item
}

export const matchesNode = (node: Node, value: unknown, active = new Map<Node, Set<unknown>>()): boolean => {
  node = resolveNode(node)
  // Track only the active path so sibling fields can share a value without forming a cycle.
  const values = active.get(node) ?? new Set<unknown>()
  if (values.has(value)) return false
  active.set(node, values)
  values.add(value)
  try {
    switch (node._tag) {
      case "null":
        return value === null
      case "boolean":
        return typeof value === "boolean"
      case "int":
        return isAvroInt(value)
      case "long":
        return Number.isSafeInteger(value)
      case "float":
      case "double":
        return typeof value === "number"
      case "bytes":
        return value instanceof Uint8Array
      case "fixed":
        return value instanceof Uint8Array && value.byteLength === node.size
      case "string":
        return typeof value === "string"
      case "enum":
        return typeof value === "string" && node.symbols.includes(value)
      case "array":
        return Array.isArray(value) && value.every((item) => matchesNode(node.item, item, active))
      case "map":
        return isRecordLike(value) && Object.values(value).every((item) => matchesNode(node.value, item, active))
      case "record": {
        const keys = node.effectKeys
        return isRecordLike(value) &&
          tagMatches(node, value) &&
          (keys === undefined || Object.keys(value).every((key) => keys.has(key))) &&
          node.fields.every((field) =>
            (Object.hasOwn(value, field.name) || field.hasDefault) &&
            matchesNode(field.node, recordFieldValue(field, value), active)
          )
      }
      case "union":
        return node.branches.some((branch) => matchesNode(branch, value, active))
    }
  } finally {
    values.delete(value)
  }
}

const tagMatches = (node: Extract<Node, { readonly _tag: "record" }>, value: Record<string, unknown>) => {
  const tag = node.schema["x-effect-tag"]
  return typeof tag !== "string" || value._tag === tag
}

const readBlocks = (reader: BinaryReader, read: (count: number) => void) => {
  let total = 0
  while (true) {
    const count = reader.readLong()
    if (count === 0) return
    const actualCount = Math.abs(count)
    reader.budget.collection(actualCount, total)
    total += actualCount
    if (count < 0) {
      const size = reader.readLong()
      if (size < 0 || size > reader.budget.limits.maxBlockBytes || size > reader.buffer.length - reader.offset) {
        throw avroError("Invalid or oversized Avro collection block")
      }
      const end = reader.offset + size
      read(actualCount)
      if (reader.offset !== end) throw avroError("Avro collection block size mismatch")
    } else read(actualCount)
  }
}

const toBuffer = (value: unknown, label: string): Uint8Array => {
  if (value instanceof Uint8Array) {
    return value
  }
  throw avroError(`Expected ${label} to be Uint8Array`)
}

const expected = (node: Node, value: unknown) => avroError(`Expected Avro ${node._tag}, got ${formatValue(value)}`)

const isRecordLike = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value) && !ArrayBuffer.isView(value)

const isAvroInt = (value: unknown): value is number =>
  typeof value === "number" && Number.isInteger(value) && value >= -2147483648 && value <= 2147483647

const setOwn = <A>(object: Record<string, A>, key: string, value: A): void => {
  Object.defineProperty(object, key, { value, enumerable: true, writable: true, configurable: true })
}

const formatValue = (value: unknown): string => {
  try {
    return JSON.stringify(value, (_, item) => typeof item === "bigint" ? `${item}n` : item) ?? String(value)
  } catch {
    return Object.prototype.toString.call(value)
  }
}
