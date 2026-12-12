import * as Avro from "@effect-avro/core"
import { Context, Effect, FileSystem, Layer, PlatformError, Schema } from "effect"
import { Buffer } from "node:buffer"
import * as Fs from "node:fs/promises"

import {
  AvroContainerError,
  avroContainerError,
  BinaryReader,
  type ContainerCodec,
  countCollectionItems,
  decodeBlock,
  magic,
  makeContainerWriter,
  parseMetadata,
  readMetadata,
  syncMarkerSize
} from "./internal/container.js"
import { type ContainerHeader, decodeContainerEvents } from "./stream.js"
export { AvroContainerError } from "./internal/container.js"
export type { ContainerCodec } from "./internal/container.js"
export { decodeContainerEvents, decodeContainerRecords, encodeContainerIterable } from "./stream.js"
export type { ContainerEvent, ContainerHeader } from "./stream.js"

const ContainerEncodeOptionsBase = Schema.Struct({
  codec: Schema.optionalKey(Schema.Literals(["null", "deflate"])),
  metadata: Schema.optionalKey(Schema.Record(
    Schema.String,
    Schema.Union([Schema.Uint8Array, Schema.String])
  )),
  syncMarker: Schema.optionalKey(Schema.Uint8Array),
  blockSize: Schema.optionalKey(Schema.Number),
  maxBlockBytes: Schema.optionalKey(Schema.Number),
  parseOptions: Schema.optionalKey(Avro.ParseOptions)
})
export const ContainerEncodeOptions = ContainerEncodeOptionsBase
export type ContainerEncodeOptions = Omit<typeof ContainerEncodeOptionsBase.Type, "metadata" | "syncMarker"> & {
  readonly metadata?: Record<string, Buffer | Uint8Array | string>
  readonly syncMarker?: Buffer | Uint8Array
}

export const ContainerFile = <A>(value: Schema.Schema<A>) =>
  Schema.Struct({
    schema: Avro.AvroSchema,
    codec: Schema.Literals(["null", "deflate"]),
    metadata: Schema.Record(Schema.String, Schema.Uint8Array),
    syncMarker: Schema.Uint8Array,
    values: Schema.Array(value)
  })

export type ContainerFile<A = unknown> = {
  readonly schema: Avro.AvroSchema
  readonly codec: ContainerCodec
  readonly metadata: Record<string, Buffer>
  readonly syncMarker: Buffer
  readonly values: ReadonlyArray<A>
}

export interface AvroNodeService {
  readonly writeContainerFile: <A>(
    path: string,
    schema: Avro.AvroSchema,
    values: Iterable<A>,
    options?: ContainerEncodeOptions
  ) => Effect.Effect<void, AvroContainerError | PlatformError.PlatformError>
  readonly readContainerFile: <A = unknown>(
    path: string,
    options?: Avro.ParseOptions
  ) => Effect.Effect<ContainerFile<A>, AvroContainerError | PlatformError.PlatformError>
  readonly readContainerIterable: <A = unknown>(
    input: AsyncIterable<Buffer | Uint8Array>,
    options?: Avro.ParseOptions
  ) => Effect.Effect<ContainerFile<A>, AvroContainerError>
}

export const nodeFileSystemLayer: Layer.Layer<FileSystem.FileSystem> = FileSystem.layerNoop({
  readFile: (path) =>
    Effect.tryPromise({
      try: () => Fs.readFile(path),
      catch: (error) => nodePlatformError("readFile", path, error)
    }),
  writeFile: (path, data) =>
    Effect.tryPromise({
      try: () => Fs.writeFile(path, data),
      catch: (error) => nodePlatformError("writeFile", path, error)
    })
})

export class AvroNode extends Context.Service<AvroNode, AvroNodeService>()(
  "@effect-avro/node/AvroNode"
) {
  static readonly layerNoDeps: Layer.Layer<AvroNode, never, FileSystem.FileSystem> = Layer.effect(
    AvroNode,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      return AvroNode.of(makeAvroNode(fs))
    })
  )

  static readonly layer: Layer.Layer<AvroNode> = this.layerNoDeps.pipe(
    Layer.provide(nodeFileSystemLayer)
  )
}

/** Encode a complete object container in memory. Use encodeContainerIterable for incremental output. */
export const encodeContainer = <A>(
  schema: Avro.AvroSchema,
  values: Iterable<A>,
  options: ContainerEncodeOptions = {}
): Buffer => {
  const writer = makeContainerWriter<A>(schema, options)
  const chunks = [writer.header]
  for (const value of values) chunks.push(...writer.append(value))
  chunks.push(...writer.finish())
  return Buffer.concat(chunks)
}

/** Read all blocks using the embedded writer schema and one shared decode budget. A is a caller-supplied type. */
export const decodeContainer = <A = unknown>(
  input: Buffer | Uint8Array,
  options?: Avro.ParseOptions
): ContainerFile<A> => {
  const budget = new Avro.DecodeBudget(options?.limits)
  if (input.length > budget.limits.maxBytes) throw avroContainerError("Avro decode maxBytes exceeded")
  const reader = new BinaryReader(Buffer.from(input), budget)
  const actualMagic = reader.readFixed(magic.length)
  if (!actualMagic.equals(magic)) {
    throw avroContainerError("Invalid Avro object container magic header")
  }
  const metadata = readMetadata(reader)
  const { schema, codec } = parseMetadata(metadata)
  const syncMarker = reader.readFixed(syncMarkerSize)
  const type = Avro.parse<A>(schema, options)
  const values: Array<A> = []

  const countRecords = countCollectionItems(budget.limits.maxCollectionItems, "records")
  while (!reader.done) {
    const count = reader.readLong()
    if (count <= 0) {
      throw avroContainerError(`Invalid Avro object container block count ${count}`)
    }
    countRecords(count)
    budget.collection(count)
    const size = reader.readLong()
    if (size < 0 || size > budget.limits.maxBytes) {
      throw avroContainerError(`Invalid Avro object container block size ${size}`)
    }
    const compressedBlock = reader.readFixed(size)
    const block = decodeBlock(codec, compressedBlock, budget.limits.maxBlockBytes)
    let offset = 0
    for (let index = 0; index < count; index++) {
      const decoded = type.decodePartial(block, offset, budget)
      values.push(decoded.value)
      offset = decoded.offset
    }
    if (offset !== block.length) {
      throw avroContainerError("Avro object container block contains trailing bytes")
    }
    const blockSyncMarker = reader.readFixed(syncMarkerSize)
    if (!blockSyncMarker.equals(syncMarker)) {
      throw avroContainerError("Avro object container sync marker mismatch")
    }
  }

  return {
    schema,
    codec,
    metadata,
    syncMarker,
    values
  }
}

/** Write a complete container through the current Effect filesystem. */
export const writeContainerFile: <A>(
  path: string,
  schema: Avro.AvroSchema,
  values: Iterable<A>,
  options?: ContainerEncodeOptions
) => Effect.Effect<void, AvroContainerError | PlatformError.PlatformError, FileSystem.FileSystem> = Effect.fnUntraced(
  function*<A>(path: string, schema: Avro.AvroSchema, values: Iterable<A>, options?: ContainerEncodeOptions) {
    const fs = yield* FileSystem.FileSystem
    yield* makeAvroNode(fs).writeContainerFile(path, schema, values, options)
  }
)

// Inferred without a contextual type so that `A` (which only appears in the
// return type) survives `Effect.fnUntraced`.
const readContainerFileWithFileSystem = Effect.fnUntraced(
  function*<A = unknown>(path: string, options?: Avro.ParseOptions) {
    const fs = yield* FileSystem.FileSystem
    return yield* makeAvroNode(fs).readContainerFile<A>(path, options)
  }
)

/** Read a complete file through the current Effect filesystem and decode its embedded schema. */
export const readContainerFile: <A = unknown>(
  path: string,
  options?: Avro.ParseOptions
) => Effect.Effect<ContainerFile<A>, AvroContainerError | PlatformError.PlatformError, FileSystem.FileSystem> =
  readContainerFileWithFileSystem

/** Collect all records from a chunked input. Use decodeContainerRecords for bounded consumption. */
export const readContainerIterable = <A = unknown>(
  input: AsyncIterable<Buffer | Uint8Array>,
  options?: Avro.ParseOptions
) =>
  Effect.tryPromise({
    try: async (signal) => {
      let header: ContainerHeader | undefined
      const values: Array<A> = []
      for await (const event of decodeContainerEvents<A>(input, options, signal)) {
        if (event._tag === "Header") header = event.header
        else values.push(event.value)
      }
      if (header === undefined) throw avroContainerError("Missing Avro container header")
      return { ...header, values }
    },
    catch: (error) =>
      error instanceof AvroContainerError
        ? error
        : avroContainerError(`Unable to read Avro container stream: ${message(error)}`, error)
  })

const readContainerFileFrom = (fs: FileSystem.FileSystem) =>
  Effect.fnUntraced(function*<A = unknown>(path: string, options?: Avro.ParseOptions) {
    const bytes = yield* fs.readFile(path)
    return yield* Effect.try({
      try: () => decodeContainer<A>(bytes, options),
      catch: (error) =>
        error instanceof AvroContainerError
          ? error
          : avroContainerError(`Unable to decode Avro container file: ${message(error)}`, error)
    })
  })

/** Bind file operations to the supplied filesystem for use without an Effect layer. */
export const makeAvroNode = (fs: FileSystem.FileSystem): AvroNodeService => ({
  writeContainerFile: Effect.fnUntraced(function*(path, schema, values, options) {
    const bytes = yield* Effect.try({
      try: () => encodeContainer(schema, values, options),
      catch: (error) => avroContainerError(`Unable to encode Avro container file: ${message(error)}`, error)
    })
    yield* fs.writeFile(path, bytes)
  }),
  readContainerFile: readContainerFileFrom(fs),
  readContainerIterable
})

export const writeFile = <A>(
  path: string,
  schema: Avro.AvroSchema,
  values: Iterable<A>,
  options?: ContainerEncodeOptions
): Effect.Effect<void, AvroContainerError | PlatformError.PlatformError, AvroNode> =>
  AvroNode.use((node) => node.writeContainerFile(path, schema, values, options))

export const readFile = <A = unknown>(
  path: string,
  options?: Avro.ParseOptions
): Effect.Effect<ContainerFile<A>, AvroContainerError | PlatformError.PlatformError, AvroNode> =>
  AvroNode.use((node) => node.readContainerFile<A>(path, options))

export const readIterable = <A = unknown>(
  input: AsyncIterable<Buffer | Uint8Array>,
  options?: Avro.ParseOptions
): Effect.Effect<ContainerFile<A>, AvroContainerError, AvroNode> =>
  AvroNode.use((node) => node.readContainerIterable<A>(input, options))

const nodePlatformError = (method: string, path: string | URL, cause: unknown) =>
  PlatformError.systemError({
    _tag: "Unknown",
    module: "FileSystem",
    method,
    pathOrDescriptor: String(path),
    cause
  })

const message = (error: unknown): string => error instanceof Error ? error.message : String(error)
