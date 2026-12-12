# @effect-avro/node

Node.js Avro object container file helpers for `@effect-avro/core`.

The default `AvroNode.layer` is Node-specific and provides the Effect `FileSystem.FileSystem` service with `node:fs/promises`. Use `AvroNode.layerNoDeps` when an application wants to provide its own filesystem implementation.

## Install

```sh
pnpm add @effect-avro/node @effect-avro/core effect
```

## Usage

```ts
import { AvroNode, decodeContainer, encodeContainer, readFile, writeFile } from "@effect-avro/node"
import { Effect } from "effect"

const schema = {
  type: "record",
  name: "Event",
  fields: [{ name: "id", type: "long" }]
} as const

const file = encodeContainer(schema, [{ id: 1 }, { id: 2 }])
const decoded = decodeContainer(file)

const program = Effect.gen(function*() {
  yield* writeFile("events.avro", schema, [{ id: 1 }, { id: 2 }])
  return yield* readFile("events.avro")
}).pipe(
  Effect.provide(AvroNode.layer)
)
```

## Features

- Effect service and layer API via `AvroNode`.
- Effect Schema values for container encode options and typed container files.
- Avro object container file header, metadata, sync marker, and block handling.
- `null` and raw `deflate` codecs.
- Node-backed default filesystem layer plus `AvroNode.layerNoDeps` for custom runtimes and tests.
- Async iterable reader for Node streams.
- Schema-backed `AvroContainerError` tagged errors for `Effect.catchTag`.

Decoding accepts `limits` in parse options. Defaults are 128 levels of nesting, 1,000,000 decoded values and collection items, 64 MiB of input/decoded bytes, and 16 MiB per block. Counts include structural values such as arrays and records. Set explicit nonnegative safe-integer limits for trusted larger inputs. A shared `DecodeBudget` can bound multiple `Type.decodePartial` calls; container readers share a budget across records and blocks.

Both `encodeContainer` and `encodeContainerIterable` split blocks at `blockSize` (1,000 records by default) or `maxBlockBytes` (16 MiB before compression). A record that cannot fit in a block raises `AvroContainerError`. A zero byte limit permits only zero-byte records such as Avro `null`. If you raise the writer limit, set the reader’s `limits.maxBlockBytes` accordingly.

Both readers apply `limits.maxCollectionItems` separately to the entire metadata map (including `avro.schema` and `avro.codec` when present) and to the total record count across all blocks.

For bounded streaming, consume `decodeContainerRecords(input, parseOptions, signal?)` or use `decodeContainerEvents` to receive the header as well. `encodeContainerIterable(schema, values, options)` accepts sync/async values and yields a header followed by completed blocks with backpressure. Memory depends on the input chunk, one block, and the largest encoded record, not the complete archive. Increase the total `limits.maxBytes`/`maxValues` explicitly when processing trusted large archives.

The whole-file helpers still collect their results for convenience. `readContainerIterable` now parses incrementally and closes its source on Effect interruption. Breaking out of a streaming loop closes the upstream iterator. An arbitrary source awaiting an uncancellable operation may finish its own cleanup later; interruption requests `return()` without waiting indefinitely.

Both readers validate sized metadata blocks, UTF-8 keys and the embedded schema and codec. Custom metadata values remain opaque bytes. The result type parameter is supplied by the caller. Use a domain schema to validate decoded values when their type is unknown.
