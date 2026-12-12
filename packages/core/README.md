# @effect-avro/core

Native Avro runtime primitives and codecs for Effect v4 projects.

`@effect-avro/core` provides the lower-level runtime used by `@effect-avro/schema`. It handles Avro schema model types, named references, and binary encoding/decoding without depending on `avro-js`.

## Install

```sh
pnpm add @effect-avro/core effect
```

## Usage

```ts
import { decode, encode, parse } from "@effect-avro/core"

const schema = {
  type: "record",
  name: "Message",
  fields: [
    { name: "id", type: "long" },
    { name: "body", type: "string" },
    { name: "tags", type: { type: "array", items: "string" } }
  ]
} as const

const type = parse(schema)
const bytes = type.toUint8Array({ id: 1, body: "hello", tags: ["avro"] })
const message = type.fromUint8Array(bytes)

const encoded = encode(schema, message)
const decoded = decode(schema, encoded)
```

Reuse the codec returned by `parse` when processing many values with the same schema. The standalone `encode` and `decode` helpers compile on each call. Full decodes require exactly one datum. For concatenated data, pass the absolute offset returned by `decodePartial` into the next call. A zero-byte datum such as `null` leaves the offset unchanged, so use the record count when available.

## Features

- Avro schema model types
- Effect Schema values for Avro schema model types
- Native Avro binary encoder and decoder using platform-neutral `Uint8Array`
- Primitive, record, enum, array, map, union, bytes, fixed, and logical type schema support
- Named type, alias, namespace, and recursive reference handling
- Plain union values rather than wrapper objects
- Partial decode support for block-oriented readers
- `Effect.try` based `encodeEffect` and `decodeEffect` helpers
- Schema-backed `AvroError` tagged errors for `Effect.catchTag`

Decoding accepts `limits` in parse options. Defaults are 128 levels of nesting, 1,000,000 decoded values and collection items, 64 MiB of input/decoded bytes, and 16 MiB per block. Counts include structural values such as arrays and records. Set explicit nonnegative safe-integer limits for trusted larger inputs. A shared `DecodeBudget` can bound multiple `Type.decodePartial` calls; container readers share a budget across records and blocks.

## Schema validation

`parse` rejects conflicting definitions of the same full name, duplicate record fields, and duplicate enum symbols. Define a named type once and use its name or alias for subsequent references, including recursive fields. A registry dependency cycle may supply an identical copy of a top-level schema in `definitions`.

After collecting names and aliases from all definitions and the root, `parse` resolves every reference, including those in unused definitions. Forward references are allowed. Unknown names raise `AvroError` during compilation. A declared full name takes precedence over an alias with the same spelling.

Unions must contain at least one branch and cannot directly contain another union. Each primitive, array, or map type can appear only once, regardless of logical annotations, item types, or value types. Named branches must have distinct full names after resolving namespaces and aliases. Arrays and maps may contain unions.

## Long values

The codec represents Avro `long` values as JavaScript numbers. Encoding and decoding accept integers from `Number.MIN_SAFE_INTEGER` (−9,007,199,254,740,991) through `Number.MAX_SAFE_INTEGER` (9,007,199,254,740,991), inclusive. Values outside this range raise an `AvroError` to prevent precision loss.
