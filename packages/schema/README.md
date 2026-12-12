# @effect-avro/schema

Effect Schema <-> Avro schema compiler and binary codec for Effect v4.

This package connects Effect Schema v4 with the native Avro runtime from `@effect-avro/core`.

## Install

```sh
pnpm add @effect-avro/schema effect
```

## Usage

```ts
import { avro, fromAvroSchema, Long, toAvroSchema } from "@effect-avro/schema"
import { Schema } from "effect"

class User extends Schema.Class<User>("User")({
  id: Long,
  name: Schema.String
}) {}

const avroJson = toAvroSchema(User)

const UserAvro = avro(User)
const encode = Schema.encodeSync(UserAvro)
const decode = Schema.decodeUnknownSync(UserAvro)

const buffer = encode(new User({ id: 1, name: "Ada" }))
const user = decode(buffer)

const Imported = fromAvroSchema(avroJson)
```

## Features

- Compile Effect Schema v4 ASTs to Avro JSON schemas
- Build Effect schemas from Avro JSON schemas
- Re-export schema-backed Avro model definitions from `@effect-avro/core`
- Produce a `Schema.Codec<A, Uint8Array>` for Avro binary payloads
- Support records, enums, arrays, maps, unions, nullable fields, recursive references, bytes, fixed values, and logical type annotations
- Omit tagged class `_tag` fields from Avro records while restoring them after decoding
- Schema-backed internal conversion errors for consistent Effect error reporting

Imported schemas retain their original Avro definitions and metadata when recompiled or embedded. Avro field defaults do not make fields optional in the imported Effect schema.

When a schema contains a union with two or more non-null branches, `avro` checks the entire value for excess record properties. This prevents a narrower branch from silently dropping fields belonging to a wider branch. Use tagged records when different alternatives have identical field shapes and you need to preserve their identity.

Pass `limits` to `avro(schema, { limits })` or `compileAvro` to configure the core decode budgets, including trusted inputs larger than the default limits.
