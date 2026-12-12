# @effect-avro

Effect v4 packages for working with Apache Avro schemas and binary data.

This repository publishes five packages under the `@effect-avro` npm scope:

| Package                        | Purpose                                                                                            |
| ------------------------------ | -------------------------------------------------------------------------------------------------- |
| `@effect-avro/core`            | Native Avro schema model plus binary encoder/decoder.                                              |
| `@effect-avro/schema`          | Effect Schema v4 to Avro compiler, Avro to Effect Schema importer, and `Schema.Codec` integration. |
| `@effect-avro/schema-registry` | Confluent Schema Registry client and wire framing.                                                 |
| `@effect-avro/kafka`           | Kafka key/value serializers and deserializers.                                                     |
| `@effect-avro/node`            | Node.js Avro object-container file helpers.                                                        |

The packages target Effect v4. The workspace tests against `effect@4.2.1`.

## Guides

- [Choose the wire format and understand runtime validation](./docs/compatibility.md)
- [Map Effect types, optional fields and unions](./docs/schema-mapping.md)
- [Read older messages and evolve a registered schema](./docs/schema-evolution.md)
- [Set decode limits for data and containers](./docs/decoding-limits.md)
- [Run interoperability tests and benchmarks](./docs/interoperability.md)

## Install

Use `@effect-avro/schema` when you want Effect Schema integration:

```sh
pnpm add @effect-avro/schema effect
```

Use `@effect-avro/core` directly when you only need Avro binary encoding and decoding:

```sh
pnpm add @effect-avro/core effect
```

Use the companion packages when integrating with Schema Registry, Kafka, or Node object-container files:

```sh
pnpm add @effect-avro/schema-registry @effect-avro/kafka @effect-avro/node effect
```

## Effect Schema Codec

```ts
import { avro, Long } from "@effect-avro/schema"
import { Schema } from "effect"

class User extends Schema.Class<User>("User")({
  id: Long,
  name: Schema.String
}) {}

const UserAvro = avro(User)
const encode = Schema.encodeSync(UserAvro)
const decode = Schema.decodeUnknownSync(UserAvro)

const buffer = encode(new User({ id: 1, name: "Ada" }))
const user = decode(buffer)
```

`@effect-avro/schema` can:

- compile Effect Schema v4 schemas to Avro JSON schemas
- import Avro JSON schemas as Effect schemas
- encode and decode Avro binary buffers through the native `@effect-avro/core` runtime
- handle records, enums, arrays, maps, unions, nullable fields, recursive named references, bytes, fixed values, and logical type annotations
- omit `_tag` literal fields from Avro records and restore them after decoding tagged Effect unions

## Native Avro Runtime

```ts
import { decode, encode } from "@effect-avro/core"

const schema = {
  type: "record",
  name: "Event",
  fields: [
    { name: "id", type: "long" },
    { name: "name", type: "string" }
  ]
} as const

const bytes = encode(schema, { id: 1, name: "created" })
const value = decode(schema, bytes)
```

`@effect-avro/core` is intentionally small and dependency-light. It replaces the previous `avro-js` runtime path for the schema package and exposes plain Avro union values rather than wrapper objects.

Avro `long` values use JavaScript numbers. Encoding and decoding reject integers outside the range from `Number.MIN_SAFE_INTEGER` to `Number.MAX_SAFE_INTEGER`. Check this range before using the codec with producers that write full 64-bit identifiers.

## Integrations

- `@effect-avro/schema-registry` handles Confluent Schema Registry HTTP APIs, schema id framing, and subject naming strategies.
- `@effect-avro/kafka` composes the registry package into Kafka key/value serializer and deserializer functions without depending on a Kafka client.
- `@effect-avro/node` reads and writes Avro object-container files with `null` and `deflate` codecs.

Public data models are exported as Effect Schema values plus matching types, for example `AvroSchema`, `RegisterSchemaRequest`, `KafkaMessage`, and `ContainerEncodeOptions`.

The integration packages expose Effect services as their primary API:

```ts
import { decodeValue, KafkaAvro, serializeRegistryValue } from "@effect-avro/kafka"
import { SchemaRegistry } from "@effect-avro/schema-registry"
import { Effect, Layer } from "effect"

const RegistryLive = SchemaRegistry.layer({
  endpoint: "http://localhost:8081"
})

const KafkaAvroLive = KafkaAvro.layer.pipe(
  Layer.provide(RegistryLive)
)

const schema = {
  type: "record",
  name: "Event",
  fields: [{ name: "id", type: "long" }]
} as const

const program = Effect.gen(function*() {
  const value = yield* serializeRegistryValue({ topic: "events", schema }, { id: 1 })
  return yield* decodeValue({ topic: "events", value })
}).pipe(
  Effect.provide(KafkaAvroLive)
)
```

For direct embedding or adapter code, each package also keeps lower-level constructors such as `makeClient`, `encodeWithRegistry`, and `makeAvroNode`.

## Examples

The [examples](./examples) directory includes type-checked workflows for:

- Effect Schema domain events encoded as Confluent-framed Kafka values
- Schema Registry compatibility checks and schema evolution
- `Effect.catchTag` based dead-letter handling
- Node object-container archive files generated from Effect Schema Avro schemas

## Development

```sh
pnpm install
pnpm check          # type check with effect-tsgo (TypeScript 7 + Effect diagnostics)
pnpm check-tsc      # type check with plain tsc
pnpm check:examples
pnpm lint           # oxlint + dprint check (pnpm lint-fix to apply fixes)
pnpm test --run
pnpm build
```

GitHub Actions mirrors the local flow:

- `check.yml` runs build, lint, typecheck (effect-tsgo, tsc and examples), and tests
- `release.yml` uses Changesets to open release PRs and publish to npm
- `snapshot.yml` publishes PR snapshots through `pkg-pr-new` when enabled

## Publishing

Publishing requires an npm automation token stored as the GitHub repository secret `NPM_TOKEN`. The optional repository variable `PKG_PR_NEW_ENABLED=true` enables snapshot publishing for pull requests after the `pkg-pr-new` GitHub App is installed.
