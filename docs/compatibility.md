# Choosing a wire format

| Input | Reader | Where the writer schema comes from |
| --- | --- | --- |
| One raw datum | `core.decode` or `Schema.decodeUnknownSync(avro(...))` | Supplied by the application |
| Multiple concatenated data | `core.parse(schema).decodePartial` | Supplied by the application for each datum |
| Confluent-framed Kafka key or value | `registry.decodeWithRegistry` or Kafka message helpers | The four-byte big-endian ID after magic byte zero |
| Avro object-container file | `node.decodeContainer` or `node.decodeContainerRecords` | The file's `avro.schema` metadata |

A datum carries no field names. Use its exact writer schema, including field order and union order. A successful decode with the wrong schema can produce incorrect values. See [schema evolution](schema-evolution.md).

## Runtime guarantees

- Core validates the binary representation against the supplied schema. The type parameter in `decode<User>` is a TypeScript assertion by the caller. Use an Effect schema for domain checks, transformations and class construction.
- A full decode rejects trailing bytes. A partial decode returns the absolute offset of the next datum. Track the datum count separately when a schema can consume zero bytes, such as `null`.
- Core returns plain JavaScript values. For example, Avro `int` and `long` both produce numbers. Longs must fall within JavaScript's safe integer range. Binary strings require valid UTF-8. Bytes and fixed values can be views into the original input, so copy them before reusing a mutable input buffer.
- Raw Avro bytes include a length. Confluent framing omits that length only for a top-level bytes schema. A Kafka null payload is separate from an Avro null datum. The message helpers report an absent payload as a Kafka error, so handle tombstones before calling them.
- Container files support the null and raw deflate codecs. Encoders and decoders work on object containers, raw data or registry frames as shown above. Avro RPC and single-object encoding are outside these APIs.

## Repeated operations

Compile once with `parse` or `avro` when processing many values. Registry clients cache registrations and exact versions by default. For the registered schema object and default parse options, each client can also reuse the compiled codec. Pass explicit parse options to apply custom definitions or limits. Use `cache: false` for fresh lookups and compilation. Treat registered schema objects as immutable.

See [Effect mappings](schema-mapping.md), [decode budgets](decoding-limits.md) and [interoperability checks](interoperability.md).
