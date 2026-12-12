---
"@effect-avro/core": patch
"@effect-avro/schema": patch
"@effect-avro/schema-registry": patch
"@effect-avro/kafka": patch
"@effect-avro/node": patch
---

Reduce binary writer allocations, link named references at compile time, and avoid treating binary payloads as record or map branches. Reuse compiled registry codecs for default options and provide a typed Kafka service constructor. Validate container metadata consistently across both readers and preserve wrapped logical schemas. Update the public API documentation and interoperability coverage.
