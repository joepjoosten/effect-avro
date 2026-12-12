---
"@effect-avro/schema-registry": patch
"@effect-avro/kafka": patch
---

Enforce decode limits on raw Confluent bytes, report malformed compatibility responses as typed errors, and check the schema ID cache each time a lookup runs. Kafka message decoders now declare only `KafkaAvroError` and preserve the underlying failure as its cause.
