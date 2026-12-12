---
"@effect-avro/node": patch
---

Split buffered and streaming container blocks at the same uncompressed byte limit and reject oversized records. Enforce zero-byte limits for deflate and count metadata entries and records across blocks in both readers.
