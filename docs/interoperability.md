# Checking interoperability

Run `pnpm test --run` for offline tests. The core suite checks primitive bytes produced by Apache Avro Python 1.12.2, including both signed int boundaries and the largest supported positive and negative longs. The schema suite checks record union branch indices in both directions. The Node suite reads uncompressed and deflate files through buffered and one-byte streaming inputs.

To reproduce a datum fixture with Python and the `avro==1.12.2` package, use an independent writer.

```python
import io
import avro.io
import avro.schema

out = io.BytesIO()
writer = avro.io.DatumWriter(avro.schema.parse('"int"'))
writer.write(-12, avro.io.BinaryEncoder(out))
assert out.getvalue().hex() == "17"
```

For the container fixtures, use `avro.datafile.DataFileWriter` with the string schema, `sync_marker = bytes(range(16))`, and write `"A"`, `"世界"` and `""`, calling `sync()` after each value. Check decoded values because compressed output can vary across zlib versions.

## Live Kafka and Schema Registry

Use Node 24 and a disposable plaintext Kafka broker and Confluent Schema Registry. The test creates a unique topic and subjects, writes a raw bytes key and an Avro record, then reads them through a separate client. It deletes the topic and requests soft deletion of its subjects. Registry history and consumer group metadata can remain. Keep this test off shared production clusters.

```sh
KAFKA_BROKER=127.0.0.1:9092 SCHEMA_REGISTRY_URL=http://127.0.0.1:8081 pnpm test:kafka
```

## Performance

Run `pnpm bench` on an idle machine with the same Node version for both revisions. The script builds the packages and reports the median of seven timed batches after a warm-up. It uses precompiled core types and a warm registry client with an in-memory HTTP response. The registry measurements exclude network latency. Compare checksums before interpreting timing changes. Use `pnpm check-tsc` for the compile-time contracts, which Vitest does not execute.
