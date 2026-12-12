# Decode budgets

Pass `{ limits: { maxDepth: 32, maxCollectionItems: 10000 } }` as parse options to a core decoder, Effect codec or container reader. Each supplied limit must be a nonnegative safe integer. Unspecified limits retain their defaults.

| Limit | Default | Scope |
| --- | ---: | --- |
| `maxDepth` | 128 | Simultaneously active datum nodes. A union and its selected branch each take a level. |
| `maxValues` | 1,000,000 | All decoded nodes, including records, collections, unions and their children. |
| `maxCollectionItems` | 1,000,000 | Each array or map across all its blocks. A container separately counts metadata entries and total records across blocks. |
| `maxBytes` | 64 MiB | Input and consumed datum bytes, each checked against the limit. A container checks file bytes and shares the decoded byte budget across blocks. |
| `maxBlockBytes` | 16 MiB | Each uncompressed container block and each Avro collection block with an explicit byte size. Positive collection counts have no size prefix. |

A small payload can describe many zero-width values. Keep item and value limits even if input size is already bounded. Each full decode creates a fresh budget. To bound a sequence of partial reads, reuse one budget and pass it to every call.

```ts
import { DecodeBudget, parse } from "@effect-avro/core"

const type = parse<number>("int")
const input = Uint8Array.of(2, 4)
const budget = new DecodeBudget({ maxValues: 2 })
const first = type.decodePartial(input, 0, budget)
const second = type.decodePartial(input, first.offset, budget)
```

With a registry frame, the byte limit applies to the payload after the five-byte header. Top-level raw bytes still count as one value. Decode budgets do not bound registry HTTP response bodies or schema compilation.

## Large files

Use `decodeContainerRecords` to avoid collecting the entire result. Streaming still enforces total input, value and record limits. Increase them deliberately for trusted large archives. Both writers cap uncompressed blocks at 16 MiB by default and flush after 1,000 records. A single record larger than the cap fails. When increasing the writer's `maxBlockBytes`, set a compatible reader limit as well.
