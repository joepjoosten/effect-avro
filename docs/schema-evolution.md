# Reading older data

A compatibility check asks the registry whether it will accept a writer schema under a subject's configured policy. It does not convert an older datum to the new application type.

1. Keep the writer schema for every stored raw payload. For a framed message, decode using the embedded schema ID. For an object container, use the schema from the header.
2. Validate the decoded value against the appropriate historical domain schema. Convert historical values to the current domain explicitly.
3. Before publishing a new writer, run `checkCompatibility` for the intended subject and version. Register the schema only after the check succeeds. See the [versioned order example](../examples/schema-evolution.ts).
4. Exercise both old and new messages in consumer tests. Keep referenced subject versions available as long as messages may refer to them.

For example, if version two adds a nullable `promotionCode`, a version one payload ends before that field. Reading it with the version two writer schema can fail as truncated. Decode with version one first, then supply the missing value in the application conversion. This library does not automatically project writer fields into a separate reader schema, promote numeric types, or apply reader defaults.

## Names and references

A dotted full name takes precedence over a namespace. A nested type inherits its enclosing record's namespace unless it defines its own. Use a named reference after defining the type once. Parsing links references and aliases after collecting definitions, so cycles can resolve. A missing reference fails at compilation, even in an unused branch. Aliases help resolve names within this graph. They do not rename fields in previously written data.

For registry messages, use versioned references and separate clients for separate registries. A schema ID is meaningful within the registry that issued it. Fetching the latest subject version is useful for compatibility checks, but substituting it for the ID in an existing frame risks decoding with the wrong field order.
