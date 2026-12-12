# Mapping Effect values to Avro

Use `toAvroSchema` to inspect generated JSON, `compileAvro` to obtain the binary type, and `avro` to compose that type with the Effect schema. Derivation follows the encoded side of a transformation. For example, a number represented as a string on the wire uses an Avro string.

| Effect schema | Avro representation | Notes |
| --- | --- | --- |
| `Schema.Int` or `Int` | int | Signed 32-bit integer |
| `Long` | long | Integers from −9,007,199,254,740,991 through 9,007,199,254,740,991 |
| `Schema.Number` or `Double` | double | Use `Float` for single precision |
| `Bytes` or `Schema.Uint8Array` | bytes | `Fixed(name, size)` requires exactly that many bytes |
| `Schema.Struct` or a schema class | named record | Supply stable names with `avroName` when the schema is shared |
| `Schema.Array(T)` | array | Every item uses the same item schema |
| `Schema.Record(Schema.String, T)` | map | Each key is a UTF-8 string |
| Union of valid string symbols | enum | Numeric enums and native bigint require an explicit transformation |

Logical type annotations preserve attributes such as `timestamp-millis`, precision and scale in schema JSON. The runtime reads the underlying data type. Convert milliseconds to a date or decimal bytes to a domain value with an explicit Effect transformation.

## Missing and nullable fields

| Record field | Written when omitted | Decoded null |
| --- | --- | --- |
| `Schema.String` | Encoding fails | Invalid |
| `Schema.NullOr(Schema.String)` | Encoding fails | Present with value `null` |
| `Schema.optionalKey(Schema.String)` | Null | Key omitted |
| `Schema.optional(Schema.String)` | Null, including explicit undefined | Key omitted |
| `Schema.optionalKey(Schema.NullOr(Schema.String))` | Null | Present with value `null` |

Optional fields get a null default and a nullable wire type. The codec uses `x-effect-optional` when null can stand for absence. A nullable optional field cannot distinguish a missing key from an explicit null after encoding. Importing an ordinary Avro field default does not make the key optional in Effect.

## Choosing a union branch

The branch index selects the record on read. Core encoding chooses the first matching branch. Two records with the same shape can therefore lose their original identity when a plain value is re-encoded. Prefer tagged records for those alternatives. By default a literal string `_tag` becomes `x-effect-tag` metadata and the Effect codec restores it. Set `omitTags: false` to write the field for consumers that need it in the payload.

If a schema contains competing non-null branches, the Effect codec rejects excess record properties throughout the value. This keeps a narrower match from dropping fields. A union with two different array branches or two different map branches cannot be represented directly. Wrap each alternative in a distinct named record.
