// Checked by the package tsconfig, never executed by Vitest.
import { Context, Effect, Schema, SchemaTransformation } from "effect"
import { expectTypeOf } from "vitest"
import { avro, fromAvroSchema } from "../src/index.js"

class Reader extends Context.Service<Reader, (text: string) => number>()("Reader") {}
class Writer extends Context.Service<Writer, (value: number) => string>()("Writer") {}

const count = Schema.String.pipe(Schema.decodeTo(
  Schema.Number,
  SchemaTransformation.transformEffect({
    decode: (text) => Effect.map(Reader, (read) => read(text)),
    encode: (value) => Effect.map(Writer, (write) => write(value))
  })
))
const source = Schema.Struct({ count })
const codec = avro(source)
type Domain = { readonly count: number }
expectTypeOf(codec.schema).toEqualTypeOf<typeof source>()
expectTypeOf(codec.Type).toEqualTypeOf<Domain>()
expectTypeOf(codec.Encoded).toEqualTypeOf<Uint8Array>()
expectTypeOf(codec.DecodingServices).toEqualTypeOf<Reader>()
expectTypeOf(codec.EncodingServices).toEqualTypeOf<Writer>()

const decode = Schema.decodeEffect(codec)
const encode = Schema.encodeEffect(codec)
expectTypeOf(decode(new Uint8Array())).toEqualTypeOf<Effect.Effect<Domain, Schema.SchemaError, Reader>>()
expectTypeOf(encode({ count: 1 })).toEqualTypeOf<Effect.Effect<Uint8Array, Schema.SchemaError, Writer>>()

// @ts-expect-error The source encoding is not the domain.
void encode({ count: "1" })
// @ts-expect-error The Avro decoder accepts bytes.
void decode({ count: "1" })
// @ts-expect-error Decoding requires Reader.
Schema.decodeSync(codec)
// @ts-expect-error Encoding requires Writer.
Schema.encodeSync(codec)

const imported = avro(fromAvroSchema("string"))
expectTypeOf(imported.Type).toBeUnknown()
expectTypeOf(Schema.encodeSync(imported)("text")).toEqualTypeOf<Uint8Array>()
