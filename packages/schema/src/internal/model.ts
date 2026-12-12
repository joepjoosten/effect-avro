import * as Avro from "@effect-avro/core"
import { Schema } from "effect"

export const AvroTypeAnnotationId = "@effect-avro/schema/type"
export const AvroNameAnnotationId = "@effect-avro/schema/name"
export const AvroNamespaceAnnotationId = "@effect-avro/schema/namespace"
export const AvroAliasesAnnotationId = "@effect-avro/schema/aliases"
export const AvroDefaultAnnotationId = "@effect-avro/schema/default"
export const AvroLogicalTypeAnnotationId = "@effect-avro/schema/logicalType"
export const AvroPrecisionAnnotationId = "@effect-avro/schema/precision"
export const AvroScaleAnnotationId = "@effect-avro/schema/scale"
export const AvroFixedSizeAnnotationId = "@effect-avro/schema/fixedSize"
export const AvroFieldOrderAnnotationId = "@effect-avro/schema/fieldOrder"

/** Record metadata used to restore a literal `_tag` without writing it as a field. */
export const EffectTagMetadataKey = "x-effect-tag"

export const AvroPrimitive = Avro.AvroPrimitive
export type AvroPrimitive = Avro.AvroPrimitive

export const AvroRecordField = Avro.AvroRecordField
export type AvroRecordField = Avro.AvroRecordField

export const AvroRecordSchema: Schema.Codec<AvroRecordSchema> = Avro.AvroRecordSchema
export type AvroRecordSchema = Avro.AvroRecordSchema & {
  readonly [EffectTagMetadataKey]?: string
}

export const AvroEnumSchema = Avro.AvroEnumSchema
export type AvroEnumSchema = Avro.AvroEnumSchema

export const AvroArraySchema = Avro.AvroArraySchema
export type AvroArraySchema = Avro.AvroArraySchema

export const AvroMapSchema = Avro.AvroMapSchema
export type AvroMapSchema = Avro.AvroMapSchema

export const AvroFixedSchema = Avro.AvroFixedSchema
export type AvroFixedSchema = Avro.AvroFixedSchema

export const AvroLogicalSchema = Avro.AvroLogicalSchema
export type AvroLogicalSchema = Avro.AvroLogicalSchema

export const AvroSchema = Avro.AvroSchema
export type AvroSchema = Avro.AvroSchema

export type AvroNamedSchema = AvroRecordSchema | AvroEnumSchema | AvroFixedSchema
export type AvroUnionSchema = ReadonlyArray<AvroSchema>

/** Seeds generated names and namespaces. Literal string tags are omitted by default. */
export const ToAvroOptions = Schema.Struct({
  name: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
  omitTags: Schema.optionalKey(Schema.Boolean)
})
export type ToAvroOptions = typeof ToAvroOptions.Type

/** Provides the initial namespace for unqualified names in imported JSON. */
export const FromAvroOptions = Schema.Struct({
  namespace: Schema.optionalKey(Schema.String)
})
export type FromAvroOptions = typeof FromAvroOptions.Type

/** Combines compiler options with decode limits. Supplying `avroSchema` bypasses AST derivation. */
export const AvroCodecOptions = Schema.Struct({
  limits: Schema.optionalKey(Avro.DecodeLimits),
  name: Schema.optionalKey(Schema.String),
  namespace: Schema.optionalKey(Schema.String),
  omitTags: Schema.optionalKey(Schema.Boolean),
  avroSchema: Schema.optionalKey(AvroSchema)
})
export type AvroCodecOptions = typeof AvroCodecOptions.Type

/** Pairs the Avro JSON with the parsed binary type used by the codec. */
export const CompiledAvroSchema = Schema.Struct({
  schema: AvroSchema,
  type: Schema.instanceOf(Object)
})
export type CompiledAvroSchema = Omit<typeof CompiledAvroSchema.Type, "type"> & {
  readonly type: Avro.Type
}

/** Binary codec with the original Effect schema and the compiled Avro representation. */
export interface AvroCodec<S extends Schema.Constraint>
  extends Schema.Codec<S["Type"], Uint8Array, S["DecodingServices"], S["EncodingServices"]>
{
  readonly avro: AvroSchema
  readonly avroType: Avro.Type
  readonly schema: S
}

export const Int = Schema.Int.annotate({ [AvroTypeAnnotationId]: "int" })
/** An Avro long backed by an Effect integer encoded as a JavaScript number. */
export const Long = Schema.Int.annotate({ [AvroTypeAnnotationId]: "long" })
export const Float = Schema.Number.annotate({ [AvroTypeAnnotationId]: "float" })
export const Double = Schema.Number.annotate({ [AvroTypeAnnotationId]: "double" })
export const Bytes = Schema.Uint8Array.annotate({ [AvroTypeAnnotationId]: "bytes" })

/** Represents exactly `size` bytes as a named Avro fixed definition. */
export const Fixed = (name: string, size: number, namespace?: string) =>
  Schema.Uint8Array.annotate({
    [AvroTypeAnnotationId]: "fixed",
    [AvroNameAnnotationId]: name,
    [AvroFixedSizeAnnotationId]: size,
    ...(namespace === undefined ? {} : { [AvroNamespaceAnnotationId]: namespace })
  })

/** Assigns an Avro name. A dotted name takes precedence over the namespace. */
export const avroName = (name: string, namespace?: string) =>
  avroAnnotations({
    [AvroNameAnnotationId]: name,
    ...(namespace === undefined ? {} : { [AvroNamespaceAnnotationId]: namespace })
  })

/** Attaches Avro metadata while keeping the input schema's domain and encoding. */
export const avroAnnotations =
  (annotations: Record<string, unknown>) => <S extends Schema.Constraint>(schema: S): S => {
    // Constraint erases the concrete Rebuild type. Annotations leave the codec's type parameters unchanged.
    if (!Schema.isSchema(schema)) throw new TypeError("Expected an Effect schema")
    return Schema.annotate(annotations)(schema) as unknown as S
  }
