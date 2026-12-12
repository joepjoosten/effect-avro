import { Schema } from "effect"
import { DecodeLimits } from "./budget.js"

export const AvroPrimitive = Schema.Literals([
  "null",
  "boolean",
  "int",
  "long",
  "float",
  "double",
  "bytes",
  "string"
])
export type AvroPrimitive = typeof AvroPrimitive.Type

export type AvroRecordField = {
  readonly name: string
  readonly type: AvroSchema
  readonly doc?: string
  readonly default?: unknown
  readonly "x-effect-optional"?: boolean
  readonly order?: "ascending" | "descending" | "ignore"
  readonly aliases?: ReadonlyArray<string>
}

export type AvroRecordSchema = {
  readonly type: "record" | "error"
  readonly name: string
  readonly namespace?: string
  readonly doc?: string
  readonly aliases?: ReadonlyArray<string>
  readonly fields: ReadonlyArray<AvroRecordField>
  readonly [key: string]: unknown
}

export type AvroEnumSchema = {
  readonly type: "enum"
  readonly name: string
  readonly namespace?: string
  readonly doc?: string
  readonly aliases?: ReadonlyArray<string>
  readonly symbols: ReadonlyArray<string>
  readonly default?: string
}

export type AvroArraySchema = {
  readonly type: "array"
  readonly items: AvroSchema
}

export type AvroMapSchema = {
  readonly type: "map"
  readonly values: AvroSchema
}

export type AvroFixedSchema = {
  readonly type: "fixed"
  readonly name: string
  readonly namespace?: string
  readonly aliases?: ReadonlyArray<string>
  readonly size: number
  readonly logicalType?: string
}

export type AvroLogicalSchema = {
  readonly type: AvroSchema
  readonly logicalType: string
  readonly precision?: number
  readonly scale?: number
}

export type AvroNamedSchema = AvroRecordSchema | AvroEnumSchema | AvroFixedSchema
export type AvroUnionSchema = ReadonlyArray<AvroSchema>
export type AvroTypeReference = { readonly type: string; readonly [key: string]: unknown }

export type AvroSchema =
  | AvroTypeReference
  | AvroPrimitive
  | string
  | AvroRecordSchema
  | AvroEnumSchema
  | AvroArraySchema
  | AvroMapSchema
  | AvroFixedSchema
  | AvroLogicalSchema
  | AvroUnionSchema

export const AvroRecordField: Schema.Codec<AvroRecordField> = Schema.StructWithRest(
  Schema.Struct({
    name: Schema.String,
    type: Schema.suspend((): Schema.Codec<AvroSchema> => AvroSchema),
    doc: Schema.optionalKey(Schema.String),
    default: Schema.optionalKey(Schema.Unknown),
    "x-effect-optional": Schema.optionalKey(Schema.Boolean),
    order: Schema.optionalKey(Schema.Literals(["ascending", "descending", "ignore"])),
    aliases: Schema.optionalKey(Schema.Array(Schema.String))
  }),
  [Schema.Record(Schema.String, Schema.Unknown)]
) as Schema.Codec<AvroRecordField>

export const AvroRecordSchema: Schema.Codec<AvroRecordSchema> = Schema.StructWithRest(
  Schema.Struct({
    type: Schema.Literals(["record", "error"]),
    name: Schema.String,
    namespace: Schema.optionalKey(Schema.String),
    doc: Schema.optionalKey(Schema.String),
    aliases: Schema.optionalKey(Schema.Array(Schema.String)),
    fields: Schema.Array(AvroRecordField)
  }),
  [Schema.Record(Schema.String, Schema.Unknown)]
) as Schema.Codec<AvroRecordSchema>

export const AvroEnumSchema: Schema.Codec<AvroEnumSchema> = Schema.StructWithRest(
  Schema.Struct({
    type: Schema.Literal("enum"),
    name: Schema.String,
    namespace: Schema.optionalKey(Schema.String),
    doc: Schema.optionalKey(Schema.String),
    aliases: Schema.optionalKey(Schema.Array(Schema.String)),
    symbols: Schema.Array(Schema.String),
    default: Schema.optionalKey(Schema.String)
  }),
  [Schema.Record(Schema.String, Schema.Unknown)]
) as Schema.Codec<AvroEnumSchema>

export const AvroArraySchema: Schema.Codec<AvroArraySchema> = Schema.StructWithRest(
  Schema.Struct({
    type: Schema.Literal("array"),
    items: Schema.suspend((): Schema.Codec<AvroSchema> => AvroSchema)
  }),
  [Schema.Record(Schema.String, Schema.Unknown)]
) as Schema.Codec<AvroArraySchema>

export const AvroMapSchema: Schema.Codec<AvroMapSchema> = Schema.StructWithRest(
  Schema.Struct({
    type: Schema.Literal("map"),
    values: Schema.suspend((): Schema.Codec<AvroSchema> => AvroSchema)
  }),
  [Schema.Record(Schema.String, Schema.Unknown)]
) as Schema.Codec<AvroMapSchema>

export const AvroFixedSchema: Schema.Codec<AvroFixedSchema> = Schema.StructWithRest(
  Schema.Struct({
    type: Schema.Literal("fixed"),
    name: Schema.String,
    namespace: Schema.optionalKey(Schema.String),
    aliases: Schema.optionalKey(Schema.Array(Schema.String)),
    size: Schema.Number.check(Schema.isInt(), Schema.isBetween({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER })),
    logicalType: Schema.optionalKey(Schema.String)
  }),
  [Schema.Record(Schema.String, Schema.Unknown)]
) as Schema.Codec<AvroFixedSchema>

export const AvroLogicalSchema: Schema.Codec<AvroLogicalSchema> = Schema.StructWithRest(
  Schema.Struct({
    // Logical annotations can also wrap a schema object. Keep bare structural
    // keywords out of the reference branch so malformed records still fail.
    type: Schema.suspend(() => schemaWithReferences(referenceType)),
    logicalType: Schema.String,
    precision: Schema.optionalKey(Schema.Number),
    scale: Schema.optionalKey(Schema.Number)
  }),
  [Schema.Record(Schema.String, Schema.Unknown)]
) as Schema.Codec<AvroLogicalSchema>

const referenceType = Schema.String.check(
  Schema.makeFilter((value) => !["record", "error", "enum", "fixed", "array", "map"].includes(value))
)

export const AvroTypeReference: Schema.Codec<AvroTypeReference> = Schema.StructWithRest(
  Schema.Struct({ type: referenceType }),
  [Schema.Record(Schema.String, Schema.Unknown)]
)

const schemaWithReferences = (reference: Schema.Codec<string>): Schema.Codec<AvroSchema> =>
  Schema.Union([
    reference,
    AvroRecordSchema,
    AvroEnumSchema,
    AvroArraySchema,
    AvroMapSchema,
    AvroFixedSchema,
    AvroLogicalSchema,
    AvroTypeReference,
    Schema.Array(AvroSchema)
  ])

/** Structural schema for Avro declarations. Use parse to check named references and unions. */
export const AvroSchema: Schema.Codec<AvroSchema> = Schema.suspend(() => schemaWithReferences(Schema.String))

/** Additional named definitions, namespace, decode limits and Effect record conventions. */
export const ParseOptions = Schema.Struct({
  limits: Schema.optionalKey(DecodeLimits),
  namespace: Schema.optionalKey(Schema.String),
  definitions: Schema.optionalKey(Schema.Array(AvroSchema)),
  restoreTags: Schema.optionalKey(Schema.Boolean),
  /** Match complete Effect records and normalize optional fields in the selected branch. */
  effectRecords: Schema.optionalKey(Schema.Boolean)
})
export type ParseOptions = typeof ParseOptions.Type
