import * as Avro from "@effect-avro/core"
import { Effect, Schema, SchemaIssue, SchemaParser, SchemaTransformation } from "effect"
import { toAvroSchema } from "./compiler.js"
import type { AvroCodec, AvroCodecOptions, AvroSchema, CompiledAvroSchema } from "./model.js"
import { branchName, isArraySchema, isMapSchema, isNamedSchema, isUnion } from "./shared.js"

const BinarySchema = Schema.Uint8Array

/** Parses the derived or explicitly supplied Avro schema with Effect record and tag restoration enabled. */
export const compileAvro = <S extends Schema.Constraint>(
  schema: S,
  options: AvroCodecOptions = {}
): CompiledAvroSchema => {
  const avroSchema = options.avroSchema ?? toAvroSchema(schema, options)
  return {
    schema: avroSchema,
    type: Avro.parse(avroSchema, {
      restoreTags: true,
      effectRecords: true,
      ...(options.limits === undefined ? {} : { limits: options.limits })
    })
  }
}

const hasCompetingBranches = (schema: AvroSchema): boolean => {
  if (typeof schema === "string") return false
  if (isUnion(schema)) {
    return schema.filter((member) => branchName(member) !== "null").length > 1 || schema.some(hasCompetingBranches)
  }
  if (isNamedSchema(schema)) {
    return (schema.type === "record" || schema.type === "error") &&
      schema.fields.some((field) => hasCompetingBranches(field.type))
  }
  if (isArraySchema(schema)) return hasCompetingBranches(schema.items)
  if (isMapSchema(schema)) return hasCompetingBranches(schema.values)
  return typeof schema.type !== "string" && hasCompetingBranches(schema.type)
}

/**
 * Encodes the schema's domain to Avro bytes and decodes bytes back through
 * its transformations. Each direction keeps its own service requirements.
 * Construction can throw. Binary failures become Effect Schema issues during parsing.
 */
export const avro = <S extends Schema.Constraint>(
  schema: S,
  options: AvroCodecOptions = {}
): AvroCodec<S> => {
  const compiled = compileAvro(schema, options)

  // Check all fields before Effect can choose a narrower union member and strip
  // fields belonging to the writer's branch. Effect flips the parameter for encoding.
  const sourceSchema = hasCompetingBranches(compiled.schema)
    ? Schema.declareConstructor<S["Type"], S["Encoded"]>()([schema], ([source]) => {
      const parse = SchemaParser.decodeUnknownEffect(source)
      return (input, _, options) => parse(input, { ...options, onExcessProperty: "error" })
    })
    : schema
  const codec = BinarySchema.pipe(
    Schema.decodeTo(
      sourceSchema,
      SchemaTransformation.transformEffect({
        decode: (buffer) =>
          Effect.try({
            try: () => compiled.type.fromBuffer(buffer),
            catch: (error) => avroIssue(buffer, `Unable to decode Avro buffer: ${message(error)}`)
          }),
        encode: (value) =>
          Effect.try({
            try: () => compiled.type.toBuffer(value),
            catch: (error) => avroIssue(value, `Unable to encode Avro buffer: ${message(error)}`)
          })
      })
    )
  )

  return Object.assign(codec, {
    avro: compiled.schema,
    avroType: compiled.type,
    schema
  })
}

const avroIssue = (input: unknown, text: string) => new SchemaIssue.InvalidValue({ message: text }, input)

const message = (error: unknown): string => error instanceof Error ? error.message : String(error)
