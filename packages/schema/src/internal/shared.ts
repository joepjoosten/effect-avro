import { Schema } from "effect"
import type {
  AvroArraySchema,
  AvroMapSchema,
  AvroNamedSchema,
  AvroPrimitive,
  AvroSchema,
  AvroUnionSchema
} from "./model.js"

export const OriginalAvroSchemaAnnotationId = "@effect-avro/schema/original"

class AvroSchemaError extends Schema.TaggedError<AvroSchemaError>()("AvroSchemaError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect())
}) {}

export const avroSchemaError = (message: string, cause?: unknown): AvroSchemaError =>
  cause === undefined ? new AvroSchemaError({ message }) : new AvroSchemaError({ message, cause })

const primitiveNames: ReadonlySet<string> = new Set<AvroPrimitive>([
  "null",
  "boolean",
  "int",
  "long",
  "float",
  "double",
  "bytes",
  "string"
])

// Avro permits open reference objects with any string as their type. Check for
// definition keys too, so a plain reference cannot masquerade as a definition.
type ObjectSchema = Exclude<AvroSchema, string | AvroUnionSchema>
export const isUnion = (schema: AvroSchema): schema is AvroUnionSchema => Array.isArray(schema)
export const isNamedSchema = (schema: ObjectSchema): schema is AvroNamedSchema =>
  "name" in schema && typeof schema.name === "string" && (
    ((schema.type === "record" || schema.type === "error") && "fields" in schema && Array.isArray(schema.fields)) ||
    (schema.type === "enum" && "symbols" in schema && Array.isArray(schema.symbols)) ||
    (schema.type === "fixed" && "size" in schema && typeof schema.size === "number")
  )
export const isArraySchema = (schema: ObjectSchema): schema is AvroArraySchema =>
  schema.type === "array" && "items" in schema
export const isMapSchema = (schema: ObjectSchema): schema is AvroMapSchema =>
  schema.type === "map" && "values" in schema

export const branchName = (schema: AvroSchema): string => {
  if (typeof schema === "string") {
    return schema
  }
  if (isUnion(schema)) {
    return "union"
  }
  if (isNamedSchema(schema)) {
    return fullName(schema.name, schema.namespace)
  }
  if (typeof schema.type === "string") {
    return schema.type
  }
  return branchName(schema.type)
}

// Dotted references are absolute. Only short, nonprimitive names inherit a namespace.
export const fullName = (name: string, namespace?: string): string => {
  if (name.includes(".") || namespace === undefined || namespace === "" || primitiveNames.has(name)) {
    return name
  }
  return `${namespace}.${name}`
}
export const splitName = (name: string): { readonly name: string; readonly namespace?: string } => {
  const index = name.lastIndexOf(".")
  if (index === -1) {
    return { name }
  }
  return {
    namespace: name.slice(0, index),
    name: name.slice(index + 1)
  }
}
