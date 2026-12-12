import { Schema } from "effect"
import {
  AvroAliasesAnnotationId,
  AvroNameAnnotationId,
  type AvroNamedSchema,
  AvroNamespaceAnnotationId,
  type AvroRecordSchema,
  type AvroSchema,
  Bytes,
  Double,
  EffectTagMetadataKey,
  Fixed,
  Float,
  type FromAvroOptions,
  Int,
  Long
} from "./model.js"
import {
  avroSchemaError,
  fullName,
  isArraySchema,
  isMapSchema,
  isNamedSchema,
  isUnion,
  OriginalAvroSchemaAnnotationId,
  splitName
} from "./shared.js"

/**
 * Builds an Effect schema from runtime Avro JSON, so the static domain is unknown.
 * Defaults and logical attributes survive recompilation but do not supply missing
 * properties or convert underlying primitive values during Effect validation.
 */
export const fromAvroSchema = (
  schema: AvroSchema,
  options: FromAvroOptions = {}
): Schema.Codec<unknown, unknown, never, never> => {
  const ctx: FromAvroContext = {
    namespace: options.namespace,
    schemas: new Map()
  }
  return buildEffectSchema(schema, ctx).annotate({ [OriginalAvroSchemaAnnotationId]: schema })
}

type FromAvroContext = {
  readonly namespace: string | undefined
  readonly schemas: Map<string, Schema.Codec<unknown>>
}

const buildEffectSchema = (schema: AvroSchema, ctx: FromAvroContext): Schema.Codec<unknown> => {
  if (typeof schema === "string") {
    return primitiveOrRef(schema, ctx)
  }
  if (isUnion(schema)) {
    return Schema.Union(schema.map((member) => buildEffectSchema(member, ctx)))
  }

  if (isArraySchema(schema)) return Schema.Array(buildEffectSchema(schema.items, ctx))
  if (isMapSchema(schema)) return Schema.Record(Schema.String, buildEffectSchema(schema.values, ctx))
  if (!isNamedSchema(schema)) return buildEffectSchema(schema.type, ctx)
  switch (schema.type) {
    case "record":
    case "error":
      return buildRecordSchema(schema, ctx)
    case "enum":
      return registerImported(
        schema,
        ctx,
        Schema.Literals(schema.symbols).annotate({
          identifier: schema.name,
          [AvroNameAnnotationId]: schema.name,
          [AvroNamespaceAnnotationId]: schema.namespace ?? ctx.namespace,
          ...(schema.doc === undefined ? {} : { description: schema.doc })
        })
      )
    case "fixed":
      return registerImported(schema, ctx, Fixed(schema.name, schema.size, schema.namespace ?? ctx.namespace))
  }
}

const buildRecordSchema = (schema: AvroRecordSchema, ctx: FromAvroContext): Schema.Codec<unknown> => {
  const name = fullName(schema.name, schema.namespace ?? ctx.namespace)
  const existing = ctx.schemas.get(name)
  if (existing !== undefined) {
    return existing
  }

  // Install a placeholder before traversing children. Recursive references look
  // up the finished struct lazily using the namespace at the reference site.
  let lazy: Schema.Codec<unknown>
  lazy = Schema.suspend((): Schema.Codec<unknown> => {
    const resolved = ctx.schemas.get(name)
    if (resolved === undefined || resolved === lazy) {
      throw avroSchemaError(`Unresolved recursive Avro schema ${name}`)
    }
    return resolved
  })
  ctx.schemas.set(name, lazy)

  const fields: Record<string, Schema.Codec<unknown>> = {}
  const tag = schema[EffectTagMetadataKey]
  if (tag !== undefined) {
    fields._tag = Schema.tag(tag)
  }
  for (const field of schema.fields) {
    const fieldSchema = buildEffectSchema(field.type, {
      namespace: splitName(name).namespace,
      schemas: ctx.schemas
    })
    setOwn(fields, field.name, field["x-effect-optional"] === true ? Schema.optionalKey(fieldSchema) : fieldSchema)
  }

  const struct = Schema.Struct(fields).annotate({
    identifier: splitName(name).name,
    ...(schema.doc === undefined ? {} : { description: schema.doc }),
    [AvroNameAnnotationId]: schema.name,
    ...(schema.namespace === undefined ? {} : { [AvroNamespaceAnnotationId]: schema.namespace }),
    ...(schema.aliases === undefined ? {} : { [AvroAliasesAnnotationId]: schema.aliases })
  })
  return registerImported(schema, ctx, struct)
}

const primitiveOrRef = (name: string, ctx: FromAvroContext): Schema.Codec<unknown> => {
  switch (name) {
    case "null":
      return Schema.Null
    case "boolean":
      return Schema.Boolean
    case "int":
      return Int
    case "long":
      return Long
    case "float":
      return Float
    case "double":
      return Double
    case "bytes":
      return Bytes
    case "string":
      return Schema.String
    default:
      return Schema.suspend(() => {
        const schema = ctx.schemas.get(fullName(name, ctx.namespace))
        if (schema === undefined) {
          throw avroSchemaError(`Unknown Avro type reference ${name}`)
        }
        return schema
      })
  }
}

const setOwn = <A>(object: Record<string, A>, key: string, value: A): void => {
  Object.defineProperty(object, key, { value, enumerable: true, writable: true, configurable: true })
}

const registerImported = (
  schema: AvroNamedSchema,
  ctx: FromAvroContext,
  value: Schema.Codec<unknown>
): Schema.Codec<unknown> => {
  const name = fullName(schema.name, schema.namespace ?? ctx.namespace)
  ctx.schemas.set(name, value)
  for (const alias of schema.aliases ?? []) ctx.schemas.set(fullName(alias, splitName(name).namespace), value)
  return value
}
