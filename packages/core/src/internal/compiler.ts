import { Equal } from "effect"
import { avroError } from "./errors.js"
import type {
  AvroArraySchema,
  AvroEnumSchema,
  AvroFixedSchema,
  AvroMapSchema,
  AvroNamedSchema,
  AvroPrimitive,
  AvroRecordSchema,
  AvroSchema,
  AvroUnionSchema,
  ParseOptions
} from "./schema.js"

type AvroObjectSchema = Exclude<AvroSchema, string | AvroUnionSchema>

export type Node =
  | { readonly _tag: "null"; readonly schema: AvroSchema }
  | { readonly _tag: "boolean"; readonly schema: AvroSchema }
  | { readonly _tag: "int"; readonly schema: AvroSchema }
  | { readonly _tag: "long"; readonly schema: AvroSchema }
  | { readonly _tag: "float"; readonly schema: AvroSchema }
  | { readonly _tag: "double"; readonly schema: AvroSchema }
  | { readonly _tag: "bytes"; readonly schema: AvroSchema }
  | { readonly _tag: "string"; readonly schema: AvroSchema }
  | { readonly _tag: "array"; readonly schema: AvroArraySchema; readonly item: Node }
  | { readonly _tag: "map"; readonly schema: AvroMapSchema; readonly value: Node }
  | {
    readonly _tag: "enum"
    readonly schema: AvroEnumSchema
    readonly name: string
    readonly symbols: ReadonlyArray<string>
  }
  | { readonly _tag: "fixed"; readonly schema: AvroFixedSchema; readonly name: string; readonly size: number }
  | {
    readonly _tag: "record"
    readonly schema: AvroRecordSchema
    readonly name: string
    readonly effectKeys?: ReadonlySet<string>
    fields: ReadonlyArray<FieldNode>
  }
  | { readonly _tag: "union"; readonly schema: AvroUnionSchema; readonly branches: ReadonlyArray<Node> }
  | Reference

type Reference = { readonly _tag: "ref"; readonly schema: string; readonly name: string; target?: NamedNode }
type NamedNode = Extract<Node, { readonly _tag: "record" | "enum" | "fixed" }>

export type FieldNode = {
  readonly name: string
  readonly node: Node
  readonly defaultValue: unknown
  readonly hasDefault: boolean
  readonly omitNull: boolean
  readonly undefinedAsNull: boolean
}

type Registry = {
  readonly effectRecords: boolean
  readonly nodes: Map<string, NamedNode>
  readonly references: Array<Reference>
  readonly aliases: Map<string, NamedNode>
  readonly unions: Array<ReadonlyArray<Node>>
}

const primitiveNames = new Set<AvroPrimitive>([
  "null",
  "boolean",
  "int",
  "long",
  "float",
  "double",
  "bytes",
  "string"
])

export const compileSchema = (schema: AvroSchema, options: ParseOptions): Node => {
  const registry: Registry = {
    effectRecords: options.effectRecords === true,
    nodes: new Map(),
    aliases: new Map(),
    references: [],
    unions: []
  }
  for (const definition of options.definitions ?? []) compileRoot(definition, registry, options.namespace)
  const node = compileRoot(schema, registry, options.namespace)

  // Link only after all definitions and the root have contributed names and aliases.
  // A reference always targets a concrete named node, even in recursive schemas.
  for (const ref of registry.references) {
    const target = registry.nodes.get(ref.name) ?? registry.aliases.get(ref.name)
    if (target === undefined) throw avroError(`Unknown Avro type reference ${ref.name}`)
    ref.target = target
  }
  for (const branches of registry.unions) validateUnion(branches)
  return resolveNode(node)
}

const reference = (schema: string, registry: Registry, namespace: string | undefined): Reference => {
  const ref: Reference = { _tag: "ref", schema, name: qualify(schema, namespace) }
  registry.references.push(ref)
  return ref
}

export const resolveNode = (node: Node): Exclude<Node, Reference> => {
  if (node._tag !== "ref") return node
  if (node.target === undefined) throw avroError(`Unknown Avro type reference ${node.name}`)
  return node.target
}

// Cyclic registry dependencies can return a copy of the root among its definitions.
const compileRoot = (schema: AvroSchema, registry: Registry, namespace: string | undefined): Node => {
  if (typeof schema === "object" && "name" in schema && typeof schema.name === "string") {
    const name = qualify(schema.name, typeof schema.namespace === "string" ? schema.namespace : namespace)
    const existing = registry.nodes.get(name)
    if (existing !== undefined && Equal.equals(existing.schema, schema)) return existing
  }
  return compile(schema, registry, namespace)
}

const compile = (schema: AvroSchema, registry: Registry, namespace: string | undefined): Node => {
  if (typeof schema === "string") {
    if (primitiveNames.has(schema as AvroPrimitive)) {
      return primitive(schema as AvroPrimitive, schema)
    }
    return reference(schema, registry, namespace)
  }
  if (Array.isArray(schema)) {
    const branches = schema.map((branch) => compile(branch, registry, namespace))
    registry.unions.push(branches)
    return { _tag: "union", schema, branches }
  }

  const objectSchema = schema as AvroObjectSchema
  const type = objectSchema.type
  if (typeof type !== "string") {
    return compile(type, registry, namespace)
  }
  if (primitiveNames.has(type as AvroPrimitive)) {
    return primitive(type as AvroPrimitive, objectSchema)
  }

  switch (type) {
    case "record":
    case "error": {
      const recordSchema = objectSchema as AvroRecordSchema
      const name = qualify(recordSchema.name, recordSchema.namespace ?? namespace)
      const effectKeys = registry.effectRecords ? new Set(recordSchema.fields.map((field) => field.name)) : undefined
      if (typeof recordSchema["x-effect-tag"] === "string") effectKeys?.add("_tag")
      const record: Extract<Node, { readonly _tag: "record" }> = {
        _tag: "record",
        schema: recordSchema,
        ...(effectKeys === undefined ? {} : { effectKeys }),
        name,
        fields: []
      }
      registerNamed(recordSchema, name, record, registry)
      validateUnique(recordSchema.fields.map((field) => field.name), "field", name)
      record.fields = recordSchema.fields.map((field) => ({
        name: field.name,
        node: compile(field.type, registry, namespaceOf(name)),
        defaultValue: field.default,
        undefinedAsNull: registry.effectRecords && field.default === null,
        omitNull: registry.effectRecords && field["x-effect-optional"] === true,
        hasDefault: Object.hasOwn(field, "default")
      }))
      return record
    }
    case "enum": {
      const enumSchema = objectSchema as AvroEnumSchema
      const name = qualify(enumSchema.name, enumSchema.namespace ?? namespace)
      const node: Node = { _tag: "enum", schema: enumSchema, name, symbols: enumSchema.symbols }
      registerNamed(enumSchema, name, node, registry)
      validateUnique(enumSchema.symbols, "symbol", name)
      return node
    }
    case "array": {
      const arraySchema = objectSchema as AvroArraySchema
      return { _tag: "array", schema: arraySchema, item: compile(arraySchema.items, registry, namespace) }
    }
    case "map": {
      const mapSchema = objectSchema as AvroMapSchema
      return { _tag: "map", schema: mapSchema, value: compile(mapSchema.values, registry, namespace) }
    }
    case "fixed": {
      const fixedSchema = objectSchema as AvroFixedSchema
      if (!Number.isSafeInteger(fixedSchema.size) || fixedSchema.size < 0) {
        throw avroError(`Invalid Avro fixed size ${fixedSchema.size}`)
      }
      const name = qualify(fixedSchema.name, fixedSchema.namespace ?? namespace)
      const node: Node = { _tag: "fixed", schema: fixedSchema, name, size: fixedSchema.size }
      registerNamed(fixedSchema, name, node, registry)
      return node
    }
    default:
      return reference(type, registry, namespace)
  }
}

const primitive = (type: AvroPrimitive, schema: AvroSchema): Node => {
  switch (type) {
    case "null":
      return { _tag: "null", schema }
    case "boolean":
      return { _tag: "boolean", schema }
    case "int":
      return { _tag: "int", schema }
    case "long":
      return { _tag: "long", schema }
    case "float":
      return { _tag: "float", schema }
    case "double":
      return { _tag: "double", schema }
    case "bytes":
      return { _tag: "bytes", schema }
    case "string":
      return { _tag: "string", schema }
  }
}

const validateUnique = (names: ReadonlyArray<string>, kind: string, owner: string) => {
  const seen = new Set<string>()
  for (const name of names) {
    if (seen.has(name)) throw avroError(`Duplicate Avro ${kind} ${name} in ${owner}`)
    seen.add(name)
  }
}

const validateUnion = (branches: ReadonlyArray<Node>) => {
  if (branches.length === 0) throw avroError("Empty Avro union")
  const seen = new Set<string>()
  for (const branch of branches) {
    const node = resolveNode(branch)
    if (node._tag === "union") throw avroError("Nested Avro union")
    const key = "name" in node ? `named:${node.name}` : node._tag
    if (seen.has(key)) {
      throw avroError(`Duplicate Avro union branch ${"name" in node ? node.name : node._tag}`)
    }
    seen.add(key)
  }
}

const registerNamed = (schema: AvroNamedSchema, name: string, node: NamedNode, registry: Registry) => {
  if (registry.nodes.has(name)) throw avroError(`Duplicate Avro name ${name}`)
  registry.nodes.set(name, node)
  for (const alias of schema.aliases ?? []) {
    registry.aliases.set(qualify(alias, namespaceOf(name)), node)
  }
}

const qualify = (name: string, namespace: string | undefined): string =>
  name.includes(".") || namespace === undefined || namespace === "" ? name : `${namespace}.${name}`

const namespaceOf = (name: string): string | undefined => {
  const index = name.lastIndexOf(".")
  return index === -1 ? undefined : name.slice(0, index)
}
