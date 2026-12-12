import { type Schema, SchemaAST } from "effect"
import {
  AvroAliasesAnnotationId,
  AvroDefaultAnnotationId,
  type AvroEnumSchema,
  AvroFieldOrderAnnotationId,
  type AvroFixedSchema,
  AvroFixedSizeAnnotationId,
  type AvroLogicalSchema,
  AvroLogicalTypeAnnotationId,
  AvroNameAnnotationId,
  AvroNamespaceAnnotationId,
  AvroPrecisionAnnotationId,
  type AvroRecordField,
  type AvroRecordSchema,
  AvroScaleAnnotationId,
  type AvroSchema,
  AvroTypeAnnotationId,
  EffectTagMetadataKey,
  type ToAvroOptions
} from "./model.js"
import {
  avroSchemaError,
  branchName,
  fullName,
  isArraySchema,
  isMapSchema,
  isNamedSchema,
  isUnion,
  OriginalAvroSchemaAnnotationId,
  splitName
} from "./shared.js"

type CompileState = {
  readonly options: Required<Pick<ToAvroOptions, "omitTags">> & Omit<ToAvroOptions, "omitTags">
  readonly names: Map<SchemaAST.AST, string>
  readonly schemas: Map<string, AvroSchema>
  readonly astByName: Map<string, SchemaAST.AST>
}

const namePattern = /^[A-Za-z_][A-Za-z0-9_]*$/

/**
 * Derives Avro JSON from the encoded side of an Effect schema. The root name
 * seeds generated paths. Explicit names and identifiers take precedence.
 * Throws synchronously for unsupported encodings or conflicting definitions.
 */
export const toAvroSchema = <S extends Schema.Constraint>(schema: S, options: ToAvroOptions = {}): AvroSchema => {
  const rootName = options.name ?? schemaIdentifier(schema) ?? "Root"
  const state: CompileState = {
    options: { ...options, omitTags: options.omitTags ?? true },
    names: new Map(),
    schemas: new Map(),
    astByName: new Map()
  }
  return compileAst(SchemaAST.toEncoded(schema.ast), state, [rootName])
}

const schemaIdentifier = (schema: Schema.Constraint): string | undefined => {
  return "identifier" in schema && typeof schema.identifier === "string"
    ? schema.identifier
    : SchemaAST.resolveIdentifier(schema.ast)
}

const compileAst = (ast: SchemaAST.AST, state: CompileState, path: ReadonlyArray<string>): AvroSchema => {
  const original = SchemaAST.resolveAt<AvroSchema>(OriginalAvroSchemaAnnotationId)(ast)
  if (original !== undefined) return compileImported(original, state, state.options.namespace)
  const annotatedType = SchemaAST.resolveAt<string>(AvroTypeAnnotationId)(ast)
  if (annotatedType !== undefined) {
    return compileAnnotatedType(ast, annotatedType, state, path)
  }

  switch (ast._tag) {
    case "Null":
    case "Undefined":
    case "Void":
      return "null"
    case "Boolean":
      return withLogicalAnnotations(ast, "boolean")
    case "String":
    case "TemplateLiteral":
      return withLogicalAnnotations(ast, "string")
    case "Number":
      return withLogicalAnnotations(ast, hasIntCheck(ast) ? "int" : "double")
    case "Literal":
      return compileLiteral(ast, state, path)
    case "Enum":
      return compileEnumAst(ast, state, path)
    case "Arrays":
      return compileArrayAst(ast, state, path)
    case "Objects":
      return compileObjectAst(ast, state, path)
    case "Union":
      return compileUnionAst(ast, state, path)
    case "Suspend":
      return compileAst(ast.thunk(), state, path)
    case "Declaration":
      return compileDeclarationAst(ast, state, path)
    case "BigInt":
      throw avroSchemaError("BigInt schemas require an explicit encoding to an Avro-supported type")
    default:
      throw unsupported(ast, path)
  }
}

const compileAnnotatedType = (
  ast: SchemaAST.AST,
  annotatedType: string,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  switch (annotatedType) {
    case "int":
    case "long":
    case "float":
    case "double":
    case "bytes":
    case "string":
    case "boolean":
    case "null":
      return withLogicalAnnotations(ast, annotatedType)
    case "fixed": {
      const name = resolveName(ast, state, path)
      const size = SchemaAST.resolveAt<number>(AvroFixedSizeAnnotationId)(ast)
      if (typeof size !== "number" || !Number.isInteger(size) || size <= 0) {
        throw avroSchemaError(`Fixed type ${name.fullName} requires a positive integer fixed size`)
      }
      const fixed: AvroFixedSchema = {
        type: "fixed",
        name: name.name,
        ...(name.namespace === undefined ? {} : { namespace: name.namespace }),
        size
      }
      return registerNamedSchema(ast, name.fullName, withLogicalAnnotations(ast, fixed), state)
    }
    default:
      throw avroSchemaError(`Unsupported Avro type annotation ${JSON.stringify(annotatedType)}`)
  }
}

const compileDeclarationAst = (
  ast: SchemaAST.Declaration,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  const typeConstructor = SchemaAST.resolveAt<{ readonly _tag?: string }>("typeConstructor")(ast)
  if (typeConstructor?._tag === "Uint8Array") {
    return withLogicalAnnotations(ast, "bytes")
  }
  if (ast.typeParameters.length === 1) {
    return compileAst(ast.typeParameters[0], state, path)
  }
  throw unsupported(ast, path)
}

const compileLiteral = (
  ast: SchemaAST.Literal,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  switch (typeof ast.literal) {
    case "string":
      return namePattern.test(ast.literal)
        ? compileStringEnum([ast.literal], ast, state, path)
        : "string"
    case "boolean":
      return "boolean"
    case "number":
      return Number.isInteger(ast.literal) ? "int" : "double"
    case "bigint":
      throw avroSchemaError("BigInt literals require an explicit encoding to an Avro-supported type")
  }
}

const compileEnumAst = (
  ast: SchemaAST.Enum,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  if (ast.enums.some(([, value]) => typeof value !== "string")) {
    throw avroSchemaError("Numeric enums require an explicit encoding to an Avro-supported type")
  }
  const symbols = ast.enums.map(([, value]) => String(value))
  return symbols.every((symbol) => namePattern.test(symbol))
    ? compileStringEnum(symbols, ast, state, path)
    : "string"
}

const compileStringEnum = (
  symbols: ReadonlyArray<string>,
  ast: SchemaAST.AST,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  const existing = state.names.get(ast)
  if (existing !== undefined) return existing
  const name = resolveName(ast, state, path)
  const schema: AvroEnumSchema = {
    type: "enum",
    name: name.name,
    ...(name.namespace === undefined ? {} : { namespace: name.namespace }),
    ...docAndAliases(ast),
    symbols
  }
  return registerNamedSchema(ast, name.fullName, schema, state)
}

const compileArrayAst = (
  ast: SchemaAST.Arrays,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  if (ast.elements.length > 0 || ast.rest.length !== 1) {
    throw avroSchemaError(`Avro arrays must be homogeneous at ${formatPath(path)}`)
  }
  return {
    type: "array",
    items: compileAst(ast.rest[0], state, [...path, "Item"])
  }
}

const compileObjectAst = (
  ast: SchemaAST.Objects,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  if (ast.indexSignatures.length > 0) {
    if (ast.propertySignatures.length === 0 && ast.indexSignatures.length === 1) {
      const index = ast.indexSignatures[0]
      if (index.parameter._tag !== "String" && index.parameter._tag !== "TemplateLiteral") {
        throw avroSchemaError(`Avro maps require string keys at ${formatPath(path)}`)
      }
      return {
        type: "map",
        values: compileAst(index.type, state, [...path, "Value"])
      }
    }
    throw avroSchemaError(`Avro records cannot mix fixed fields and index signatures at ${formatPath(path)}`)
  }

  const name = resolveName(ast, state, path)
  const existing = state.names.get(ast)
  if (existing !== undefined) {
    return existing
  }
  // Reserve the name before descending so recursive fields can refer back to it.
  state.names.set(ast, name.fullName)

  const previousAst = state.astByName.get(name.fullName)
  if (previousAst !== undefined && previousAst !== ast) {
    throw avroSchemaError(`Duplicate Avro name ${name.fullName}`)
  }
  state.astByName.set(name.fullName, ast)

  // Children inherit the enclosing namespace, but share the global name tables.
  const childState: CompileState = {
    ...state,
    options: { ...state.options, ...(name.namespace === undefined ? {} : { namespace: name.namespace }) }
  }
  let tag: string | undefined
  const fields: Array<AvroRecordField> = []
  for (const property of ast.propertySignatures) {
    if (typeof property.name !== "string") {
      throw avroSchemaError(`Avro field names must be strings at ${formatPath(path)}`)
    }
    // Only a constant string tag can be reconstructed from branch metadata.
    if (
      state.options.omitTags &&
      property.name === "_tag" &&
      property.type._tag === "Literal" &&
      typeof property.type.literal === "string"
    ) {
      tag = property.type.literal
      continue
    }
    fields.push(compileField(property.name, property.type, childState, [...path, property.name]))
  }

  const schema: AvroRecordSchema = {
    type: "record",
    name: name.name,
    ...(name.namespace === undefined ? {} : { namespace: name.namespace }),
    ...docAndAliases(ast),
    ...(tag === undefined ? {} : { [EffectTagMetadataKey]: tag }),
    fields
  }
  return registerNamedSchema(ast, name.fullName, schema, state)
}

const compileField = (
  name: string,
  ast: SchemaAST.AST,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroRecordField => {
  const optional = SchemaAST.isOptional(ast)
  const compiled = compileAst(stripUndefined(ast), state, path)
  // Null encodes absence only when it was not already a valid value. In a
  // nullable field we preserve explicit null and cannot recover absence separately.
  const nullMeansAbsent = optional &&
    !(isUnion(compiled) ? compiled : [compiled]).some((member) => branchName(member) === "null")
  const type = optional ? nullable(compiled) : compiled
  const fieldAnnotations = ast.context?.annotations
  const doc = fieldAnnotations?.description ?? SchemaAST.resolveDescription(ast)
  const aliases = SchemaAST.resolveAt<ReadonlyArray<string>>(AvroAliasesAnnotationId)(ast)
  const fieldDefault = SchemaAST.resolveAt<unknown>(AvroDefaultAnnotationId)(ast)
  const order = SchemaAST.resolveAt<"ascending" | "descending" | "ignore">(AvroFieldOrderAnnotationId)(ast)

  return {
    name,
    type,
    ...(nullMeansAbsent ? { "x-effect-optional": true } : {}),
    ...(doc === undefined ? {} : { doc }),
    ...(aliases === undefined ? {} : { aliases }),
    ...(order === undefined ? {} : { order }),
    ...(optional ? { default: null } : fieldDefault === undefined ? {} : { default: fieldDefault })
  }
}

const compileUnionAst = (
  ast: SchemaAST.Union,
  state: CompileState,
  path: ReadonlyArray<string>
): AvroSchema => {
  const types = ast.types.map((type) => stripUndefined(type))
  const literals = types.filter((type): type is SchemaAST.Literal => type._tag === "Literal")
  if (
    literals.length === types.length &&
    literals.length > 0 &&
    literals.every((literal) => typeof literal.literal === "string" && namePattern.test(literal.literal))
  ) {
    return compileStringEnum(
      literals.map((literal) => String(literal.literal)),
      ast,
      state,
      path
    )
  }

  const union = uniqueUnion(types.map((type, index) => compileAst(type, state, [...path, `Member${index}`])))
  return union.length === 1 ? union[0] : union
}

const stripUndefined = (ast: SchemaAST.AST): SchemaAST.AST => {
  if (ast._tag !== "Union") {
    return ast._tag === "Undefined" || ast._tag === "Void" ? SchemaAST.null : ast
  }
  const types = ast.types.filter((type) => type._tag !== "Undefined" && type._tag !== "Void")
  if (types.length === 0) {
    return SchemaAST.null
  }
  if (types.length === 1) {
    return types[0]
  }
  return new SchemaAST.Union(
    types,
    ast.options,
    ast.annotations,
    ast.checks,
    ast.encoding,
    ast.context,
    ast.encodingChecks
  )
}

const nullable = (schema: AvroSchema): AvroSchema => {
  const members = isUnion(schema) ? schema : [schema]
  return uniqueUnion(["null", ...members])
}

const uniqueUnion = (schemas: ReadonlyArray<AvroSchema>): ReadonlyArray<AvroSchema> => {
  const seen = new Map<string, AvroSchema>()
  const out: Array<AvroSchema> = []
  for (const schema of schemas.flatMap((member) => isUnion(member) ? member : [member])) {
    const key = branchName(schema)
    const existing = seen.get(key)
    if (existing !== undefined) {
      if (JSON.stringify(existing) !== JSON.stringify(schema)) {
        throw avroSchemaError(`Distinct ${key} alternatives cannot be represented faithfully in an Avro union`)
      }
      continue
    }
    seen.set(key, schema)
    out.push(schema)
  }
  return out
}

const withLogicalAnnotations = <A extends AvroSchema>(ast: SchemaAST.AST, schema: A): A | AvroLogicalSchema => {
  const logicalType = SchemaAST.resolveAt<string>(AvroLogicalTypeAnnotationId)(ast)
  if (logicalType === undefined) {
    return schema
  }
  const precision = SchemaAST.resolveAt<number>(AvroPrecisionAnnotationId)(ast)
  const scale = SchemaAST.resolveAt<number>(AvroScaleAnnotationId)(ast)
  const annotations = {
    logicalType,
    ...(precision === undefined ? {} : { precision }),
    ...(scale === undefined ? {} : { scale })
  }
  if (typeof schema === "object" && !isUnion(schema)) return { ...schema, ...annotations }
  return { type: schema, ...annotations }
}

const hasIntCheck = (ast: SchemaAST.AST): boolean => {
  const checks = ast.checks
  if (checks === undefined) {
    return false
  }
  const visit = (check: SchemaAST.Check<unknown>): boolean => {
    if (check._tag === "Filter") {
      return check.annotations?.representation?.id === "effect/schema/isInt"
    }
    return check.checks.some(visit)
  }
  return checks.some(visit)
}

const docAndAliases = (ast: SchemaAST.AST) => {
  const doc = SchemaAST.resolveDescription(ast)
  const aliases = SchemaAST.resolveAt<ReadonlyArray<string>>(AvroAliasesAnnotationId)(ast)
  return {
    ...(doc === undefined ? {} : { doc }),
    ...(aliases === undefined ? {} : { aliases })
  }
}

const resolveName = (
  ast: SchemaAST.AST,
  state: CompileState,
  path: ReadonlyArray<string>
): { readonly name: string; readonly namespace?: string; readonly fullName: string } => {
  const annotatedName = SchemaAST.resolveAt<string>(AvroNameAnnotationId)(ast)
  const identifier = SchemaAST.resolveIdentifier(ast)
  const title = SchemaAST.resolveTitle(ast)
  const raw = annotatedName ?? identifier ?? title ?? path.join("_")
  const annotatedNamespace = SchemaAST.resolveAt<string>(AvroNamespaceAnnotationId)(ast)
  const split = splitName(raw)
  const namespace = split.namespace ?? annotatedNamespace ?? state.options.namespace
  let name = sanitizeName(split.name, "Type")
  if (annotatedName === undefined && identifier === undefined && title === undefined) {
    // Disambiguate generated paths only. Explicit name collisions must surface.
    const base = name
    let suffix = 2
    while (
      (state.schemas.has(fullName(name, namespace)) || state.astByName.has(fullName(name, namespace))) &&
      state.names.get(ast) !== fullName(name, namespace)
    ) {
      name = `${base}_${suffix++}`
    }
  }
  return {
    name,
    ...(namespace === undefined ? {} : { namespace }),
    fullName: namespace === undefined ? name : `${namespace}.${name}`
  }
}

const sanitizeName = (name: string, fallback: string): string => {
  const sanitized = name.replace(/[^A-Za-z0-9_]/g, "_").replace(/^[^A-Za-z_]/, "_")
  return namePattern.test(sanitized) ? sanitized : fallback
}

const registerNamedSchema = (
  ast: SchemaAST.AST,
  fullName: string,
  schema: AvroSchema,
  state: CompileState
): AvroSchema => {
  const existing = state.schemas.get(fullName)
  if (existing !== undefined) {
    if (JSON.stringify(existing) !== JSON.stringify(schema)) throw avroSchemaError(`Conflicting Avro name ${fullName}`)
    state.names.set(ast, fullName)
    return fullName
  }
  state.names.set(ast, fullName)
  state.astByName.set(fullName, ast)
  state.schemas.set(fullName, schema)
  return schema
}

const unsupported = (ast: SchemaAST.AST, path: ReadonlyArray<string>) =>
  avroSchemaError(`Unsupported Effect Schema AST ${ast._tag} at ${formatPath(path)}`, ast)

const formatPath = (path: ReadonlyArray<string>) => path.join(".")

// Replay imported JSON to retain defaults and logical metadata absent from the
// Effect AST. Share the surrounding definition table so repeated embeds become references.
const compileImported = (schema: AvroSchema, state: CompileState, namespace?: string): AvroSchema => {
  if (typeof schema === "string") return schema
  if (isUnion(schema)) return schema.map((member) => compileImported(member, state, namespace))
  if (isNamedSchema(schema)) {
    const name = fullName(schema.name, schema.namespace ?? namespace)
    const existing = state.schemas.get(name)
    if (existing !== undefined) {
      if (JSON.stringify(existing) !== JSON.stringify(schema)) throw avroSchemaError(`Conflicting Avro name ${name}`)
      return name
    }
    state.schemas.set(name, schema)
    if (schema.type === "record" || schema.type === "error") {
      return {
        ...schema,
        fields: schema.fields.map((field: AvroRecordField) => ({
          ...field,
          type: compileImported(field.type, state, splitName(name).namespace)
        }))
      }
    }
    return schema
  }
  if (isArraySchema(schema)) return { ...schema, items: compileImported(schema.items, state, namespace) }
  if (isMapSchema(schema)) return { ...schema, values: compileImported(schema.values, state, namespace) }
  return schema
}
