import type * as Avro from "@effect-avro/core"
import { Effect } from "effect"
import type { RegisteredSchema, SchemaReference, SchemaRegistryClient } from "./client.js"
import { type SchemaRegistryClientError, schemaRegistryError } from "./errors.js"
import { stableStringify } from "./json.js"

export const resolveDefinitions = (
  client: SchemaRegistryClient,
  root: RegisteredSchema
): Effect.Effect<ReadonlyArray<Avro.AvroSchema>, SchemaRegistryClientError> =>
  Effect.gen(function*() {
    const visited = new Set<string>()
    // A cycle or a second subject can point back to an already supplied schema.
    const schemaIds = new Set([root.id])
    const names = new Map<string, string>()
    const definitions: Array<Avro.AvroSchema> = []
    const visit = (reference: SchemaReference): Effect.Effect<void, SchemaRegistryClientError> =>
      Effect.gen(function*() {
        const key = JSON.stringify([reference.subject, reference.version])
        if (visited.has(key)) return
        visited.add(key)
        const registered = yield* client.getVersion(reference.subject, reference.version)
        const identity = stableStringify([registered.schema, registered.references])
        const previous = names.get(reference.name)
        if (previous !== undefined && previous !== identity) {
          return yield* Effect.fail(schemaRegistryError(`Conflicting schema reference ${reference.name}`))
        }
        names.set(reference.name, identity)
        if (schemaIds.has(registered.id)) return
        schemaIds.add(registered.id)
        for (const child of registered.references) yield* visit(child)
        definitions.push(registered.schema)
      })
    for (const reference of root.references) yield* visit(reference)
    return definitions
  })
