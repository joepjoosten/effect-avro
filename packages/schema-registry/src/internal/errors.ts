import * as Avro from "@effect-avro/core"
import { Schema } from "effect"

export class SchemaRegistryError extends Schema.TaggedError<SchemaRegistryError>()("SchemaRegistryError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect())
}) {}

export class SchemaRegistryHttpError extends Schema.TaggedError<SchemaRegistryHttpError>()(
  "SchemaRegistryHttpError",
  {
    message: Schema.String,
    status: Schema.Number,
    body: Schema.String
  }
) {}

export class InvalidRegistryFrame extends Schema.TaggedError<InvalidRegistryFrame>()("InvalidRegistryFrame", {
  message: Schema.String
}) {}

export type SchemaRegistryClientError = SchemaRegistryError | SchemaRegistryHttpError | InvalidRegistryFrame

export const message = (error: unknown): string => error instanceof Error ? error.message : String(error)

export const registryOrAvroError = (error: unknown): SchemaRegistryClientError | Avro.AvroError =>
  isSchemaRegistryClientError(error) || error instanceof Avro.AvroError
    ? error
    : schemaRegistryError(message(error), error)

export const isSchemaRegistryClientError = (error: unknown): error is SchemaRegistryClientError =>
  error instanceof SchemaRegistryError ||
  error instanceof SchemaRegistryHttpError ||
  error instanceof InvalidRegistryFrame

export const schemaRegistryError = (message: string, cause?: unknown): SchemaRegistryError =>
  cause === undefined ? new SchemaRegistryError({ message }) : new SchemaRegistryError({ message, cause })

export const schemaRegistryHttpError = (status: number, body: string): SchemaRegistryHttpError =>
  new SchemaRegistryHttpError({
    message: `Schema Registry request failed with HTTP ${status}: ${body}`,
    status,
    body
  })

export const invalidRegistryFrame = (message: string): InvalidRegistryFrame => new InvalidRegistryFrame({ message })
