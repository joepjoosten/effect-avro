import { Schema } from "effect"

/** A schema, encoding or decoding failure, optionally carrying the original cause. */
export class AvroError extends Schema.TaggedError<AvroError>()("AvroError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect())
}) {}

export const avroError = (message: string, cause?: unknown): AvroError =>
  cause === undefined ? new AvroError({ message }) : new AvroError({ message, cause })
