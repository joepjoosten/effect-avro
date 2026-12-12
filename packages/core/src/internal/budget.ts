import { Schema } from "effect"
import { avroError } from "./errors.js"

/** Resource limits for one input. Collection item counts span every block of a collection. */
export const DecodeLimits = Schema.Struct({
  maxDepth: Schema.optionalKey(Schema.Number),
  maxValues: Schema.optionalKey(Schema.Number),
  maxCollectionItems: Schema.optionalKey(Schema.Number),
  maxBytes: Schema.optionalKey(Schema.Number),
  maxBlockBytes: Schema.optionalKey(Schema.Number)
})
export type DecodeLimits = typeof DecodeLimits.Type

export const defaultDecodeLimits: Required<DecodeLimits> = Object.freeze({
  maxDepth: 128,
  maxValues: 1_000_000,
  maxCollectionItems: 1_000_000,
  maxBytes: 64 * 1024 * 1024,
  maxBlockBytes: 16 * 1024 * 1024
})

/** Share one budget across partial decodes belonging to the same input. */
export class DecodeBudget {
  readonly limits: Required<DecodeLimits>
  private depth = 0
  private values = 0
  private bytes = 0

  constructor(limits: DecodeLimits = {}) {
    this.limits = { ...defaultDecodeLimits, ...limits }
    for (const [key, value] of Object.entries(this.limits)) {
      if (!Number.isSafeInteger(value) || value < 0) throw avroError(`Invalid decode limit ${key}: ${value}`)
    }
  }

  enter(): void {
    if (++this.depth > this.limits.maxDepth) throw avroError("Avro decode maxDepth exceeded")
    if (++this.values > this.limits.maxValues) throw avroError("Avro decode maxValues exceeded")
  }

  leave(): void {
    this.depth--
  }

  // Check capacity before iterating. Each item is charged once by enter().
  collection(count: number, previous = 0): void {
    if (!Number.isSafeInteger(count) || count < 0 || count > this.limits.maxCollectionItems - previous) {
      throw avroError("Avro decode maxCollectionItems exceeded")
    }
    if (count > this.limits.maxValues - this.values) throw avroError("Avro decode maxValues exceeded")
  }

  consumeBytes(size: number): void {
    if (!Number.isSafeInteger(size) || size < 0 || size > this.limits.maxBytes - this.bytes) {
      throw avroError("Avro decode maxBytes exceeded")
    }
    this.bytes += size
  }
}
