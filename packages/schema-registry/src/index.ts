export {
  checkCompatibility,
  CompatibilityResult,
  type FetchLike,
  getById,
  getId,
  getLatest,
  getVersion,
  makeClient,
  register,
  RegisteredSchema,
  RegisterSchemaRequest,
  SchemaReference,
  SchemaRegistry,
  SchemaRegistryAuth,
  type SchemaRegistryClient,
  SchemaRegistryClientOptions
} from "./internal/client.js"
export { decode, decodeWithRegistry, encode, encodeWithRegistry, RegistryEncodeOptions } from "./internal/codecs.js"
export {
  InvalidRegistryFrame,
  type SchemaRegistryClientError,
  SchemaRegistryError,
  SchemaRegistryHttpError
} from "./internal/errors.js"
export {
  ConfluentFrame,
  decodeConfluentFrame,
  encodeConfluentFrame,
  subjectName,
  SubjectNameInput,
  SubjectNameStrategy
} from "./internal/framing.js"
