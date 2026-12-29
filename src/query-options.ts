import {
  MySqlLongData,
  type MySqlParameter,
  type MySqlParameterValue,
  type MySqlQueryAttribute,
  type MySqlQueryAttributes,
  type MySqlQueryOptions,
} from './types.js';

export type NormalizedQueryOptions = MySqlQueryOptions & { readonly parameters: readonly MySqlParameter[] };

// The pool and cursor forward these options, sometimes with a new signal or fetch size.
// Keep the marker on object spread so a large buffer is copied only once.
const captured = Symbol('captured query');

export function normalizeQueryOptions(
  input?: readonly MySqlParameter[] | MySqlQueryOptions,
): NormalizedQueryOptions {
  if (input === undefined) return { parameters: [] };
  const options: MySqlQueryOptions = Array.isArray(input) ? { parameters: input } : input as MySqlQueryOptions;
  if (options === null || typeof options !== 'object' ||
    (Object.getPrototypeOf(options) !== Object.prototype && Object.getPrototypeOf(options) !== null)) {
    throw new TypeError('Query options must be an object or an array of parameters');
  }
  if (captured in options) return options as NormalizedQueryOptions;
  const { parameters = [], attributes, signal } = options;
  if (!Array.isArray(parameters)) throw new TypeError('Query parameters must be an array');
  if (signal !== undefined && !(signal instanceof AbortSignal)) throw new TypeError('signal must be an AbortSignal');

  const snapshot = {
    [captured]: true,
    parameters: Array.from(parameters, captureParameter),
    ...(attributes === undefined ? {} : { attributes: captureAttributes(attributes) }),
    ...(signal === undefined ? {} : { signal }),
  };
  return snapshot;
}

function captureParameter(value: MySqlParameter): MySqlParameter {
  if (!(value instanceof MySqlLongData)) return captureValue(value);
  const { source, type } = value;
  if (source instanceof Uint8Array) return new MySqlLongData(Buffer.from(source), type);
  if (Array.isArray(source)) {
    const chunks = source.map((chunk) => chunk instanceof Uint8Array ? Buffer.from(chunk) : chunk);
    return new MySqlLongData(chunks, type);
  }
  // Strings are immutable. Streams and other iterables produce their data at execution time.
  return value;
}

function captureValue(value: MySqlParameterValue | Uint8Array): MySqlParameterValue {
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (value instanceof Date) return new Date(value.getTime());
  if (value === null || typeof value === 'string' || typeof value === 'number' ||
    typeof value === 'bigint' || typeof value === 'boolean') return value;
  throw new TypeError('Expected a supported MySQL parameter value');
}

function captureAttributes(attributes: MySqlQueryAttributes): readonly MySqlQueryAttribute[] {
  if (Array.isArray(attributes)) {
    return Array.from(attributes, (attribute) => {
      if (attribute === null || typeof attribute !== 'object' || typeof attribute.name !== 'string') {
        throw new TypeError('Query attributes must contain a string name and supported value');
      }
      return { name: attribute.name, value: captureValue(attribute.value) };
    });
  }
  if (attributes === null || typeof attributes !== 'object' ||
    (Object.getPrototypeOf(attributes) !== Object.prototype && Object.getPrototypeOf(attributes) !== null)) {
    throw new TypeError('Query attributes must be a record or an array of named values');
  }
  return Object.entries(attributes).map(([name, value]) => ({ name, value: captureValue(value) }));
}
