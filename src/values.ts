import { MySqlError } from './errors.js';
import {
  decodeMySqlString,
  isSupportedMySqlCharacterSet,
  MYSQL_BINARY_COLLATION_ID,
  MYSQL_UTF8MB4_BINARY_COLLATION_ID,
} from './protocol/charset.js';
import { MySqlColumnType } from './protocol/messages.js';
import { isBinaryColumn } from './protocol/prepared.js';
import type { MySqlFieldValue, MySqlQueryResult, MySqlResultColumn } from './types.js';

/** Turns the text MySQL sent for one value into a JavaScript value. SQL NULL and binary columns never reach a decoder. */
export type MySqlValueDecoder = (text: string, column: MySqlResultColumn) => unknown;
/** Decoders by column type, for example `{ [MySqlColumnType.NewDecimal]: Number }`. */
export type MySqlValueDecoders = { readonly [Type in MySqlColumnType]?: MySqlValueDecoder | undefined };
/** A row whose columns were not described with a type parameter. */
export type MySqlRow = Record<string, unknown>;

const defaultDecoders: MySqlValueDecoders = {
  [MySqlColumnType.Tiny]: Number,
  [MySqlColumnType.Short]: Number,
  [MySqlColumnType.Int24]: Number,
  [MySqlColumnType.Long]: Number,
  [MySqlColumnType.LongLong]: BigInt,
  [MySqlColumnType.Year]: Number,
  [MySqlColumnType.Float]: Number,
  [MySqlColumnType.Double]: Number,
  [MySqlColumnType.Json]: (text) => JSON.parse(text),
};

// Node 22.15 includes JSON source text and raw primitives, ahead of the ES2024 type definitions.
const { rawJSON } = JSON as JSON & { rawJSON(source: string): object };

/**
 * A JSON column decoder that preserves numeric tokens through JSON.stringify.
 * Unsafe integers and numbers whose spelling would change become JSON.rawJSON values.
 * Use with `decoders: { [MySqlColumnType.Json]: decodeLosslessJson }`.
 */
export function decodeLosslessJson(text: string): unknown {
  // Short integers retain every digit. Skip the reviver walk unless a token can need it.
  if (!/-0|\d[.eE]|\d{16}/.test(text)) return JSON.parse(text);
  return JSON.parse(text, (_key, value, context?: { source: string }) => {
    if (typeof value !== 'number') return value;
    const source = context!.source;
    if ((Number.isInteger(value) && !Number.isSafeInteger(value)) || String(value) !== source) return rawJSON(source);
    return value;
  });
}

/**
 * Turns the positional rows of a query result into objects keyed by column name.
 *
 * Integers up to 32 bits, FLOAT, DOUBLE and YEAR become numbers, BIGINT a bigint, JSON a parsed value, and binary
 * columns bytes. Every other type stays text: DECIMAL to keep its digits, dates because MySQL sends no time zone.
 */
export function decodeRows<Row extends object = MySqlRow>(
  result: Pick<MySqlQueryResult, 'columns' | 'rows' | 'metadataAvailable'>,
  decoders: MySqlValueDecoders = {},
): Row[] {
  return result.rows.map(rowDecoder<Row>(result, decoders));
}

/** Decode each column by position. Repeated column names are preserved. */
export function decodeRowArrays<Row extends readonly unknown[] = unknown[]>(
  result: Pick<MySqlQueryResult, 'columns' | 'rows' | 'metadataAvailable'>,
  decoders: MySqlValueDecoders = {},
): Row[] {
  if (result.metadataAvailable === false) {
    throw new MySqlError('Typed rows require column metadata. Read raw values with query()');
  }
  const readers = result.columns.map((column) => createValueReader(column, decoders));
  return result.rows.map((row) => {
    const values = new Array<unknown>(readers.length);
    for (let i = 0; i < readers.length; i++) values[i] = readers[i]!(row[i] ?? null);
    return values as unknown as Row;
  });
}

export function rowDecoder<Row extends object>(
  { columns, metadataAvailable }: Pick<MySqlQueryResult, 'columns' | 'metadataAvailable'>,
  decoders: MySqlValueDecoders = {},
): (row: readonly RawValue[]) => Row {
  if (metadataAvailable === false) {
    throw new MySqlError('The server sent rows without column names: read them by position with query()');
  }
  const names = new Set<string>();
  for (const { name } of columns) {
    if (names.has(name)) {
      throw new MySqlError(`Two result columns are named "${name}": rename one with AS, or read rows by position with query()`, { code: 'ER_DUP_FIELDNAME' });
    }
    names.add(name);
  }
  const readers = columns.map((column) => createValueReader(column, decoders));
  if (names.has('__proto__')) {
    return (row) => Object.fromEntries(readers.map((read, index) => [columns[index]?.name, read(row[index] ?? null)])) as Row;
  }
  return (row) => {
    const object: Record<string, unknown> = {};
    for (let index = 0; index < columns.length; index += 1) {
      const name = columns[index]?.name;
      if (name !== undefined) object[name] = readers[index]?.(row[index] ?? null);
    }
    return object as Row;
  };
}

/** Values that are neither text nor bytes are already decoded, so they pass unchanged. */
type RawValue = MySqlFieldValue | number | bigint;

function createValueReader(column: MySqlResultColumn, decoders: MySqlValueDecoders): (value: RawValue) => unknown {
  if (isBinaryColumn(column)) return (value) => value;
  const decoder = decoders[column.type] ?? defaultDecoders[column.type];
  const characterSet = textCharacterSet(column);
  // Bytes in a character set that this package does not know stay bytes.
  const isKnownCharacterSet = isSupportedMySqlCharacterSet(characterSet);
  return (value) => {
    if (value instanceof Uint8Array && isKnownCharacterSet) value = decodeMySqlString(value, characterSet);
    return decoder === undefined || typeof value !== 'string' ? value : decoder(value, column);
  };
}

/** Numbers, dates and JSON can be labelled as binary even though their values are text. */
function textCharacterSet(column: MySqlResultColumn): number {
  if (column.jsonCharacterSet !== undefined) return column.jsonCharacterSet;
  return column.characterSet === MYSQL_BINARY_COLLATION_ID ? MYSQL_UTF8MB4_BINARY_COLLATION_ID : column.characterSet;
}
