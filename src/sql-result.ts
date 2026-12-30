import { MYSQL_BINARY_COLLATION_ID } from './protocol/charset.js';
import { MySqlColumnFlag, MySqlColumnType } from './protocol/messages.js';
import { mapResult, type Mapping, type SqlColumn, type SqlResult } from './sql-rows.js';
import { bytes, decimal, integerType, temporal, text } from './sql-values.js';
import type { MySqlQueryRow, MySqlResultColumnDefinition } from './types.js';

/** Describe SQL columns without opening a row stream. */
export function toMySqlColumns(columns: readonly SqlColumn[]): MySqlResultColumnDefinition[] {
  return columns.map((column) => compile(column).column);
}

/** Serve a schema-bearing SQL result through text queries and prepared statements. */
export function toMySqlResult(source: SqlResult) {
  return mapResult(source, compile);
}

function compile({ name, type }: SqlColumn): Mapping<MySqlResultColumnDefinition, MySqlQueryRow[number]> {
  const sql = type.trim().toUpperCase();
  const field = (
    type: MySqlColumnType,
    encode: (value: unknown) => MySqlQueryRow[number],
    columnLength: number,
    decimals = 0,
  ) => ({
    column: { name, type, columnLength, decimals, characterSet: MYSQL_BINARY_COLLATION_ID },
    encode,
  });
  const int = integerType(sql);
  if (int) {
    return integerColumn(name, int);
  }
  const fixed = /^DECIMAL\((\d+),\s*(\d+)\)$/.exec(sql);
  if (fixed) {
    const precision = Number(fixed[1]);
    const scale = Number(fixed[2]);
    if (precision < 1 || precision > 65 || scale > 30 || scale > precision) {
      throw new RangeError('Invalid MySQL decimal type');
    }
    return field(
      MySqlColumnType.NewDecimal,
      (value) => decimal(value, precision, scale),
      precision + (scale ? 2 : 1),
      scale,
    );
  }
  if (sql === 'BOOLEAN') {
    return field(
      MySqlColumnType.Tiny,
      (value) => {
        if (typeof value !== 'boolean') {
          throw new TypeError('Expected a boolean');
        }
        return value;
      },
      1,
    );
  }
  if (sql === 'FLOAT' || sql === 'REAL' || sql === 'DOUBLE') {
    const single = sql !== 'DOUBLE';
    return field(
      single ? MySqlColumnType.Float : MySqlColumnType.Double,
      (value) => {
        if (typeof value !== 'number' || !Number.isFinite(single ? Math.fround(value) : value)) {
          throw new RangeError('Expected a finite floating-point number');
        }
        return value;
      },
      single ? 12 : 22,
      31,
    );
  }
  if (sql === 'VARBINARY' || sql === 'BLOB') {
    const flags = MySqlColumnFlag.Blob | MySqlColumnFlag.Binary;
    return {
      column: {
        name,
        type: MySqlColumnType.Blob,
        characterSet: MYSQL_BINARY_COLLATION_ID,
        flags,
        columnLength: 0xffff_ffff,
      },
      encode: bytes,
    };
  }
  if (sql === 'DATE') {
    return field(MySqlColumnType.Date, (value) => temporal(value), 10);
  }
  const timestamp = /^TIMESTAMP(?:\(([0-6])\))?$/.exec(sql);
  if (timestamp) {
    const scale = Number(timestamp[1] ?? 6);
    return field(MySqlColumnType.DateTime, (value) => temporal(value, scale), scale ? 20 + scale : 19, scale);
  }
  if (/^(?:(?:VAR)?CHAR(?:\(\d+\))?|TEXT|UUID|JSON|UNKNOWN|NULL)$/.test(sql)) {
    return { column: { name, type: MySqlColumnType.VarString }, encode: text };
  }
  throw new TypeError(`Unsupported SQL type ${type} for column ${name}. Cast it to VARCHAR in the query`);
}

function integerColumn(name: string, { bits, unsigned, encode }: NonNullable<ReturnType<typeof integerType>>) {
  const column = (type: MySqlColumnType, columnLength: number) => ({
    name,
    type,
    columnLength,
    characterSet: MYSQL_BINARY_COLLATION_ID,
    flags: unsigned ? MySqlColumnFlag.Unsigned : 0,
  });
  switch (bits) {
    case 8:
      return { column: column(MySqlColumnType.Tiny, unsigned ? 3 : 4), encode };
    case 16:
      return { column: column(MySqlColumnType.Short, unsigned ? 5 : 6), encode };
    case 32:
      return { column: column(MySqlColumnType.Long, unsigned ? 10 : 11), encode };
    case 64:
      return { column: column(MySqlColumnType.LongLong, 20), encode };
    default:
      return {
        column: column(MySqlColumnType.NewDecimal, unsigned ? 39 : 40),
        encode: (value: unknown) => String(encode(value)),
      };
  }
}
