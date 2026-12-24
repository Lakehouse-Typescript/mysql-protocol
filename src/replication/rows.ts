import { MySqlError, MySqlProtocolError } from '../errors.js';
import { createCellReader } from '../protocol/cells.js';
import { isSupportedMySqlCharacterSet, MYSQL_BINARY_COLLATION_ID, MYSQL_UTF8MB4_BINARY_COLLATION_ID } from '../protocol/charset.js';
import { BufferReader } from '../protocol/codec.js';
import { MySqlColumnFlag, MySqlColumnType } from '../protocol/messages.js';
import { formatBinaryFloat } from '../protocol/prepared.js';
import type { MySqlResultColumn } from '../types.js';
import { rowDecoder, type MySqlRow, type MySqlValueDecoders } from '../values.js';
import {
  formatFraction,
  formatPackedDateTime,
  formatPackedTime,
  formatUnixTime,
  getBinaryDecimalLength,
  pad,
  readBinaryDecimal,
} from './binary-values.js';
import { binaryJsonToText } from './binary-json.js';
import { MySqlBinlogEventType, type MySqlBinlogEvent, type MySqlBinlogRowsEvent, type MySqlBinlogTableMapEvent } from './binlog.js';

/** What the binary log can leave out about a column. */
export interface MySqlBinlogColumnDescription {
  readonly name: string;
  /** Whether an integer column is `UNSIGNED`. MySQL 5.7 does not log this. */
  readonly unsigned?: boolean | undefined;
  /** Collation ID of a text column, or 63 for a binary one. MySQL 5.7 does not log this. */
  readonly characterSet?: number | undefined;
  /** Labels of an `ENUM` or `SET` column, in the order of its definition. */
  readonly labels?: readonly string[] | undefined;
}

export interface MySqlBinlogRowsOptions {
  /**
   * Columns of the table, in the order of its definition. Needed unless the server runs with `binlog_row_metadata = FULL`, because
   * the log otherwise has no column names. Called with the database and table of each event.
   */
  readonly describeTable?: ((schema: string, table: string) => readonly (string | MySqlBinlogColumnDescription)[] | undefined) | undefined;
  /** Decoders by column type, as in the client options. */
  readonly decoders?: MySqlValueDecoders | undefined;
}

/** One row that a statement inserted, updated, or deleted. */
export interface MySqlBinlogRowChange<Row extends object = MySqlRow> {
  readonly type: 'insert' | 'update' | 'delete';
  readonly schema: string;
  readonly table: string;
  /** The row before an update or delete. */
  readonly before?: Row;
  /** The row after an insert or update. */
  readonly after?: Row;
}

/** A value of a row image, as the text or bytes that a query would return, or a number where the labels are not known. */
type CellReader = (reader: BufferReader, data: Buffer) => string | Buffer | number | bigint;

interface LoggedColumn {
  readonly column: MySqlResultColumn;
  readonly read: CellReader;
}

/**
 * Returns the rows that an event changed, as objects like `client.queryRows()` returns. Events that change no rows give an empty
 * array, and a compressed transaction gives the changes of all its events.
 *
 * `TIMESTAMP` values are text in UTC, because the log has no session time zone. With `binlog_row_image = MINIMAL`, rows contain
 * only the logged columns.
 *
 * @example
 * for await (const event of stream) {
 *   for (const { type, table, before, after } of decodeBinlogRows(event)) console.log(type, table, before, after);
 * }
 */
export function decodeBinlogRows<Row extends object = MySqlRow>(
  event: MySqlBinlogEvent,
  options: MySqlBinlogRowsOptions = {},
): MySqlBinlogRowChange<Row>[] {
  if (event.transactionPayload !== undefined) {
    return event.transactionPayload.events.flatMap((embedded) => decodeBinlogRows<Row>(embedded, options));
  }
  const { rows } = event;
  // A statement can end with an event that has no rows and belongs to no table.
  if (rows === undefined || rows.rowData.length === 0) return [];
  const { tableMap } = rows;
  if (tableMap === undefined) {
    throw new MySqlError('The row event came without the description of its table: start replication before the statement that logged it');
  }
  const type = getChangeType(event.header.type);
  const { schema, table } = tableMap;
  const columns = readColumns(tableMap, options.describeTable?.(schema, table));
  const reader = new BufferReader(rows.rowData);
  const first = createImageReader<Row>(columns, rows.columnsPresentBefore, reader, rows, options.decoders);
  const second = rows.columnsPresentAfter === undefined
    ? undefined
    : createImageReader<Row>(columns, rows.columnsPresentAfter, reader, rows, options.decoders);

  const changes: MySqlBinlogRowChange<Row>[] = [];
  while (reader.remaining > 0) {
    const row = first();
    if (type === 'insert') changes.push({ type, schema, table, after: row });
    else if (second === undefined) changes.push({ type, schema, table, before: row });
    else changes.push({ type, schema, table, before: row, after: second() });
  }
  return changes;
}

function getChangeType(eventType: number): MySqlBinlogRowChange['type'] {
  switch (eventType) {
    case MySqlBinlogEventType.WriteRowsV1:
    case MySqlBinlogEventType.WriteRowsV2:
      return 'insert';
    case MySqlBinlogEventType.UpdateRowsV1:
    case MySqlBinlogEventType.UpdateRowsV2:
      return 'update';
    case MySqlBinlogEventType.DeleteRowsV1:
    case MySqlBinlogEventType.DeleteRowsV2:
      return 'delete';
    default:
      throw new MySqlError("Partial JSON updates cannot be read: set the server's binlog_row_value_options to ''", { code: 'ER_NOT_SUPPORTED_YET' });
  }
}

/** Reads one row image: a bit for each logged column that is NULL, then the other values. */
function createImageReader<Row extends object>(
  columns: readonly LoggedColumn[],
  present: Buffer,
  reader: BufferReader,
  { rowData }: MySqlBinlogRowsEvent,
  decoders: MySqlValueDecoders | undefined,
): () => Row {
  const logged = columns.filter((_, index) => hasBit(present, index));
  const toObject = rowDecoder<Row>({ columns: logged.map(({ column }) => column) }, decoders);
  const bitmapLength = Math.ceil(logged.length / 8);
  if (bitmapLength === 0) throw new MySqlError('The row event has no columns, so its rows cannot be told apart', { code: 'ER_NOT_SUPPORTED_YET' });
  return () => {
    const nulls = rowData.subarray(reader.skip(bitmapLength));
    return toObject(logged.map(({ read }, index) => hasBit(nulls, index) ? null : read(reader, rowData)));
  };
}

function hasBit(bitmap: Buffer, index: number): boolean {
  return ((bitmap[index >> 3] ?? 0) & (1 << (index & 7))) !== 0;
}

function readColumns(
  tableMap: MySqlBinlogTableMapEvent,
  descriptions: readonly (string | MySqlBinlogColumnDescription)[] | undefined,
): readonly LoggedColumn[] {
  const types = readStoredTypes(tableMap);
  const logged = readOptionalMetadata(tableMap.optionalMetadata, types);
  if (descriptions !== undefined && descriptions.length !== types.length) {
    throw new MySqlError(`describeTable returned ${descriptions.length} columns for ${tableMap.schema}.${tableMap.table}, but the log has ${types.length}`);
  }
  if (descriptions === undefined && logged.names.length !== types.length) {
    throw new MySqlError(`The log has no column names for ${tableMap.schema}.${tableMap.table}: set the server's binlog_row_metadata to FULL, or pass describeTable`);
  }
  return types.map((stored, index) => {
    const given = descriptions?.[index];
    const description = typeof given === 'string' ? { name: given } : given;
    const unsigned = logged.unsigned.get(index) ?? description?.unsigned ?? false;
    const labels = logged.labels.get(index) ?? description?.labels;
    const characterSet = logged.characterSets.get(index) ?? description?.characterSet;
    const isEnum = stored.type === MySqlColumnType.Enum;
    const isSet = stored.type === MySqlColumnType.Set;
    const column: MySqlResultColumn = Object.freeze({
      catalog: 'def',
      schema: tableMap.schema,
      table: tableMap.table,
      originalTable: tableMap.table,
      name: description?.name ?? logged.names[index] ?? '',
      originalName: description?.name ?? logged.names[index] ?? '',
      characterSet: isTextType(stored.type) ? characterSet ?? MYSQL_BINARY_COLLATION_ID
        : isEnum || isSet ? MYSQL_UTF8MB4_BINARY_COLLATION_ID : MYSQL_BINARY_COLLATION_ID,
      columnLength: 0,
      type: getResultType(stored.type),
      flags: (hasBit(tableMap.nullableColumns, index) ? 0 : MySqlColumnFlag.NotNull) |
        (unsigned ? MySqlColumnFlag.Unsigned : 0) |
        (isEnum ? MySqlColumnFlag.Enum : 0) |
        (isSet ? MySqlColumnFlag.Set : 0),
      decimals: stored.type === MySqlColumnType.NewDecimal ? stored.scale : stored.fraction,
      index,
    });
    return { column, read: createReader(stored, column, unsigned, labels, characterSet === MYSQL_BINARY_COLLATION_ID) };
  });
}

/** The type of a column in the result of a query, where several storage types share one. */
function getResultType(type: MySqlColumnType): MySqlColumnType {
  switch (type) {
    case MySqlColumnType.VarChar: return MySqlColumnType.VarString;
    case MySqlColumnType.Enum:
    case MySqlColumnType.Set: return MySqlColumnType.String;
    case MySqlColumnType.Timestamp2: return MySqlColumnType.Timestamp;
    case MySqlColumnType.DateTime2: return MySqlColumnType.DateTime;
    case MySqlColumnType.Time2: return MySqlColumnType.Time;
    default: return type;
  }
}

interface StoredType {
  readonly type: MySqlColumnType;
  /** Longest value in bytes, bytes of the length in front of a value, or bytes of a number, depending on the type. */
  readonly size: number;
  readonly scale: number;
  /** Digits after the second. */
  readonly fraction: number;
}

/** Reads the type of each column with its parameters. Their number of bytes depends on the type. */
function readStoredTypes({ columnTypes, columnMetadata }: MySqlBinlogTableMapEvent): StoredType[] {
  const metadata = new BufferReader(columnMetadata);
  return [...columnTypes].map((type): StoredType => {
    const plain = { type: type as MySqlColumnType, size: 0, scale: 0, fraction: 0 };
    switch (type as MySqlColumnType) {
      case MySqlColumnType.Float:
      case MySqlColumnType.Double:
      case MySqlColumnType.Blob:
      case MySqlColumnType.TinyBlob:
      case MySqlColumnType.MediumBlob:
      case MySqlColumnType.LongBlob:
      case MySqlColumnType.Geometry:
      case MySqlColumnType.Json:
      case MySqlColumnType.Vector:
        return { ...plain, size: metadata.readUInt8() };
      case MySqlColumnType.VarChar:
      case MySqlColumnType.VarString:
        return { ...plain, size: metadata.readUInt16LE() };
      case MySqlColumnType.Bit: {
        const bits = metadata.readUInt8();
        return { ...plain, size: metadata.readUInt8() + (bits > 0 ? 1 : 0) };
      }
      case MySqlColumnType.NewDecimal:
        return { ...plain, size: metadata.readUInt8(), scale: metadata.readUInt8() };
      case MySqlColumnType.Timestamp2:
      case MySqlColumnType.DateTime2:
      case MySqlColumnType.Time2:
        return { ...plain, fraction: metadata.readUInt8() };
      case MySqlColumnType.String: {
        // Also used for ENUM and SET. Two bits of the length are hidden, inverted, in the byte with the type.
        const first = metadata.readUInt8();
        const second = metadata.readUInt8();
        if (first === 0) return { ...plain, size: second };
        return { ...plain, type: (first | 0x30) as MySqlColumnType, size: second | ((~first & 0x30) << 4) };
      }
      case MySqlColumnType.Tiny:
      case MySqlColumnType.Short:
      case MySqlColumnType.Int24:
      case MySqlColumnType.Long:
      case MySqlColumnType.LongLong:
      case MySqlColumnType.Year:
      case MySqlColumnType.Date:
      case MySqlColumnType.Time:
      case MySqlColumnType.DateTime:
      case MySqlColumnType.Timestamp:
        return plain;
      default:
        throw new MySqlError(`Rows with a column of type ${type} cannot be read`, { code: 'ER_NOT_SUPPORTED_YET' });
    }
  });
}

function isTextType(type: MySqlColumnType): boolean {
  return type === MySqlColumnType.VarChar || type === MySqlColumnType.VarString || type === MySqlColumnType.String ||
    type === MySqlColumnType.Blob || type === MySqlColumnType.TinyBlob || type === MySqlColumnType.MediumBlob ||
    type === MySqlColumnType.LongBlob;
}

/** Types that have a bit in the list of unsigned columns. MySQL counts YEAR among them. */
function isNumericType(type: MySqlColumnType): boolean {
  return type === MySqlColumnType.Year || type === MySqlColumnType.Tiny || type === MySqlColumnType.Short || type === MySqlColumnType.Int24 ||
    type === MySqlColumnType.Long || type === MySqlColumnType.LongLong || type === MySqlColumnType.NewDecimal ||
    type === MySqlColumnType.Float || type === MySqlColumnType.Double;
}

interface OptionalMetadata {
  readonly names: readonly string[];
  readonly unsigned: ReadonlyMap<number, boolean>;
  readonly characterSets: ReadonlyMap<number, number>;
  readonly labels: ReadonlyMap<number, readonly string[]>;
}

/** Reads what MySQL 8.0 and later add about the columns. Each field lists only the columns it applies to. */
function readOptionalMetadata(metadata: Buffer, types: readonly StoredType[]): OptionalMetadata {
  const indexesOf = (matches: (type: MySqlColumnType) => boolean): number[] =>
    types.flatMap(({ type }, index) => matches(type) ? [index] : []);
  const textColumns = indexesOf(isTextType);
  const labelColumns = indexesOf((type) => type === MySqlColumnType.Enum || type === MySqlColumnType.Set);
  const names: string[] = [];
  const unsigned = new Map<number, boolean>();
  const characterSets = new Map<number, number>();
  const labelCharacterSets = new Map<number, number>();
  const encodedLabels = new Map<number, readonly Buffer[]>();

  const readDefault = (field: BufferReader, columns: readonly number[], target: Map<number, number>): void => {
    const defaultCharacterSet = readNumber(field);
    for (const index of columns) target.set(index, defaultCharacterSet);
    while (field.remaining > 0) {
      const index = columns[readNumber(field)];
      const characterSet = readNumber(field);
      if (index !== undefined) target.set(index, characterSet);
    }
  };
  const readEach = (field: BufferReader, columns: readonly number[], target: Map<number, number>): void => {
    for (const index of columns) target.set(index, readNumber(field));
  };
  const readLabels = (field: BufferReader, type: MySqlColumnType): void => {
    for (const index of indexesOf((candidate) => candidate === type)) {
      encodedLabels.set(index, Array.from({ length: readNumber(field) }, () => readBytes(field)));
    }
  };

  const reader = new BufferReader(metadata);
  while (reader.remaining > 0) {
    const kind = reader.readUInt8();
    const field = new BufferReader(readBytes(reader));
    switch (kind) {
      case 1: {
        const bits = field.readRemaining();
        for (const [position, index] of indexesOf(isNumericType).entries()) {
          unsigned.set(index, ((bits[position >> 3] ?? 0) & (0x80 >> (position & 7))) !== 0);
        }
        break;
      }
      case 2: readDefault(field, textColumns, characterSets); break;
      case 3: readEach(field, textColumns, characterSets); break;
      case 4: while (field.remaining > 0) names.push(readBytes(field).toString('utf8')); break;
      case 5: readLabels(field, MySqlColumnType.Set); break;
      case 6: readLabels(field, MySqlColumnType.Enum); break;
      case 10: readDefault(field, labelColumns, labelCharacterSets); break;
      case 11: readEach(field, labelColumns, labelCharacterSets); break;
      default: break;
    }
  }

  const labels = new Map<number, readonly string[]>();
  for (const [index, encoded] of encodedLabels) {
    const characterSet = labelCharacterSets.get(index) ?? MYSQL_UTF8MB4_BINARY_COLLATION_ID;
    // Without a decoder for the character set, the caller gets numbers, which are at least right.
    if (characterSet !== MYSQL_BINARY_COLLATION_ID && !isSupportedMySqlCharacterSet(characterSet)) continue;
    const read = createCellReader({ type: MySqlColumnType.VarString, flags: 0, characterSet }, MYSQL_UTF8MB4_BINARY_COLLATION_ID, false);
    labels.set(index, encoded.map((label) => String(read(label, 0, label.length))));
  }
  return { names, unsigned, characterSets, labels };
}

function readNumber(reader: BufferReader): number {
  const value = reader.readLengthEncodedNumber();
  if (value === null) throw new MySqlProtocolError('Column metadata of the binary log contains an unexpected NULL');
  return value;
}

function readBytes(reader: BufferReader): Buffer {
  return reader.readBytes(readNumber(reader));
}

/** Chooses how values of a column are read. Each type is stored in its own way. */
function createReader(
  { type, size, scale, fraction }: StoredType,
  column: MySqlResultColumn,
  unsigned: boolean,
  labels: readonly string[] | undefined,
  isBinary: boolean,
): CellReader {
  const fractionLength = Math.ceil(fraction / 2);
  /** Reads a big-endian number, and the fraction after it, whose last digit may be unused. */
  const readFraction = (reader: BufferReader): number => fractionLength === 0 ? 0 : readBigEndian(reader, fractionLength);
  const toDigits = (value: number): number => Math.floor(value / 10 ** (fractionLength * 2 - fraction));

  switch (type) {
    case MySqlColumnType.Tiny: return unsigned ? (reader) => String(reader.readUInt8()) : (reader) => String(reader.readInt8());
    case MySqlColumnType.Short: return unsigned ? (reader) => String(reader.readUInt16LE()) : (reader) => String(reader.readInt16LE());
    case MySqlColumnType.Int24: return (reader) => {
      const value = reader.readUInt24LE();
      return String(unsigned || value < 0x80_0000 ? value : value - 0x100_0000);
    };
    case MySqlColumnType.Long: return unsigned ? (reader) => String(reader.readUInt32LE()) : (reader) => String(reader.readInt32LE());
    case MySqlColumnType.LongLong: return unsigned ? (reader) => String(reader.readUInt64LE()) : (reader) => String(reader.readInt64LE());
    case MySqlColumnType.Float: return (reader) => formatBinaryFloat(reader.readFloatLE(), 31, true);
    case MySqlColumnType.Double: return (reader) => formatBinaryFloat(reader.readDoubleLE(), 31, false);
    case MySqlColumnType.NewDecimal: {
      const length = getBinaryDecimalLength(size, scale);
      return (reader) => readBinaryDecimal(reader.readBytes(length), size, scale);
    }
    case MySqlColumnType.Year: return (reader) => {
      const value = reader.readUInt8();
      return value === 0 ? '0000' : String(1900 + value);
    };
    case MySqlColumnType.Date: return (reader) => {
      const value = reader.readUInt24LE();
      return `${pad(value >> 9, 4)}-${pad((value >> 5) & 0x0f, 2)}-${pad(value & 0x1f, 2)}`;
    };
    case MySqlColumnType.DateTime2: return (reader) => {
      const packed = BigInt(readBigEndian(reader, 5)) - 0x80_0000_0000n;
      return formatPackedDateTime(packed, toDigits(readFraction(reader)), fraction);
    };
    case MySqlColumnType.Timestamp2: return (reader) => {
      const seconds = readBigEndian(reader, 4);
      return formatUnixTime(seconds, toDigits(readFraction(reader)), fraction);
    };
    case MySqlColumnType.Time2: return (reader) => {
      // Negative times count down as one number, fraction included.
      const unit = 2 ** (8 * fractionLength);
      const value = readBigEndian(reader, 3 + fractionLength) - 0x80_0000 * unit;
      const magnitude = Math.abs(value);
      return formatPackedTime(value < 0, Math.floor(magnitude / unit), toDigits(magnitude % unit), fraction);
    };
    // Tables from before MySQL 5.6 can still hold these three.
    case MySqlColumnType.Timestamp: return (reader) => formatUnixTime(reader.readUInt32LE(), 0, 0);
    case MySqlColumnType.DateTime: return (reader) => {
      const digits = String(reader.readBigUInt64LE()).padStart(14, '0');
      return digits.replace(/^(\d{4})(\d\d)(\d\d)(\d\d)(\d\d)(\d\d)$/, '$1-$2-$3 $4:$5:$6');
    };
    case MySqlColumnType.Time: return (reader) => {
      const raw = reader.readUInt24LE();
      const value = raw < 0x80_0000 ? raw : raw - 0x100_0000;
      const magnitude = Math.abs(value);
      return `${value < 0 ? '-' : ''}${pad(Math.floor(magnitude / 10_000), 2)}:${pad(Math.floor(magnitude / 100) % 100, 2)}:${pad(magnitude % 100, 2)}${formatFraction(0, 0)}`;
    };
    case MySqlColumnType.Enum: return (reader) => {
      const value = readLittleEndian(reader, size);
      // MySQL stores 0 for a value that is not in the list, and shows it as an empty string.
      return labels === undefined ? value : value === 0 ? '' : labels[value - 1] ?? value;
    };
    case MySqlColumnType.Set: return (reader) => {
      const bytes = reader.readBytes(size);
      let bits = 0n;
      for (let index = size - 1; index >= 0; index -= 1) bits = (bits << 8n) | BigInt(bytes[index] ?? 0);
      return labels === undefined ? bits : labels.filter((_, index) => (bits & (1n << BigInt(index))) !== 0n).join(',');
    };
    case MySqlColumnType.Bit: return (reader) => Buffer.from(reader.readBytes(size));
    case MySqlColumnType.Json: return (reader) => binaryJsonToText(reader.readBytes(readLittleEndian(reader, size)));
    default: {
      const read = createCellReader(column, MYSQL_UTF8MB4_BINARY_COLLATION_ID, false);
      const isShort = type === MySqlColumnType.VarChar || type === MySqlColumnType.VarString || type === MySqlColumnType.String;
      const lengthSize = isShort ? (size < 256 ? 1 : 2) : size;
      // MySQL drops the zero bytes at the end of a BINARY value from the log.
      const padTo = type === MySqlColumnType.String && isBinary ? size : 0;
      return (reader, data) => {
        const length = readLittleEndian(reader, lengthSize);
        const start = reader.skip(length);
        const value = read(data, start, start + length);
        return length < padTo && typeof value !== 'string' ? Buffer.concat([value], padTo) : value;
      };
    }
  }
}

function readBigEndian(reader: BufferReader, size: number): number {
  return reader.readBytes(size).readUIntBE(0, size);
}

function readLittleEndian(reader: BufferReader, size: number): number {
  return reader.readBytes(size).readUIntLE(0, size);
}
