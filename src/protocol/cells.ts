import { MySqlError, MySqlProtocolError } from '../errors.js';
import {
  decodeLatin1,
  decodeUtf8,
  getMySqlCharacterEncoding,
  isSupportedMySqlCharacterSet,
  MYSQL_BINARY_COLLATION_ID,
} from './charset.js';
import { MySqlColumnType, type ColumnDefinition } from './messages.js';

export type CellColumn = Pick<ColumnDefinition, 'flags' | 'characterSet' | 'type'> & { readonly name?: string };
/** Turns the bytes from `start` to `end` of a packet into the value of one column. */
export type CellReader = (packet: Buffer, start: number, end: number) => string | Buffer;

/** A value whose bytes do not form text in the character set of its column. The packets around it are intact. */
class UnreadableValueError extends MySqlError {
  constructor(column: CellColumn | undefined, cause: unknown) {
    const name = column?.name === undefined ? 'A column' : `Column "${column.name}"`;
    super(`${name} holds bytes that are not valid in its character set: read them with decodeValuesAs: 'buffer'`, {
      code: 'ER_CANNOT_CONVERT_STRING',
      cause,
    });
    this.name = 'MySqlError';
  }
}

/** Whether reading a value failed, while the connection is still in order. */
export function isUnreadableValueError(error: unknown): boolean {
  return error instanceof UnreadableValueError;
}

export function isBinaryColumn(column: Pick<ColumnDefinition, 'flags' | 'characterSet' | 'type'>): boolean {
  if (column.type === MySqlColumnType.Bit || column.type === MySqlColumnType.Geometry || column.type === MySqlColumnType.Vector) {
    return true;
  }
  const isStringOrBlob = column.type === MySqlColumnType.VarChar ||
    column.type === MySqlColumnType.VarString ||
    column.type === MySqlColumnType.String ||
    column.type === MySqlColumnType.TinyBlob ||
    column.type === MySqlColumnType.MediumBlob ||
    column.type === MySqlColumnType.LongBlob ||
    column.type === MySqlColumnType.Blob;
  return isStringOrBlob && column.characterSet === MYSQL_BINARY_COLLATION_ID;
}

/** Collation of a column's text. Numbers, dates and JSON are labelled as binary although they are text of the session. */
function getTextCharacterSet(column: Pick<ColumnDefinition, 'characterSet'> | undefined, sessionCharacterSet: number): number {
  return column === undefined || column.characterSet === MYSQL_BINARY_COLLATION_ID ? sessionCharacterSet : column.characterSet;
}

/** Chooses once per column how its values are read. Text in a character set that this package does not know stays bytes. */
export function createCellReader(column: CellColumn | undefined, sessionCharacterSet: number, asBytes: boolean): CellReader {
  if (asBytes || (column !== undefined && isBinaryColumn(column))) return copyBytes;
  if (column !== undefined && isAsciiType(column.type)) return readAscii;
  const characterSet = getTextCharacterSet(column, sessionCharacterSet);
  if (!isSupportedMySqlCharacterSet(characterSet)) return copyBytes;
  const encoding = getMySqlCharacterEncoding(characterSet);
  const read: CellReader = encoding === 'latin1'
    ? decodeLatin1
    : (packet, start, end) => decodeUtf8(packet, start, end, encoding === 'utf8mb3');
  return (packet, start, end) => {
    try {
      return read(packet, start, end);
    } catch (cause) {
      throw new UnreadableValueError(column, cause);
    }
  };
}

/** Reads rows of the text protocol, in which every value is text with its length in front. */
export function createTextRowReader(
  columns: readonly CellColumn[],
  columnCount: number,
  sessionCharacterSet: number,
  asBytes: boolean,
): (packet: Buffer) => (string | Buffer | null)[] {
  const readers = Array.from({ length: columnCount }, (_, index) => createCellReader(columns[index], sessionCharacterSet, asBytes));
  return (packet) => {
    const row: (string | Buffer | null)[] = [];
    let position = 0;
    for (const read of readers) {
      let length = packet[position];
      position += 1;
      if (length === 0xfb) {
        row.push(null);
        continue;
      }
      if (length !== undefined && length > 0xfb) {
        const size = length === 0xfc ? 2 : length === 0xfd ? 3 : length === 0xfe ? 8 : 0;
        if (size === 0) throw new MySqlProtocolError('Invalid length-encoded integer marker');
        if (position + size > packet.length) throw truncatedRow();
        length = size === 8 ? Number(packet.readBigUInt64LE(position)) : packet.readUIntLE(position, size);
        position += size;
      }
      if (length === undefined || position + length > packet.length) throw truncatedRow();
      row.push(read(packet, position, position + length));
      position += length;
    }
    if (position !== packet.length) throw new MySqlProtocolError('Packet contains trailing bytes');
    return row;
  };
}

function truncatedRow(): MySqlProtocolError {
  return new MySqlProtocolError('Packet ended before its fields were complete');
}

function copyBytes(packet: Buffer, start: number, end: number): Buffer {
  return Buffer.from(packet.subarray(start, end));
}

function readAscii(packet: Buffer, start: number, end: number): string {
  return packet.toString('latin1', start, end);
}

function isAsciiType(type: MySqlColumnType): boolean {
  switch (type) {
    case MySqlColumnType.Decimal:
    case MySqlColumnType.NewDecimal:
    case MySqlColumnType.Tiny:
    case MySqlColumnType.Short:
    case MySqlColumnType.Int24:
    case MySqlColumnType.Long:
    case MySqlColumnType.LongLong:
    case MySqlColumnType.Float:
    case MySqlColumnType.Double:
    case MySqlColumnType.Year:
    case MySqlColumnType.Date:
    case MySqlColumnType.NewDate:
    case MySqlColumnType.Time:
    case MySqlColumnType.Time2:
    case MySqlColumnType.DateTime:
    case MySqlColumnType.DateTime2:
    case MySqlColumnType.Timestamp:
    case MySqlColumnType.Timestamp2:
      return true;
    default:
      return false;
  }
}
