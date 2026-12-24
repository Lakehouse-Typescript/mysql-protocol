import { MySqlProtocolError } from '../errors.js';
import { MySqlColumnType } from '../protocol/messages.js';
import { formatPackedDateTime, formatPackedTime, readBinaryDecimal } from './binary-values.js';

// MySQL stores a JSON column as a tree of offsets. Its documents have at most 100 levels.
const maximumDepth = 100;

/** Turns the binary form of a JSON column into JSON text. */
export function binaryJsonToText(data: Buffer): string {
  // MySQL reads an empty value as the JSON null literal.
  if (data.length === 0) return 'null';
  return valueToText(data[0] ?? 0, data.subarray(1), 1);
}

function valueToText(type: number, data: Buffer, depth: number): string {
  if (depth > maximumDepth + 1) throw new MySqlProtocolError('Binary JSON is nested too deeply');
  try {
    switch (type) {
      case 0x00: return containerToText(data, true, false, depth);
      case 0x01: return containerToText(data, true, true, depth);
      case 0x02: return containerToText(data, false, false, depth);
      case 0x03: return containerToText(data, false, true, depth);
      case 0x04: return literalToText(data.readUInt8(0));
      case 0x05: return String(data.readInt16LE(0));
      case 0x06: return String(data.readUInt16LE(0));
      case 0x07: return String(data.readInt32LE(0));
      case 0x08: return String(data.readUInt32LE(0));
      case 0x09: return String(data.readBigInt64LE(0));
      case 0x0a: return String(data.readBigUInt64LE(0));
      case 0x0b: return JSON.stringify(data.readDoubleLE(0));
      case 0x0c: return JSON.stringify(readVariableLength(data).toString('utf8'));
      case 0x0f: return opaqueToText(data.readUInt8(0), readVariableLength(data.subarray(1)));
      default: throw new MySqlProtocolError(`Binary JSON contains an unknown type ${type}`);
    }
  } catch (cause) {
    if (cause instanceof RangeError) throw new MySqlProtocolError('Binary JSON ends too early', { cause });
    throw cause;
  }
}

function containerToText(data: Buffer, isObject: boolean, isLarge: boolean, depth: number): string {
  const size = isLarge ? 4 : 2;
  const readOffset = (position: number): number => isLarge ? data.readUInt32LE(position) : data.readUInt16LE(position);
  const count = readOffset(0);
  const keyEntrySize = isObject ? size + 2 : 0;
  const valueEntries = 2 * size + count * keyEntrySize;
  const items: string[] = [];
  for (let index = 0; index < count; index += 1) {
    const entry = valueEntries + index * (1 + size);
    const type = data.readUInt8(entry);
    const isInline = type === 0x04 || type === 0x05 || type === 0x06 || (isLarge && (type === 0x07 || type === 0x08));
    const start = isInline ? entry + 1 : readOffset(entry + 1);
    if (start === 0 || start >= data.length) throw new MySqlProtocolError('Binary JSON has an invalid offset');
    const value = valueToText(type, data.subarray(start), depth + 1);
    if (isObject) {
      const keyEntry = 2 * size + index * keyEntrySize;
      const keyStart = readOffset(keyEntry);
      const key = data.toString('utf8', keyStart, keyStart + data.readUInt16LE(keyEntry + size));
      items.push(`${JSON.stringify(key)}:${value}`);
    } else {
      items.push(value);
    }
  }
  return isObject ? `{${items.join(',')}}` : `[${items.join(',')}]`;
}

function literalToText(literal: number): string {
  switch (literal) {
    case 0x00: return 'null';
    case 0x01: return 'true';
    case 0x02: return 'false';
    default: throw new MySqlProtocolError(`Binary JSON contains an unknown literal ${literal}`);
  }
}

/** Values without a JSON type of their own. They get the text that MySQL prints for them. */
function opaqueToText(type: number, data: Buffer): string {
  switch (type) {
    case MySqlColumnType.NewDecimal:
      return readBinaryDecimal(data.subarray(2), data.readUInt8(0), data.readUInt8(1));
    case MySqlColumnType.Date:
      return JSON.stringify(formatPackedDateTime(data.readBigInt64LE(0) >> 24n, 0, 0).slice(0, 10));
    case MySqlColumnType.DateTime:
    case MySqlColumnType.Timestamp: {
      const packed = data.readBigInt64LE(0);
      return JSON.stringify(formatPackedDateTime(packed >> 24n, Number(packed & 0xff_ffffn), 6));
    }
    case MySqlColumnType.Time: {
      const packed = data.readBigInt64LE(0);
      const magnitude = packed < 0n ? -packed : packed;
      return JSON.stringify(formatPackedTime(packed < 0n, Number(magnitude >> 24n), Number(magnitude & 0xff_ffffn), 6));
    }
    default:
      return JSON.stringify(`base64:type${type}:${data.toString('base64')}`);
  }
}

function readVariableLength(data: Buffer): Buffer {
  let length = 0;
  let position = 0;
  for (;;) {
    const byte = data.readUInt8(position);
    length += (byte & 0x7f) * 2 ** (7 * position);
    position += 1;
    if ((byte & 0x80) === 0) break;
    if (position === 5) throw new MySqlProtocolError('Binary JSON contains an invalid length');
  }
  if (position + length > data.length) throw new MySqlProtocolError('Binary JSON ends too early');
  return data.subarray(position, position + length);
}
