import { MySqlProtocolError } from '../errors.js';
import type {
  MySqlQueryAttribute,
  MySqlQueryAttributes,
  MySqlResultColumn,
  MySqlParameterValue,
} from '../types.js';
import { MySqlLongData, type MySqlParameter } from '../types.js';
import { BufferReader, BufferWriter } from './codec.js';
import {
  decodeMySqlString,
  encodeMySqlString,
  getMySqlCharacterEncoding,
  MYSQL_BINARY_COLLATION_ID,
  toSessionJson,
} from './charset.js';
import { createCellReader } from './cells.js';
import { MySqlColumnFlag, MySqlColumnType, MySqlCommand, MySqlCursorType, toWireValue, type ColumnDefinitionOptions } from './messages.js';

export { isBinaryColumn } from './cells.js';

const PARAMETER_COUNT_AVAILABLE = 0x08;

export function encodeQueryPacket(
  sql: string,
  attributes: MySqlQueryAttributes | undefined,
  characterSet: number,
  queryAttributesNegotiated: boolean,
): Buffer {
  getMySqlCharacterEncoding(characterSet);
  const namedParameters = getNamedParameters(attributes);
  if (namedParameters.length > 0 && !queryAttributesNegotiated) {
    throw new MySqlProtocolError('Query attributes require CLIENT_QUERY_ATTRIBUTES negotiation');
  }
  const writer = new BufferWriter().writeUInt8(MySqlCommand.Query);
  if (queryAttributesNegotiated) {
    writer.writeLengthEncodedInteger(namedParameters.length).writeLengthEncodedInteger(1);
    if (namedParameters.length > 0) {
      writer.writeBytes(encodeNamedParameters(namedParameters, characterSet));
    }
  }
  return writer.writeBytes(encodeMySqlString(sql, characterSet)).toBuffer();
}

export function decodeQueryPacket(
  payload: Buffer,
  queryAttributesNegotiated: boolean,
  maximumParameterBytes = 64 * 1024 * 1024,
  characterSet = 45,
): { readonly sql: string; readonly attributes: readonly MySqlQueryAttribute[] } {
  getMySqlCharacterEncoding(characterSet);
  validateMaximumBytes(maximumParameterBytes, 'maximumParameterBytes');
  if (!queryAttributesNegotiated) {
    const sql = decodeMySqlString(payload, characterSet);
    if (sql.includes('\0')) {
      throw new MySqlProtocolError('Query text contains a zero byte');
    }
    return { sql, attributes: [] };
  }
  const reader = new BufferReader(payload);
  const parameterCount = reader.readLengthEncodedNumber(0xffff);
  const parameterSetCount = reader.readLengthEncodedNumber(0xffff);
  if (parameterCount === null || parameterSetCount !== 1) {
    throw new MySqlProtocolError('COM_QUERY has an invalid query attribute parameter count');
  }
  const attributes = decodeNamedParameters(reader, parameterCount, maximumParameterBytes, characterSet);
  const sql = decodeMySqlString(reader.readRemaining(), characterSet);
  if (sql.includes('\0')) {
    throw new MySqlProtocolError('Query text contains a zero byte');
  }
  return { sql, attributes };
}

export function encodeStatementExecute(
  statementId: number,
  parameters: readonly MySqlParameter[],
  characterSet = 45,
  cursorType = MySqlCursorType.NoCursor,
  attributes?: MySqlQueryAttributes,
  queryAttributesNegotiated = false,
): Buffer {
  getMySqlCharacterEncoding(characterSet);
  if (!Number.isInteger(statementId) || statementId < 0 || statementId > 0xffff_ffff) {
    throw new RangeError('Prepared statement ID must be a UInt32');
  }
  if (parameters.length > 0xffff) {
    throw new RangeError('Prepared statements support at most 65535 parameters');
  }
  if (cursorType !== MySqlCursorType.NoCursor && cursorType !== MySqlCursorType.ReadOnly) {
    throw new RangeError('Unsupported prepared statement cursor type');
  }
  const namedParameters = getNamedParameters(attributes);
  if (namedParameters.length > 0 && !queryAttributesNegotiated) {
    throw new MySqlProtocolError('Query attributes require CLIENT_QUERY_ATTRIBUTES negotiation');
  }
  const allParameters = [
    ...parameters.map((value) => ({ name: '', value })),
    ...namedParameters,
  ];
  if (allParameters.length > 0xffff) {
    throw new RangeError('Prepared statement execution supports at most 65535 parameters and query attributes');
  }
  const writer = new BufferWriter()
    .writeUInt8(0x17)
    .writeUInt32LE(statementId)
    .writeUInt8(cursorType | (queryAttributesNegotiated ? PARAMETER_COUNT_AVAILABLE : 0))
    .writeUInt32LE(1);
  if (queryAttributesNegotiated) {
    writer.writeLengthEncodedInteger(allParameters.length);
    if (allParameters.length === 0) {
      return writer.toBuffer();
    }
    return writer.writeBytes(encodeNamedParameters(allParameters, characterSet)).toBuffer();
  }
  if (parameters.length === 0) {
    return writer.toBuffer();
  }

  const encoded = parameters.map((parameter) => encodeParameter(parameter, characterSet));
  const nullBitmap = Buffer.alloc(Math.ceil(parameters.length / 8));
  encoded.forEach((parameter, index) => {
    if (parameter.isNull) {
      nullBitmap[index >>> 3] = (nullBitmap[index >>> 3] ?? 0) | (1 << (index & 7));
    }
  });
  writer.writeBytes(nullBitmap).writeUInt8(1);
  for (const parameter of encoded) {
    writer.writeUInt8(parameter.type).writeUInt8(parameter.unsigned ? 0x80 : 0);
  }
  for (const parameter of encoded) {
    if (!parameter.isNull) {
      writer.writeBytes(parameter.bytes);
    }
  }
  return writer.toBuffer();
}

export function decodeBinaryRow(
  payload: Buffer,
  columns: readonly MySqlResultColumn[],
  maximumFieldBytes = 64 * 1024 * 1024,
  characterSet = 45,
): readonly (string | Buffer | null)[] {
  getMySqlCharacterEncoding(characterSet);
  validateMaximumBytes(maximumFieldBytes, 'maximumFieldBytes');
  return createBinaryRowReader(columns, characterSet, false, maximumFieldBytes)(payload);
}

/** Reads rows of the binary protocol, which prepared statements use. Every value becomes the text that `query()` would give. */
export function createBinaryRowReader(
  columns: readonly MySqlResultColumn[],
  characterSet: number,
  asBytes: boolean,
  maximumFieldBytes = Number.MAX_SAFE_INTEGER,
): (packet: Buffer) => (string | Buffer | null)[] {
  const readers = columns.map((column) => {
    const read = createBinaryValueReader(column, characterSet, asBytes, maximumFieldBytes);
    // Numbers and dates arrive in binary form, so their text has to be made even for a caller who wants bytes.
    return (reader: BufferReader, packet: Buffer): string | Buffer => {
      const value = read(reader, packet);
      return asBytes && typeof value === 'string' ? Buffer.from(value, 'latin1') : value;
    };
  });
  const bitmapLength = Math.floor((columns.length + 7 + 2) / 8);
  return (packet) => {
    const reader = new BufferReader(packet);
    if (reader.readUInt8() !== 0x00) {
      throw new MySqlProtocolError('Binary result row has an invalid header');
    }
    const bitmap = reader.skip(bitmapLength);
    const row: (string | Buffer | null)[] = [];
    for (const [index, read] of readers.entries()) {
      const bit = index + 2;
      const isNull = ((packet[bitmap + (bit >>> 3)] ?? 0) & (1 << (bit & 7))) !== 0;
      row.push(isNull ? null : read(reader, packet));
    }
    reader.assertDone();
    return row;
  };
}

export interface MySqlParameterType {
  readonly type: MySqlColumnType;
  readonly unsigned: boolean;
}

export interface MySqlExecuteParameterMetadata extends MySqlParameterType {
  readonly name: string;
}

export function decodeStatementExecute(
  payload: Buffer,
  parameterCount: number,
  previousTypes?: readonly MySqlParameterType[],
  longDataIndexes: ReadonlySet<number> = new Set(),
  maximumParameterBytes = 64 * 1024 * 1024,
  characterSet = 45,
  queryAttributesNegotiated = false,
  previousParameterMetadata?: readonly MySqlExecuteParameterMetadata[],
): {
  readonly statementId: number;
  readonly flags: number;
  readonly iterationCount: number;
  readonly parameters: readonly MySqlParameterValue[];
  readonly parameterTypes: readonly MySqlParameterType[];
  readonly parameterMetadata: readonly MySqlExecuteParameterMetadata[];
  readonly attributes: readonly MySqlQueryAttribute[];
} {
  getMySqlCharacterEncoding(characterSet);
  if (!Number.isSafeInteger(parameterCount) || parameterCount < 0 || parameterCount > 0xffff) {
    throw new RangeError('parameterCount must be between 0 and 65535');
  }
  validateMaximumBytes(maximumParameterBytes, 'maximumParameterBytes');
  const reader = new BufferReader(payload);
  const statementId = reader.readUInt32LE();
  const flags = reader.readUInt8();
  const iterationCount = reader.readUInt32LE();
  const parameterCountAvailable = (flags & PARAMETER_COUNT_AVAILABLE) !== 0;
  if (parameterCountAvailable && !queryAttributesNegotiated) {
    throw new MySqlProtocolError('COM_STMT_EXECUTE sent a query attribute count without negotiation');
  }
  let totalParameterCount = parameterCount;
  if (parameterCountAvailable || (queryAttributesNegotiated && parameterCount > 0)) {
    const suppliedParameterCount = reader.readLengthEncodedNumber(0xffff);
    if (suppliedParameterCount === null || suppliedParameterCount < parameterCount) {
      throw new MySqlProtocolError('COM_STMT_EXECUTE has an invalid parameter count');
    }
    totalParameterCount = suppliedParameterCount;
  }
  const cachedParameterMetadata = previousParameterMetadata ?? previousTypes?.map((type) => ({ ...type, name: '' }));
  if (totalParameterCount === 0) {
    reader.assertDone();
    return {
      statementId,
      flags,
      iterationCount,
      parameters: [],
      parameterTypes: [],
      parameterMetadata: Object.freeze(cachedParameterMetadata?.map((metadata) => Object.freeze({ ...metadata })) ?? []),
      attributes: [],
    };
  }
  if (totalParameterCount > parameterCount && !queryAttributesNegotiated) {
    throw new MySqlProtocolError('COM_STMT_EXECUTE contains more values than the prepared statement expects');
  }
  const nullBitmap = reader.readBytes(Math.ceil(totalParameterCount / 8));
  const newTypes = reader.readUInt8();
  let parameterTypes: readonly MySqlParameterType[];
  let allParameterTypes: readonly MySqlParameterType[];
  let allParameterMetadata: readonly MySqlExecuteParameterMetadata[];
  let parameterNames: readonly string[];
  if (newTypes === 1) {
    const types: MySqlParameterType[] = [];
    const names: string[] = [];
    for (let index = 0; index < parameterCount; index += 1) {
      const type = reader.readUInt8() as MySqlColumnType;
      const typeFlags = reader.readUInt8();
      if ((typeFlags & 0x7f) !== 0) {
        throw new MySqlProtocolError('Prepared parameter flags contain reserved bits');
      }
      types.push({ type, unsigned: (typeFlags & 0x80) !== 0 });
      if (queryAttributesNegotiated) {
        const nameBytes = reader.readLengthEncodedBytes(maximumParameterBytes);
        if (nameBytes === null) {
          throw new MySqlProtocolError('Prepared parameter names cannot be NULL');
        }
        names.push(decodeMySqlString(nameBytes, characterSet));
      } else {
        names.push('');
      }
    }
    for (let index = parameterCount; index < totalParameterCount; index += 1) {
      const type = reader.readUInt8() as MySqlColumnType;
      const typeFlags = reader.readUInt8();
      if ((typeFlags & 0x7f) !== 0) {
        throw new MySqlProtocolError('Query attribute parameter flags contain reserved bits');
      }
      types.push({ type, unsigned: (typeFlags & 0x80) !== 0 });
      const nameBytes = reader.readLengthEncodedBytes(maximumParameterBytes);
      if (nameBytes === null) {
        throw new MySqlProtocolError('Query attribute names cannot be NULL');
      }
      names.push(decodeMySqlString(nameBytes, characterSet));
    }
    allParameterTypes = Object.freeze(types);
    allParameterMetadata = Object.freeze(types.map((type, index) => Object.freeze({
      ...type,
      name: names[index] ?? '',
    })));
    parameterTypes = Object.freeze(types.slice(0, parameterCount));
    parameterNames = Object.freeze(names);
  } else if (newTypes === 0 && cachedParameterMetadata !== undefined && cachedParameterMetadata.length >= totalParameterCount) {
    allParameterMetadata = cachedParameterMetadata;
    allParameterTypes = Object.freeze(cachedParameterMetadata.map(({ type, unsigned }) => ({ type, unsigned })));
    parameterTypes = Object.freeze(allParameterTypes.slice(0, parameterCount));
    parameterNames = Object.freeze(cachedParameterMetadata.slice(0, totalParameterCount).map(({ name }) => name));
  } else {
    throw new MySqlProtocolError('Prepared execute packet omitted unknown parameter types');
  }
  const parameters: MySqlParameterValue[] = [];
  const attributes: MySqlQueryAttribute[] = [];
  for (let index = 0; index < totalParameterCount; index += 1) {
    const isNull = ((nullBitmap[index >>> 3] ?? 0) & (1 << (index & 7))) !== 0;
    const valueType = allParameterTypes[index];
    if (valueType === undefined) {
      throw new MySqlProtocolError('Prepared execute packet has incomplete parameter types');
    }
    const value = isNull
      ? null
      : index < parameterCount && longDataIndexes.has(index)
        ? Buffer.alloc(0)
        : readBinaryParameter(reader, valueType, maximumParameterBytes, characterSet);
    if (index < parameterCount) {
      parameters.push(value);
    }
    const name = parameterNames[index] ?? '';
    if (name.length > 0 || index >= parameterCount) {
      attributes.push({ name, value });
    }
  }
  reader.assertDone();
  return {
    statementId,
    flags,
    iterationCount,
    parameters: Object.freeze(parameters),
    parameterTypes,
    parameterMetadata: Object.freeze(allParameterMetadata.map((metadata) => Object.freeze({ ...metadata }))),
    attributes: Object.freeze(attributes),
  };
}

export function encodeBinaryRow(
  row: readonly (string | number | bigint | boolean | Date | Uint8Array | null)[],
  columns: readonly Pick<ColumnDefinitionOptions, 'type' | 'flags' | 'characterSet'>[],
  characterSet = 45,
): Buffer {
  getMySqlCharacterEncoding(characterSet);
  if (row.length !== columns.length) {
    throw new MySqlProtocolError('Prepared query row does not match its result description');
  }
  const writer = new BufferWriter().writeUInt8(0x00);
  const nullBitmap = Buffer.alloc(Math.floor((row.length + 7 + 2) / 8));
  row.forEach((value, index) => {
    if (value === null) {
      const bit = index + 2;
      nullBitmap[bit >>> 3] = (nullBitmap[bit >>> 3] ?? 0) | (1 << (bit & 7));
    }
  });
  writer.writeBytes(nullBitmap);
  row.forEach((input, index) => {
    const value = toWireValue(input);
    if (value === null) {
      return;
    }
    const column = columns[index];
    if (column === undefined) {
      throw new MySqlProtocolError('Prepared query result is missing column metadata');
    }
    const type = column.type ?? MySqlColumnType.VarString;
    const isSessionText = column.characterSet === undefined || column.characterSet === MYSQL_BINARY_COLLATION_ID;
    writeBinaryValue(
      writer,
      isSessionText && type === MySqlColumnType.Json && typeof value === 'string' ? toSessionJson(value, characterSet) : value,
      type,
      ((column.flags ?? 0) & MySqlColumnFlag.Unsigned) !== 0,
      isSessionText ? characterSet : column.characterSet,
    );
  });
  return writer.toBuffer();
}

interface EncodedParameter {
  readonly type: MySqlColumnType;
  readonly unsigned: boolean;
  readonly isNull: boolean;
  readonly bytes: Buffer;
}

interface NamedParameter {
  readonly name: string;
  readonly value: MySqlParameter;
}

function getNamedParameters(attributes?: MySqlQueryAttributes): readonly NamedParameter[] {
  if (attributes === undefined) {
    return [];
  }
  if (Array.isArray(attributes)) {
    const parameters = attributes.map((attribute): NamedParameter => {
      if (attribute === null || typeof attribute !== 'object' || typeof attribute.name !== 'string') {
        throw new TypeError('Query attributes must contain a string name and supported value');
      }
      return { name: attribute.name, value: attribute.value };
    });
    if (parameters.some((parameter) => parameter.value instanceof MySqlLongData)) {
      throw new TypeError('Query attributes cannot use long data sources');
    }
    return parameters;
  }
  if (attributes === null || typeof attributes !== 'object' ||
    (Object.getPrototypeOf(attributes) !== Object.prototype && Object.getPrototypeOf(attributes) !== null)) {
    throw new TypeError('Query attributes must be a record or an array of named values');
  }
  const parameters = Object.entries(attributes).map(([name, value]) => ({ name, value: value as MySqlParameter }));
  if (parameters.some((parameter) => parameter.value instanceof MySqlLongData)) {
    throw new TypeError('Query attributes cannot use long data sources');
  }
  return parameters;
}

function encodeNamedParameters(parameters: readonly NamedParameter[], characterSet: number): Buffer {
  if (parameters.length > 0xffff) {
    throw new RangeError('Query attributes exceed the protocol parameter limit');
  }
  const encoded = parameters.map((parameter) => ({
    name: encodeMySqlString(parameter.name, characterSet),
    ...encodeParameter(parameter.value, characterSet),
  }));
  const nullBitmap = Buffer.alloc(Math.ceil(encoded.length / 8));
  encoded.forEach((parameter, index) => {
    if (parameter.isNull) {
      nullBitmap[index >>> 3] = (nullBitmap[index >>> 3] ?? 0) | (1 << (index & 7));
    }
  });
  const writer = new BufferWriter().writeBytes(nullBitmap).writeUInt8(1);
  for (const parameter of encoded) {
    writer.writeUInt8(parameter.type)
      .writeUInt8(parameter.unsigned ? 0x80 : 0)
      .writeLengthEncodedBytes(parameter.name);
  }
  for (const parameter of encoded) {
    if (!parameter.isNull) {
      writer.writeBytes(parameter.bytes);
    }
  }
  return writer.toBuffer();
}

function decodeNamedParameters(
  reader: BufferReader,
  parameterCount: number,
  maximumParameterBytes: number,
  characterSet: number,
): readonly MySqlQueryAttribute[] {
  if (parameterCount === 0) {
    return [];
  }
  const nullBitmap = reader.readBytes(Math.ceil(parameterCount / 8));
  if (reader.readUInt8() !== 1) {
    throw new MySqlProtocolError('Query attribute parameter types must be supplied');
  }
  const definitions: { readonly name: string; readonly type: MySqlParameterType }[] = [];
  for (let index = 0; index < parameterCount; index += 1) {
    const type = reader.readUInt8() as MySqlColumnType;
    const flags = reader.readUInt8();
    if ((flags & 0x7f) !== 0) {
      throw new MySqlProtocolError('Query attribute parameter flags contain reserved bits');
    }
    const nameBytes = reader.readLengthEncodedBytes(maximumParameterBytes);
    if (nameBytes === null) {
      throw new MySqlProtocolError('Query attribute names cannot be NULL');
    }
    definitions.push({ name: decodeMySqlString(nameBytes, characterSet), type: { type, unsigned: (flags & 0x80) !== 0 } });
  }
  const attributes: MySqlQueryAttribute[] = [];
  for (let index = 0; index < parameterCount; index += 1) {
    const definition = definitions[index];
    if (definition === undefined) {
      throw new MySqlProtocolError('Query attribute parameter metadata is incomplete');
    }
    const isNull = ((nullBitmap[index >>> 3] ?? 0) & (1 << (index & 7))) !== 0;
    const value = isNull ? null : readBinaryParameter(reader, definition.type, maximumParameterBytes, characterSet);
    attributes.push({ name: definition.name, value });
  }
  return Object.freeze(attributes);
}

function encodeParameter(value: MySqlParameter, characterSet: number): EncodedParameter {
  if (value === null) {
    return { type: MySqlColumnType.Null, unsigned: false, isNull: true, bytes: Buffer.alloc(0) };
  }
  if (value instanceof MySqlLongData) {
    return {
      type: value.type === 'text' ? MySqlColumnType.VarString : MySqlColumnType.Blob,
      unsigned: false,
      isNull: false,
      bytes: Buffer.alloc(0),
    };
  }
  if (typeof value === 'boolean') {
    return { type: MySqlColumnType.Tiny, unsigned: true, isNull: false, bytes: Buffer.from([value ? 1 : 0]) };
  }
  if (typeof value === 'bigint') {
    if (value < -0x8000_0000_0000_0000n || value > 0xffff_ffff_ffff_ffffn) {
      throw new RangeError('BigInt parameter is outside MySQL BIGINT range');
    }
    const unsigned = value > 0x7fff_ffff_ffff_ffffn;
    const writer = new BufferWriter();
    writer.writeBigUInt64LE(BigInt.asUintN(64, value));
    return { type: MySqlColumnType.LongLong, unsigned, isNull: false, bytes: writer.toBuffer() };
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new TypeError('Numeric parameters must be finite');
    }
    const writer = new BufferWriter();
    // From 2^64 on, a number cannot be meant as an integer column's value, so it is sent as DOUBLE like a fraction.
    if (Number.isInteger(value) && Math.abs(value) < 2 ** 64) {
      if (!Number.isSafeInteger(value)) {
        throw new RangeError('Integer parameters outside the safe number range must use bigint or string');
      }
      writer.writeBigInt64LE(BigInt(value));
      return { type: MySqlColumnType.LongLong, unsigned: false, isNull: false, bytes: writer.toBuffer() };
    }
    writer.writeDoubleLE(value);
    return { type: MySqlColumnType.Double, unsigned: false, isNull: false, bytes: writer.toBuffer() };
  }
  if (typeof value === 'string') {
    const bytes = encodeMySqlString(value, characterSet);
    return {
      type: MySqlColumnType.VarString,
      unsigned: false,
      isNull: false,
      bytes: new BufferWriter().writeLengthEncodedBytes(bytes).toBuffer(),
    };
  }
  if (value instanceof Uint8Array) {
    return {
      type: MySqlColumnType.Blob,
      unsigned: false,
      isNull: false,
      bytes: new BufferWriter().writeLengthEncodedBytes(value).toBuffer(),
    };
  }
  if (value instanceof Date) {
    const date = toDateTimeParts(value);
    const hasTime = date.hour !== 0 || date.minute !== 0 || date.second !== 0 || date.microsecond !== 0;
    const writer = new BufferWriter()
      .writeUInt8(date.microsecond !== 0 ? 11 : hasTime ? 7 : 4)
      .writeUInt16LE(date.year)
      .writeUInt8(date.month)
      .writeUInt8(date.day);
    if (hasTime) {
      writer.writeUInt8(date.hour)
        .writeUInt8(date.minute)
        .writeUInt8(date.second);
    }
    if (date.microsecond !== 0) {
      writer.writeUInt32LE(date.microsecond);
    }
    return { type: MySqlColumnType.DateTime, unsigned: false, isNull: false, bytes: writer.toBuffer() };
  }
  throw new TypeError(`Unsupported MySQL parameter type '${typeof value}'`);
}

function readBinaryParameter(
  reader: BufferReader,
  parameterType: MySqlParameterType,
  maximumParameterBytes: number,
  characterSet: number,
): MySqlParameterValue {
  const { type, unsigned } = parameterType;
  switch (type) {
    case MySqlColumnType.Tiny:
      return unsigned ? reader.readUInt8() : reader.readInt8();
    case MySqlColumnType.Short:
      return unsigned ? reader.readUInt16LE() : reader.readInt16LE();
    case MySqlColumnType.Long:
      return unsigned ? reader.readUInt32LE() : reader.readInt32LE();
    case MySqlColumnType.Int24:
      return readInt24(reader, unsigned);
    case MySqlColumnType.LongLong:
      return unsigned ? reader.readBigUInt64LE() : reader.readBigInt64LE();
    case MySqlColumnType.Year:
      return reader.readUInt16LE();
    case MySqlColumnType.Float:
      return reader.readFloatLE();
    case MySqlColumnType.Double:
      return reader.readDoubleLE();
    case MySqlColumnType.Null:
      return null;
    case MySqlColumnType.Date:
    case MySqlColumnType.NewDate:
      return readBinaryDate(reader);
    case MySqlColumnType.Time:
    case MySqlColumnType.Time2:
      return readBinaryTime(reader);
    case MySqlColumnType.Timestamp:
    case MySqlColumnType.Timestamp2:
    case MySqlColumnType.DateTime:
    case MySqlColumnType.DateTime2:
      return readBinaryDateTime(reader, type === MySqlColumnType.Timestamp || type === MySqlColumnType.Timestamp2);
    default: {
      const value = reader.readLengthEncodedBytes(maximumParameterBytes);
      if (value === null) {
        throw new MySqlProtocolError('Prepared parameter value is NULL without a null-bitmap marker');
      }
      return isBinaryType(type) ? value : decodeMySqlString(value, characterSet);
    }
  }
}

function writeBinaryValue(
  writer: BufferWriter,
  value: string | number | bigint | Date | Buffer,
  type: MySqlColumnType,
  unsigned: boolean,
  characterSet: number,
): void {
  if (type === MySqlColumnType.Null) {
    throw new MySqlProtocolError('A NULL result column cannot contain a non-null value');
  }
  if (type === MySqlColumnType.Tiny) {
    const integer = toBigInt(value);
    if (unsigned) writer.writeUInt8(Number(integer));
    else writer.writeInt8(Number(integer));
    return;
  }
  if (type === MySqlColumnType.Short || type === MySqlColumnType.Year) {
    const integer = toBigInt(value);
    if (unsigned || type === MySqlColumnType.Year) writer.writeUInt16LE(Number(integer));
    else writer.writeInt16LE(Number(integer));
    return;
  }
  if (type === MySqlColumnType.Int24) {
    const integer = toBigInt(value);
    const minimum = unsigned ? 0n : -0x80_0000n;
    const maximum = unsigned ? 0xff_ffffn : 0x7f_ffffn;
    if (integer < minimum || integer > maximum) {
      throw new RangeError('INT24 result is outside its declared range');
    }
    if (unsigned) writer.writeUInt32LE(Number(integer));
    else writer.writeInt32LE(Number(integer));
    return;
  }
  if (type === MySqlColumnType.Long) {
    const integer = toBigInt(value);
    if (unsigned) writer.writeUInt32LE(Number(integer));
    else writer.writeInt32LE(Number(integer));
    return;
  }
  if (type === MySqlColumnType.LongLong) {
    const integer = toBigInt(value);
    if (unsigned) writer.writeBigUInt64LE(integer);
    else writer.writeBigInt64LE(integer);
    return;
  }
  if (type === MySqlColumnType.Float || type === MySqlColumnType.Double) {
    const number = toFiniteNumber(value);
    if (unsigned && number < 0) {
      throw new RangeError('Unsigned floating-point result cannot be negative');
    }
    if (type === MySqlColumnType.Float) {
      if (!Number.isFinite(Math.fround(number))) {
        throw new RangeError('FLOAT result exceeds the representable single-precision range');
      }
      writer.writeFloatLE(number);
    } else {
      writer.writeDoubleLE(number);
    }
    return;
  }
  if (type === MySqlColumnType.Date || type === MySqlColumnType.NewDate) {
    const date = toDateTimeParts(value, true);
    if (date.year === 0 && date.month === 0 && date.day === 0) {
      writer.writeUInt8(0);
    } else {
      writer.writeUInt8(4).writeUInt16LE(date.year).writeUInt8(date.month).writeUInt8(date.day);
    }
    return;
  }
  if (type === MySqlColumnType.Time || type === MySqlColumnType.Time2) {
    const parts = parseTime(value);
    if (parts.days === 0 && parts.hours === 0 && parts.minutes === 0 && parts.seconds === 0 && parts.microsecond === 0) {
      writer.writeUInt8(0);
      return;
    }
    writer.writeUInt8(parts.microsecond === 0 ? 8 : 12)
      .writeUInt8(parts.negative ? 1 : 0)
      .writeUInt32LE(parts.days)
      .writeUInt8(parts.hours)
      .writeUInt8(parts.minutes)
      .writeUInt8(parts.seconds);
    if (parts.microsecond !== 0) writer.writeUInt32LE(parts.microsecond);
    return;
  }
  if (type === MySqlColumnType.DateTime || type === MySqlColumnType.DateTime2 || type === MySqlColumnType.Timestamp || type === MySqlColumnType.Timestamp2) {
    const isTimestamp = type === MySqlColumnType.Timestamp || type === MySqlColumnType.Timestamp2;
    const date = toDateTimeParts(value, !isTimestamp, isTimestamp);
    const hasTime = date.hour !== 0 || date.minute !== 0 || date.second !== 0 || date.microsecond !== 0;
    if (date.year === 0 && date.month === 0 && date.day === 0 && !hasTime) {
      writer.writeUInt8(0);
      return;
    }
    if (!hasTime) {
      writer.writeUInt8(4).writeUInt16LE(date.year).writeUInt8(date.month).writeUInt8(date.day);
      return;
    }
    writer.writeUInt8(date.microsecond === 0 ? 7 : 11)
      .writeUInt16LE(date.year)
      .writeUInt8(date.month)
      .writeUInt8(date.day)
      .writeUInt8(date.hour)
      .writeUInt8(date.minute)
      .writeUInt8(date.second);
    if (date.microsecond !== 0) writer.writeUInt32LE(date.microsecond);
    return;
  }
  const bytes = Buffer.isBuffer(value)
    ? value
    : encodeMySqlString(value instanceof Date ? formatDateTime(value) : String(value), characterSet);
  writer.writeLengthEncodedBytes(bytes);
}

function toBigInt(value: string | number | bigint | Date | Buffer): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number' && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === 'string') {
    try {
      return BigInt(value);
    } catch (cause) {
      throw new TypeError('Binary integer result must contain a valid integer', { cause });
    }
  }
  throw new TypeError('Binary integer result must be a safe number, bigint, or integer string');
}

function toFiniteNumber(value: string | number | bigint | Date | Buffer): number {
  if (typeof value !== 'number' && typeof value !== 'string' && typeof value !== 'bigint') {
    throw new TypeError('Binary floating-point values must be numbers or numeric strings');
  }
  if (typeof value === 'string' && value.trim().length === 0) {
    throw new TypeError('Binary floating-point values must contain a number');
  }
  const number = Number(value);
  if (!Number.isFinite(number)) {
    throw new RangeError('Binary floating-point values must be finite');
  }
  return number;
}

function readInt24(reader: BufferReader, unsigned: boolean): number {
  const value = unsigned ? reader.readUInt32LE() : reader.readInt32LE();
  const minimum = unsigned ? 0 : -0x80_0000;
  const maximum = unsigned ? 0xff_ffff : 0x7f_ffff;
  if (value < minimum || value > maximum) {
    throw new MySqlProtocolError('Binary INT24 value is outside its declared range');
  }
  return value;
}

interface MySqlDateTimeParts {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly microsecond: number;
}

function toDateTimeParts(
  value: string | number | bigint | Date | Buffer,
  allowInvalidCalendarDate = false,
  strictTimestamp = false,
): MySqlDateTimeParts {
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new TypeError('Binary temporal value must be a valid date');
    }
    const year = value.getUTCFullYear();
    if (year < 1000 || year > 9999) {
      throw new RangeError('Date values must use MySQL DATE/DATETIME years 1000–9999');
    }
    const parts = {
      year,
      month: value.getUTCMonth() + 1,
      day: value.getUTCDate(),
      hour: value.getUTCHours(),
      minute: value.getUTCMinutes(),
      second: value.getUTCSeconds(),
      microsecond: value.getUTCMilliseconds() * 1000,
    };
    validateDateTimeParts(parts, allowInvalidCalendarDate, strictTimestamp);
    return parts;
  }
  if (typeof value !== 'string') {
    throw new TypeError('Binary temporal values must be strings or Date objects');
  }

  const match = /^(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T](\d{1,2}):(\d{1,2}):(\d{1,2})(?:\.(\d{1,6}))?)?$/.exec(value);
  if (match !== null) {
    const parts: MySqlDateTimeParts = {
      year: Number(match[1]),
      month: Number(match[2]),
      day: Number(match[3]),
      hour: Number(match[4] ?? 0),
      minute: Number(match[5] ?? 0),
      second: Number(match[6] ?? 0),
      microsecond: Number((match[7] ?? '').padEnd(6, '0')),
    };
    validateDateTimeParts(parts, allowInvalidCalendarDate, strictTimestamp);
    return parts;
  }

  if (!/(?:Z|[+-]\d{2}:?\d{2})$/i.test(value)) {
    throw new TypeError('Binary temporal strings must use MySQL date/time fields or include a timezone');
  }
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    throw new TypeError('Binary temporal value must be a valid date');
  }
  const parts = toDateTimeParts(date);
  const fraction = /\.(\d+)(?=(?:Z|[+-]\d{2}:?\d{2})$)/i.exec(value)?.[1];
  if (fraction !== undefined && fraction.length > 6) {
    throw new TypeError('Binary temporal fractions cannot contain more than six digits');
  }
  return fraction === undefined ? parts : { ...parts, microsecond: Number(fraction.padEnd(6, '0')) };
}

function validateDateTimeParts(
  parts: MySqlDateTimeParts,
  allowInvalidCalendarDate = false,
  strictTimestamp = false,
): void {
  const valid = strictTimestamp
    ? isValidTimestampParts(parts)
    : allowInvalidCalendarDate
      ? isValidDateTimeComponents(parts)
      : isValidDateTimeParts(parts);
  if (!valid) {
    throw new RangeError('Binary temporal value contains an out-of-range field or invalid calendar date');
  }
}

function isValidDateTimeParts(parts: MySqlDateTimeParts): boolean {
  return isValidDateTimeComponents(parts) &&
    (parts.month === 0 || parts.day === 0 || parts.day <= daysInMonth(parts.year, parts.month));
}

function isValidDateTimeComponents(parts: MySqlDateTimeParts): boolean {
  return parts.year >= 0 && parts.year <= 9999 && parts.month >= 0 && parts.month <= 12 && parts.day >= 0 && parts.day <= 31 &&
    parts.hour >= 0 && parts.hour <= 23 && parts.minute >= 0 && parts.minute <= 59 && parts.second >= 0 && parts.second <= 59 &&
    parts.microsecond >= 0 && parts.microsecond <= 999_999;
}

function isValidTimestampParts(parts: MySqlDateTimeParts): boolean {
  if (!isValidDateTimeComponents(parts)) return false;
  const isZero = parts.year === 0 && parts.month === 0 && parts.day === 0;
  if (isZero) {
    return parts.hour === 0 && parts.minute === 0 && parts.second === 0 && parts.microsecond === 0;
  }
  return parts.year > 0 && parts.month > 0 && parts.day > 0 && parts.day <= daysInMonth(parts.year, parts.month);
}

function daysInMonth(year: number, month: number): number {
  if (month === 2) {
    return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28;
  }
  return month === 4 || month === 6 || month === 9 || month === 11 ? 30 : 31;
}

function parseTime(value: string | number | bigint | Date | Buffer): {
  readonly negative: boolean;
  readonly days: number;
  readonly hours: number;
  readonly minutes: number;
  readonly seconds: number;
  readonly microsecond: number;
} {
  const match = /^(-)?(\d+):([0-5]?\d):([0-5]?\d)(?:\.(\d{1,6}))?$/.exec(String(value));
  if (match === null) {
    throw new TypeError('Binary TIME value must use [-]HHH:MM:SS[.ffffff] format');
  }
  const totalHours = Number(match[2]);
  if (!Number.isSafeInteger(totalHours) || totalHours > 838) {
    throw new RangeError('Binary TIME value exceeds MySQL range');
  }
  return {
    negative: match[1] === '-',
    days: Math.floor(totalHours / 24),
    hours: totalHours % 24,
    minutes: Number(match[3]),
    seconds: Number(match[4]),
    microsecond: match[5] === undefined ? 0 : Number(match[5].padEnd(6, '0')),
  };
}

function createBinaryValueReader(
  column: MySqlResultColumn,
  characterSet: number,
  asBytes: boolean,
  maximumFieldBytes: number,
): (reader: BufferReader, packet: Buffer) => string | Buffer {
  const unsigned = (column.flags & MySqlColumnFlag.Unsigned) !== 0;
  const { decimals, type } = column;
  const numeric = (read: (reader: BufferReader) => string): (reader: BufferReader) => string =>
    (column.flags & MySqlColumnFlag.ZeroFill) === 0 ? read : (reader) => formatZeroFill(read(reader), column);
  switch (type) {
    case MySqlColumnType.Tiny:
      return numeric(unsigned ? (reader) => String(reader.readUInt8()) : (reader) => String(reader.readInt8()));
    case MySqlColumnType.Short:
      return numeric(unsigned ? (reader) => String(reader.readUInt16LE()) : (reader) => String(reader.readInt16LE()));
    case MySqlColumnType.Year:
      return (reader) => String(reader.readUInt16LE()).padStart(4, '0');
    case MySqlColumnType.Long:
      return numeric(unsigned ? (reader) => String(reader.readUInt32LE()) : (reader) => String(reader.readInt32LE()));
    case MySqlColumnType.Int24:
      return numeric((reader) => String(readInt24(reader, unsigned)));
    case MySqlColumnType.LongLong:
      return numeric((reader) => String(unsigned ? reader.readUInt64LE() : reader.readInt64LE()));
    case MySqlColumnType.Float:
      return numeric((reader) => formatBinaryFloat(reader.readFloatLE(), decimals, true));
    case MySqlColumnType.Double:
      return numeric((reader) => formatBinaryFloat(reader.readDoubleLE(), decimals, false));
    case MySqlColumnType.Null:
      return () => {
        throw new MySqlProtocolError('NULL binary column was not marked in the null bitmap');
      };
    case MySqlColumnType.Date:
    case MySqlColumnType.NewDate:
      return readBinaryDate;
    case MySqlColumnType.Time:
    case MySqlColumnType.Time2:
      return (reader) => readBinaryTime(reader, decimals);
    case MySqlColumnType.Timestamp:
    case MySqlColumnType.Timestamp2:
      return (reader) => readBinaryDateTime(reader, true, decimals);
    case MySqlColumnType.DateTime:
    case MySqlColumnType.DateTime2:
      return (reader) => readBinaryDateTime(reader, false, decimals);
    default: {
      const read = createCellReader(column, characterSet, asBytes);
      return (reader, packet) => {
        const length = reader.readLengthEncodedNumber(maximumFieldBytes);
        if (length === null) {
          throw new MySqlProtocolError('Binary result value is NULL without a null-bitmap marker');
        }
        const start = reader.skip(length);
        return read(packet, start, start + length);
      };
    }
  }
}

function formatZeroFill(value: string, column: MySqlResultColumn): string {
  if ((column.flags & MySqlColumnFlag.ZeroFill) === 0) return value;
  if (column.columnLength > 255) {
    throw new MySqlProtocolError('Numeric zero-fill width exceeds the MySQL column limit');
  }
  if (value.startsWith('-')) return `-${value.slice(1).padStart(Math.max(0, column.columnLength - 1), '0')}`;
  return value.padStart(column.columnLength, '0');
}

/** MySQL's my_fcvt pads the shortest decimal that reads back as the same value. */
function formatFixedFloat(value: number, decimals: number): string {
  const [mantissa = '', exponent = '0'] = Math.abs(value).toExponential().split('e');
  const digits = mantissa.replace('.', '');
  const point = Number(exponent) + 1;
  if (digits.length - point <= decimals) {
    const whole = point <= 0 ? '0' : digits.slice(0, point).padEnd(point, '0');
    const fraction = point < 0 ? '0'.repeat(-point) + digits : digits.slice(point);
    return (value < 0 ? '-' : '') + whole + (decimals === 0 ? '' : '.' + fraction.padEnd(decimals, '0'));
  }

  return roundHalfEven(value, decimals, value.toFixed(decimals));
}

// MySQL rounds exact ties to even. Correct JavaScript's rounding only when
// the last digit went up to an odd number. For a nonnegative scale, multiplying
// by 2^(scale + 1) detects midpoints exactly because powers of five are odd.
function roundHalfEven(value: number, scale: number, rounded: string): string {
  const last = Number(rounded.at(-1));
  if (last % 2 === 0) return rounded;
  const magnitude = Math.abs(value);
  const tie = scale >= 0
    ? (magnitude * 2 ** (scale + 1)) % 2 === 1
    : magnitude % 10 ** -scale === 10 ** -scale / 2;
  return tie ? rounded.slice(0, -1) + String(last - 1) : rounded;
}

/** MySQL displays a FLOAT with six significant digits when the column has no fixed scale. */
function roundSinglePrecision(value: number): number {
  const rounded = value.toPrecision(6);
  const exponent = rounded.indexOf('e');
  if (exponent < 0) {
    const point = rounded.indexOf('.');
    return Number(roundHalfEven(value, point < 0 ? 0 : rounded.length - point - 1, rounded));
  }
  const scale = 5 - Number(rounded.slice(exponent + 1));
  return Number(roundHalfEven(value, scale, rounded.slice(0, exponent)) + rounded.slice(exponent));
}

export function formatBinaryFloat(value: number, decimals: number, singlePrecision: boolean): string {
  if (!Number.isFinite(value)) return String(value);
  if (decimals <= 30) return formatFixedFloat(value, decimals);

  const rounded = singlePrecision ? roundSinglePrecision(value) : value;
  if (rounded === 0) return '0';
  // In this range JavaScript and MySQL write the same digits.
  const magnitude = Math.abs(rounded);
  if (magnitude >= 1e-6 && magnitude < 1e15) return String(rounded);
  const sign = rounded < 0 ? '-' : '';
  const [mantissa = '', exponentText = '0'] = Math.abs(rounded).toExponential().split('e');
  const exponent = Number(exponentText);
  const digits = mantissa.replace('.', '');
  if (exponent < -15 || (exponent >= 15 && digits.length <= exponent + 1)) {
    return `${sign}${mantissa}e${exponent}`;
  }
  const point = exponent + 1;
  if (point <= 0) return `${sign}0.${'0'.repeat(-point)}${digits}`;
  if (point >= digits.length) return `${sign}${digits.padEnd(point, '0')}`;
  return `${sign}${digits.slice(0, point)}.${digits.slice(point)}`;
}

function readBinaryDate(reader: BufferReader): string {
  const length = reader.readUInt8();
  if (length === 0) {
    return '0000-00-00';
  }
  if (length !== 4) {
    throw new MySqlProtocolError('Binary DATE value has an invalid length');
  }
  const year = reader.readUInt16LE();
  const month = reader.readUInt8();
  const day = reader.readUInt8();
  if (!isValidDateTimeComponents({ year, month, day, hour: 0, minute: 0, second: 0, microsecond: 0 })) {
    throw new MySqlProtocolError('Binary DATE value contains an invalid date');
  }
  return `${String(year).padStart(4, '0')}-${pad2(month)}-${pad2(day)}`;
}

function readBinaryDateTime(reader: BufferReader, strictTimestamp: boolean, decimals?: number): string {
  const length = reader.readUInt8();
  if (length === 0) {
    return `0000-00-00 00:00:00${formatTemporalFraction(0, decimals)}`;
  }
  if (length !== 4 && length !== 7 && length !== 11) {
    throw new MySqlProtocolError('Binary DATETIME value has an invalid length');
  }
  const year = reader.readUInt16LE();
  const month = reader.readUInt8();
  const day = reader.readUInt8();
  let hour = 0;
  let minute = 0;
  let second = 0;
  let microsecond = 0;
  if (length >= 7) {
    hour = reader.readUInt8();
    minute = reader.readUInt8();
    second = reader.readUInt8();
  }
  if (length === 11) {
    microsecond = reader.readUInt32LE();
  }
  const parts = { year, month, day, hour, minute, second, microsecond };
  const valid = strictTimestamp ? isValidTimestampParts(parts) : isValidDateTimeComponents(parts);
  if (!valid) {
    throw new MySqlProtocolError('Binary DATETIME value contains an invalid date or time');
  }
  const date = `${String(year).padStart(4, '0')}-${pad2(month)}-${pad2(day)}`;
  const time = `${pad2(hour)}:${pad2(minute)}:${pad2(second)}`;
  return `${date} ${time}${formatTemporalFraction(microsecond, decimals)}`;
}

function readBinaryTime(reader: BufferReader, decimals?: number): string {
  const length = reader.readUInt8();
  if (length === 0) {
    return `00:00:00${formatTemporalFraction(0, decimals)}`;
  }
  if (length !== 8 && length !== 12) {
    throw new MySqlProtocolError('Binary TIME value has an invalid length');
  }
  const negativeFlag = reader.readUInt8();
  const days = reader.readUInt32LE();
  const dayHours = reader.readUInt8();
  const minutes = reader.readUInt8();
  const seconds = reader.readUInt8();
  const microseconds = length === 12 ? reader.readUInt32LE() : 0;
  const totalHours = dayHours + days * 24;
  if (negativeFlag > 1 || days > 34 || dayHours > 23 || totalHours > 838 || minutes > 59 || seconds > 59 || microseconds > 999_999) {
    throw new MySqlProtocolError('Binary TIME value contains an out-of-range field');
  }
  const negative = negativeFlag === 1;
  const hours = totalHours;
  const value = `${String(hours).padStart(2, '0')}:${pad2(minutes)}:${pad2(seconds)}`;
  return `${negative ? '-' : ''}${value}${formatTemporalFraction(microseconds, decimals)}`;
}

function formatTemporalFraction(microseconds: number, decimals?: number): string {
  const digits = decimals !== undefined && decimals <= 6 ? decimals : microseconds === 0 ? 0 : 6;
  if (digits === 0) return microseconds === 0 ? '' : `.${String(microseconds).padStart(6, '0')}`;
  const fraction = String(microseconds).padStart(6, '0');
  return `.${fraction.slice(0, digits)}${/[1-9]/.test(fraction.slice(digits)) ? fraction.slice(digits) : ''}`;
}

function isBinaryType(type: MySqlColumnType): boolean {
  return type === MySqlColumnType.TinyBlob ||
    type === MySqlColumnType.MediumBlob ||
    type === MySqlColumnType.LongBlob ||
    type === MySqlColumnType.Blob ||
    type === MySqlColumnType.Bit ||
    type === MySqlColumnType.Geometry ||
    type === MySqlColumnType.Vector;
}

function pad2(value: number): string {
  return String(value).padStart(2, '0');
}

function formatDateTime(value: Date): string {
  const parts = toDateTimeParts(value);
  const year = String(parts.year).padStart(4, '0');
  const date = `${year}-${pad2(parts.month)}-${pad2(parts.day)}`;
  const time = `${pad2(parts.hour)}:${pad2(parts.minute)}:${pad2(parts.second)}`;
  const milliseconds = parts.microsecond / 1000;
  return `${date} ${time}${milliseconds === 0 ? '' : `.${String(milliseconds).padStart(3, '0')}`}`;
}

function validateMaximumBytes(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative safe integer`);
  }
}
