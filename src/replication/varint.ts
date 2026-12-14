import { MySqlProtocolError } from '../errors.js';
import { BufferReader } from '../protocol/codec.js';

export function readMysqlBinaryVarint(reader: BufferReader, field: string): bigint {
  const first = reader.readUInt8();
  let byteCount = 1;
  while (byteCount <= 8 && (first & (1 << (byteCount - 1))) !== 0) {
    byteCount += 1;
  }
  const trailing = reader.readBytes(byteCount - 1);
  let trailingValue = 0n;
  for (let index = 0; index < trailing.length; index += 1) {
    trailingValue |= BigInt(trailing[index] ?? 0) << BigInt(index * 8);
  }
  const shift = byteCount === 9 ? 0 : 8 - byteCount;
  const value = BigInt(first >>> byteCount) | (trailingValue << BigInt(shift));
  if (value > 0xffff_ffff_ffff_ffffn) {
    throw new MySqlProtocolError(`Encoded ${field} is out of range`);
  }
  return value;
}

export function readMysqlBinaryVarintNumber(reader: BufferReader, field: string): number {
  const value = readMysqlBinaryVarint(reader, field);
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new MySqlProtocolError(`Encoded ${field} is too large`);
  }
  return Number(value);
}

export function readMysqlBinarySignedVarint(reader: BufferReader, field: string): bigint {
  const encoded = readMysqlBinaryVarint(reader, field);
  const value = (encoded & 1n) === 0n ? encoded >> 1n : ~(encoded >> 1n);
  if (value < -0x8000_0000_0000_0000n || value > 0x7fff_ffff_ffff_ffffn) {
    throw new MySqlProtocolError(`Encoded ${field} is out of range`);
  }
  return value;
}
