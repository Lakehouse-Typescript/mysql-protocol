import { MySqlProtocolError } from '../errors.js';

const maximumLengthEncodedInteger = 0xffff_ffff_ffff_ffffn;

export class BufferReader {
  private offset = 0;

  constructor(private readonly buffer: Buffer) {}

  get remaining(): number {
    return this.buffer.length - this.offset;
  }

  get position(): number {
    return this.offset;
  }

  readUInt8(): number {
    this.require(1);
    return this.buffer.readUInt8(this.offset++);
  }

  readInt8(): number {
    this.require(1);
    return this.buffer.readInt8(this.offset++);
  }

  readUInt16LE(): number {
    this.require(2);
    const value = this.buffer.readUInt16LE(this.offset);
    this.offset += 2;
    return value;
  }

  readInt16LE(): number {
    this.require(2);
    const value = this.buffer.readInt16LE(this.offset);
    this.offset += 2;
    return value;
  }

  readUInt24LE(): number {
    this.require(3);
    const value = this.buffer.readUIntLE(this.offset, 3);
    this.offset += 3;
    return value;
  }

  readInt24LE(): number {
    const value = this.readUInt24LE();
    return value & 0x80_0000 ? value - 0x100_0000 : value;
  }

  readUInt32LE(): number {
    this.require(4);
    const value = this.buffer.readUInt32LE(this.offset);
    this.offset += 4;
    return value;
  }

  readInt32LE(): number {
    this.require(4);
    const value = this.buffer.readInt32LE(this.offset);
    this.offset += 4;
    return value;
  }

  readBigUInt64LE(): bigint {
    this.require(8);
    const value = this.buffer.readBigUInt64LE(this.offset);
    this.offset += 8;
    return value;
  }

  readBigInt64LE(): bigint {
    this.require(8);
    const value = this.buffer.readBigInt64LE(this.offset);
    this.offset += 8;
    return value;
  }

  readFloatLE(): number {
    this.require(4);
    const value = this.buffer.readFloatLE(this.offset);
    this.offset += 4;
    return value;
  }

  readDoubleLE(): number {
    this.require(8);
    const value = this.buffer.readDoubleLE(this.offset);
    this.offset += 8;
    return value;
  }

  readBytes(length: number): Buffer {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new MySqlProtocolError('Invalid byte count');
    }
    this.require(length);
    const value = this.buffer.subarray(this.offset, this.offset + length);
    this.offset += length;
    return value;
  }

  readRemaining(): Buffer {
    return this.readBytes(this.remaining);
  }

  readNullTerminatedBytes(): Buffer {
    const end = this.buffer.indexOf(0, this.offset);
    if (end < 0) {
      throw new MySqlProtocolError('Missing string terminator');
    }
    const value = this.buffer.subarray(this.offset, end);
    this.offset = end + 1;
    return value;
  }

  readNullTerminatedString(encoding: BufferEncoding = 'utf8'): string {
    return this.readNullTerminatedBytes().toString(encoding);
  }

  readLengthEncodedInteger(): bigint | null {
    const marker = this.readUInt8();
    if (marker < 0xfb) {
      return BigInt(marker);
    }
    if (marker === 0xfb) {
      return null;
    }
    if (marker === 0xfc) {
      return BigInt(this.readUInt16LE());
    }
    if (marker === 0xfd) {
      return BigInt(this.readUInt24LE());
    }
    if (marker === 0xfe) {
      return this.readBigUInt64LE();
    }
    throw new MySqlProtocolError('Invalid length-encoded integer marker');
  }

  readLengthEncodedNumber(maximum = Number.MAX_SAFE_INTEGER): number | null {
    if (!Number.isSafeInteger(maximum) || maximum < 0) {
      throw new RangeError('maximum must be a non-negative safe integer');
    }
    const value = this.readLengthEncodedInteger();
    if (value === null) {
      return null;
    }
    if (value > BigInt(maximum)) {
      throw new MySqlProtocolError('Length-encoded integer exceeds the supported range');
    }
    return Number(value);
  }

  readLengthEncodedBytes(maximumLength = Number.MAX_SAFE_INTEGER): Buffer | null {
    const length = this.readLengthEncodedNumber(maximumLength);
    return length === null ? null : this.readBytes(length);
  }

  readLengthEncodedString(encoding: BufferEncoding = 'utf8', maximumLength = Number.MAX_SAFE_INTEGER): string | null {
    return this.readLengthEncodedBytes(maximumLength)?.toString(encoding) ?? null;
  }

  assertDone(): void {
    if (this.remaining !== 0) {
      throw new MySqlProtocolError('Packet contains trailing bytes');
    }
  }

  private require(length: number): void {
    if (length > this.remaining) {
      throw new MySqlProtocolError('Packet ended before its fields were complete');
    }
  }
}

export class BufferWriter {
  private readonly chunks: Buffer[] = [];
  private length = 0;

  writeUInt8(value: number): this {
    this.assertInteger(value, 0xff, 'UInt8');
    const chunk = Buffer.allocUnsafe(1);
    chunk.writeUInt8(value);
    return this.append(chunk);
  }

  writeInt8(value: number): this {
    if (!Number.isInteger(value) || value < -0x80 || value > 0x7f) {
      throw new RangeError('Int8 value is out of range');
    }
    const chunk = Buffer.allocUnsafe(1);
    chunk.writeInt8(value);
    return this.append(chunk);
  }

  writeUInt16LE(value: number): this {
    this.assertInteger(value, 0xffff, 'UInt16');
    const chunk = Buffer.allocUnsafe(2);
    chunk.writeUInt16LE(value);
    return this.append(chunk);
  }

  writeInt16LE(value: number): this {
    if (!Number.isInteger(value) || value < -0x8000 || value > 0x7fff) {
      throw new RangeError('Int16 value is out of range');
    }
    const chunk = Buffer.allocUnsafe(2);
    chunk.writeInt16LE(value);
    return this.append(chunk);
  }

  writeUInt24LE(value: number): this {
    this.assertInteger(value, 0xff_ffff, 'UInt24');
    const chunk = Buffer.allocUnsafe(3);
    chunk.writeUIntLE(value, 0, 3);
    return this.append(chunk);
  }

  writeInt24LE(value: number): this {
    if (!Number.isInteger(value) || value < -0x80_0000 || value > 0x7f_ffff) {
      throw new RangeError('Int24 value is out of range');
    }
    return this.writeUInt24LE(value < 0 ? value + 0x100_0000 : value);
  }

  writeUInt32LE(value: number): this {
    this.assertInteger(value, 0xffff_ffff, 'UInt32');
    const chunk = Buffer.allocUnsafe(4);
    chunk.writeUInt32LE(value);
    return this.append(chunk);
  }

  writeInt32LE(value: number): this {
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
      throw new RangeError('Int32 value is out of range');
    }
    const chunk = Buffer.allocUnsafe(4);
    chunk.writeInt32LE(value);
    return this.append(chunk);
  }

  writeBigUInt64LE(value: bigint): this {
    if (value < 0n || value > maximumLengthEncodedInteger) {
      throw new RangeError('UInt64 value is out of range');
    }
    const chunk = Buffer.allocUnsafe(8);
    chunk.writeBigUInt64LE(value);
    return this.append(chunk);
  }

  writeBigInt64LE(value: bigint): this {
    if (value < -0x8000_0000_0000_0000n || value > 0x7fff_ffff_ffff_ffffn) {
      throw new RangeError('Int64 value is out of range');
    }
    const chunk = Buffer.allocUnsafe(8);
    chunk.writeBigInt64LE(value);
    return this.append(chunk);
  }

  writeFloatLE(value: number): this {
    const chunk = Buffer.allocUnsafe(4);
    chunk.writeFloatLE(value);
    return this.append(chunk);
  }

  writeDoubleLE(value: number): this {
    const chunk = Buffer.allocUnsafe(8);
    chunk.writeDoubleLE(value);
    return this.append(chunk);
  }

  writeBytes(value: Uint8Array): this {
    return this.append(Buffer.isBuffer(value) ? value : Buffer.from(value));
  }

  writeNullTerminatedString(value: string, encoding: BufferEncoding = 'utf8'): this {
    if (value.includes('\0')) {
      throw new TypeError('Null-terminated strings cannot contain a zero byte');
    }
    return this.append(Buffer.from(value + '\0', encoding));
  }

  writeLengthEncodedInteger(value: number | bigint): this {
    const integer = typeof value === 'bigint' ? value : Number.isSafeInteger(value) ? BigInt(value) : -1n;
    if (integer < 0n || integer > maximumLengthEncodedInteger) {
      throw new RangeError('Length-encoded integer is out of range');
    }
    if (integer < 0xfb) {
      return this.writeUInt8(Number(integer));
    }
    if (integer <= 0xffffn) {
      this.writeUInt8(0xfc);
      return this.writeUInt16LE(Number(integer));
    }
    if (integer <= 0xff_ffffn) {
      this.writeUInt8(0xfd);
      return this.writeUInt24LE(Number(integer));
    }
    this.writeUInt8(0xfe);
    return this.writeBigUInt64LE(integer);
  }

  writeLengthEncodedBytes(value: Uint8Array | null): this {
    if (value === null) {
      return this.writeUInt8(0xfb);
    }
    this.writeLengthEncodedInteger(value.byteLength);
    return this.writeBytes(value);
  }

  writeLengthEncodedString(value: string | null, encoding: BufferEncoding = 'utf8'): this {
    return this.writeLengthEncodedBytes(value === null ? null : Buffer.from(value, encoding));
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.chunks, this.length);
  }

  private append(chunk: Buffer): this {
    this.chunks.push(chunk);
    this.length += chunk.length;
    return this;
  }

  private assertInteger(value: number, maximum: number, name: string): void {
    if (!Number.isInteger(value) || value < 0 || value > maximum) {
      throw new RangeError(`${name} value is out of range`);
    }
  }
}
