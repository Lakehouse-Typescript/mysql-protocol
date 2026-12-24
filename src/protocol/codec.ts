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

  /** Same as `readBigUInt64LE()`, but a number when it is exact, which is much faster. */
  readUInt64LE(): number | bigint {
    this.require(8);
    const high = this.buffer.readUInt32LE(this.offset + 4);
    if (high > 0x1f_ffff) return this.readBigUInt64LE();
    const low = this.buffer.readUInt32LE(this.offset);
    this.offset += 8;
    return high * 0x1_0000_0000 + low;
  }

  /** Same as `readBigInt64LE()`, but a number when it is exact, which is much faster. */
  readInt64LE(): number | bigint {
    this.require(8);
    const high = this.buffer.readInt32LE(this.offset + 4);
    if (high > 0x1f_ffff || high < -0x1f_ffff) return this.readBigInt64LE();
    const low = this.buffer.readUInt32LE(this.offset);
    this.offset += 8;
    return high * 0x1_0000_0000 + low;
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

  /** Moves past `length` bytes and returns where they start. */
  skip(length: number): number {
    this.require(length);
    const start = this.offset;
    this.offset += length;
    return start;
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
    const marker = this.readUInt8();
    let value: number;
    if (marker < 0xfb) value = marker;
    else if (marker === 0xfb) return null;
    else if (marker === 0xfc) value = this.readUInt16LE();
    else if (marker === 0xfd) value = this.readUInt24LE();
    else if (marker === 0xfe) value = Number(this.readBigUInt64LE());
    else throw new MySqlProtocolError('Invalid length-encoded integer marker');
    if (value > maximum) {
      throw new MySqlProtocolError('Length-encoded integer exceeds the supported range');
    }
    return value;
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
  private buffer: Buffer = Buffer.alloc(0);
  private length = 0;

  writeUInt8(value: number): this {
    this.assertInteger(value, 0xff, 'UInt8');
    const offset = this.reserve(1);
    this.buffer[offset] = value;
    return this;
  }

  writeInt8(value: number): this {
    if (!Number.isInteger(value) || value < -0x80 || value > 0x7f) {
      throw new RangeError('Int8 value is out of range');
    }
    const offset = this.reserve(1);
    this.buffer.writeInt8(value, offset);
    return this;
  }

  writeUInt16LE(value: number): this {
    this.assertInteger(value, 0xffff, 'UInt16');
    const offset = this.reserve(2);
    this.buffer.writeUInt16LE(value, offset);
    return this;
  }

  writeInt16LE(value: number): this {
    if (!Number.isInteger(value) || value < -0x8000 || value > 0x7fff) {
      throw new RangeError('Int16 value is out of range');
    }
    const offset = this.reserve(2);
    this.buffer.writeInt16LE(value, offset);
    return this;
  }

  writeUInt24LE(value: number): this {
    this.assertInteger(value, 0xff_ffff, 'UInt24');
    const offset = this.reserve(3);
    this.buffer.writeUIntLE(value, offset, 3);
    return this;
  }

  writeInt24LE(value: number): this {
    if (!Number.isInteger(value) || value < -0x80_0000 || value > 0x7f_ffff) {
      throw new RangeError('Int24 value is out of range');
    }
    return this.writeUInt24LE(value < 0 ? value + 0x100_0000 : value);
  }

  writeUInt32LE(value: number): this {
    this.assertInteger(value, 0xffff_ffff, 'UInt32');
    const offset = this.reserve(4);
    this.buffer.writeUInt32LE(value, offset);
    return this;
  }

  writeInt32LE(value: number): this {
    if (!Number.isInteger(value) || value < -0x8000_0000 || value > 0x7fff_ffff) {
      throw new RangeError('Int32 value is out of range');
    }
    const offset = this.reserve(4);
    this.buffer.writeInt32LE(value, offset);
    return this;
  }

  writeBigUInt64LE(value: bigint): this {
    if (value < 0n || value > maximumLengthEncodedInteger) {
      throw new RangeError('UInt64 value is out of range');
    }
    const offset = this.reserve(8);
    this.buffer.writeBigUInt64LE(value, offset);
    return this;
  }

  writeBigInt64LE(value: bigint): this {
    if (value < -0x8000_0000_0000_0000n || value > 0x7fff_ffff_ffff_ffffn) {
      throw new RangeError('Int64 value is out of range');
    }
    const offset = this.reserve(8);
    this.buffer.writeBigInt64LE(value, offset);
    return this;
  }

  writeFloatLE(value: number): this {
    const offset = this.reserve(4);
    this.buffer.writeFloatLE(value, offset);
    return this;
  }

  writeDoubleLE(value: number): this {
    const offset = this.reserve(8);
    this.buffer.writeDoubleLE(value, offset);
    return this;
  }

  writeBytes(value: Uint8Array): this {
    const offset = this.reserve(value.byteLength);
    this.buffer.set(value, offset);
    return this;
  }

  writeNullTerminatedString(value: string, encoding: BufferEncoding = 'utf8'): this {
    if (value.includes('\0')) {
      throw new TypeError('Null-terminated strings cannot contain a zero byte');
    }
    return this.writeBytes(Buffer.from(value + '\0', encoding));
  }

  writeLengthEncodedInteger(value: number | bigint): this {
    if (typeof value === 'number' ? !Number.isSafeInteger(value) || value < 0 : value < 0n || value > maximumLengthEncodedInteger) {
      throw new RangeError('Length-encoded integer is out of range');
    }
    if (value < 0xfb) {
      return this.writeUInt8(Number(value));
    }
    if (value <= 0xffff) {
      return this.writeUInt8(0xfc).writeUInt16LE(Number(value));
    }
    if (value <= 0xff_ffff) {
      return this.writeUInt8(0xfd).writeUInt24LE(Number(value));
    }
    return this.writeUInt8(0xfe).writeBigUInt64LE(BigInt(value));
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

  /** Same as `writeLengthEncodedString()`, without an extra copy for short text. The text must be well-formed. */
  writeLengthEncodedUtf8(value: string): this {
    const maximumLength = value.length * 3;
    if (maximumLength >= 0xfb) {
      return this.writeLengthEncodedBytes(Buffer.from(value, 'utf8'));
    }
    const offset = this.reserve(maximumLength + 1);
    const length = this.buffer.write(value, offset + 1, 'utf8');
    this.buffer[offset] = length;
    this.length = offset + 1 + length;
    return this;
  }

  /** Returns what was written so far. The writer can go on, and does not change the returned bytes. */
  toBuffer(): Buffer {
    return this.buffer.subarray(0, this.length);
  }

  /** Makes room for `size` bytes and returns where they start. */
  private reserve(size: number): number {
    const offset = this.length;
    const needed = offset + size;
    if (needed > this.buffer.length) {
      // Grows by half, so that one large value does not double its own size.
      const grown = Buffer.allocUnsafe(offset === 0 ? Math.max(needed + 16, 64) : Math.max(needed, Math.ceil(offset * 1.5), 128));
      this.buffer.copy(grown, 0, 0, offset);
      this.buffer = grown;
    }
    this.length = needed;
    return offset;
  }

  private assertInteger(value: number, maximum: number, name: string): void {
    if (!Number.isInteger(value) || value < 0 || value > maximum) {
      throw new RangeError(`${name} value is out of range`);
    }
  }
}
