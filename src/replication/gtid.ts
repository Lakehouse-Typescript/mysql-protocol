import { BufferReader, BufferWriter } from '../protocol/codec.js';
import { MySqlProtocolError } from '../errors.js';
import { readMysqlBinaryVarint, readMysqlBinaryVarintNumber } from './varint.js';

const maximumUInt56 = 0x00ff_ffff_ffff_ffffn;
const maximumUInt48 = 0x0000_ffff_ffff_ffffn;
const maximumGno = 0x7fff_ffff_ffff_ffffn;
const maximumGnoExclusiveEnd = maximumGno + 1n;
const gtidNumberPattern = '(?:0[xX][0-9a-fA-F]+|0[0-7]*|[1-9][0-9]*)';
const gtidIntervalPattern = new RegExp(`^(${gtidNumberPattern})(?:-(${gtidNumberPattern}))?$`);

export interface MySqlGtidInterval {
  readonly start: bigint;
  readonly end: bigint;
}

export interface MySqlGtidSetEntry {
  readonly sid: string;
  readonly tag?: string;
  readonly intervals: readonly MySqlGtidInterval[];
}

export function parseGtidSet(text: string): readonly MySqlGtidSetEntry[] {
  if (typeof text !== 'string') {
    throw new TypeError('GTID set must be a string');
  }
  if (text.trim().length === 0) {
    return Object.freeze([]);
  }

  const grouped = new Map<string, { sid: string; tag: string; intervals: MySqlGtidInterval[] }>();
  for (const rawEntry of text.split(',')) {
    const entry = rawEntry.trim();
    if (entry.length === 0) continue;
    const fields = entry.split(':').map((field) => field.trim());
    const sid = normalizeSid(fields.shift() ?? '');
    if (fields.length === 0 || fields.some((field) => field.length === 0)) {
      throw new TypeError(`GTID set entry for ${sid} has no interval`);
    }

    let tag = '';
    let index = 0;
    let intervalCount = 0;
    while (index < fields.length) {
      const field = fields[index] ?? '';
      if (!isInterval(field)) {
        tag = normalizeTag(field);
        index += 1;
        if (index >= fields.length || !isInterval(fields[index] ?? '')) {
          throw new TypeError(`GTID set entry for ${sid} has a tag without an interval`);
        }
      }
      const interval = parseInterval(fields[index] ?? '');
      index += 1;
      intervalCount += 1;
      const key = `${sid}:${tag}`;
      let group = grouped.get(key);
      if (group === undefined) {
        group = { sid, tag, intervals: [] };
        grouped.set(key, group);
      }
      group.intervals.push(interval);
    }
    if (intervalCount === 0) {
      throw new TypeError(`GTID set entry for ${sid} has no interval`);
    }
  }

  return Object.freeze([...grouped.values()]
    .map((entry) => Object.freeze({
      sid: entry.sid,
      ...(entry.tag.length === 0 ? {} : { tag: entry.tag }),
      intervals: Object.freeze(normalizeIntervals(entry.intervals)),
    }))
    .sort(compareEntries));
}

export function formatGtidSet(entries: readonly MySqlGtidSetEntry[]): string {
  const grouped = new Map<string, Map<string, MySqlGtidInterval[]>>();
  for (const entry of entries) {
    const sid = normalizeSid(entry.sid);
    const tag = entry.tag === undefined ? '' : normalizeTag(entry.tag);
    if (entry.intervals.length === 0) {
      continue;
    }
    let tags = grouped.get(sid);
    if (tags === undefined) {
      tags = new Map();
      grouped.set(sid, tags);
    }
    // Normalize once after combining every fragment for this SID and tag.
    let current = tags.get(tag);
    if (current === undefined) {
      current = [];
      tags.set(tag, current);
    }
    for (const interval of entry.intervals) current.push(interval);
  }

  return [...grouped.entries()]
    .sort(([left], [right]) => compareText(left, right))
    .map(([sid, tags]) => {
      let entry = sid;
      for (const [tag, rawIntervals] of [...tags.entries()].sort(([left], [right]) => compareText(left, right))) {
        const intervals = normalizeIntervals(rawIntervals)
          .map(({ start, end }) => start === end - 1n ? start.toString() : `${start}-${end - 1n}`)
          .join(':');
        entry += tag.length === 0 ? `:${intervals}` : `:${tag}:${intervals}`;
      }
      return entry;
    })
    .join(',');
}

export function encodeGtidSet(text: string): Buffer {
  const entries = parseGtidSet(text);
  const tagged = entries.some((entry) => entry.tag !== undefined);
  const writer = new BufferWriter();

  if (tagged) {
    if (BigInt(entries.length) > maximumUInt48) {
      throw new RangeError('GTID set contains too many sources');
    }
    writeUnsignedLittleEndian(writer, 1n, 1);
    writeUnsignedLittleEndian(writer, BigInt(entries.length), 6);
    writeUnsignedLittleEndian(writer, 1n, 1);
    for (const entry of entries) {
      writer.writeBytes(uuidToBytes(entry.sid));
      const tag = entry.tag === undefined ? Buffer.alloc(0) : Buffer.from(entry.tag, 'ascii');
      writer.writeUInt8(tag.length).writeBytes(tag);
      writeIntervals(writer, entry.intervals);
    }
  } else {
    if (BigInt(entries.length) > maximumUInt56) {
      throw new RangeError('GTID set contains too many sources');
    }
    writeUnsignedLittleEndian(writer, BigInt(entries.length), 7);
    writer.writeUInt8(0);
    for (const entry of entries) {
      writer.writeBytes(uuidToBytes(entry.sid));
      writeIntervals(writer, entry.intervals);
    }
  }
  return writer.toBuffer();
}

export function decodeGtidSet(buffer: Buffer): readonly MySqlGtidSetEntry[] {
  const reader = new BufferReader(buffer);
  if (reader.remaining < 8) {
    throw new MySqlProtocolError('Encoded GTID set is truncated');
  }

  const firstByte = reader.readUInt8();
  const formatCode = buffer[7];
  let entryCount: number;
  let format: 0 | 1 | 2;
  if (formatCode === 0) {
    const sourceCount = BigInt(firstByte) + (readUnsignedLittleEndianBigInt(reader, 6) << 8n);
    if (sourceCount > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new MySqlProtocolError('Encoded GTID set source count is too large');
    }
    entryCount = Number(sourceCount);
    if (reader.readUInt8() !== 0) {
      throw new MySqlProtocolError('Encoded GTID set has an invalid binary v0 type code');
    }
    format = 0;
  } else if (firstByte === 1 && formatCode === 1) {
    entryCount = readUnsignedLittleEndian(reader, 6);
    if (reader.readUInt8() !== 1) {
      throw new MySqlProtocolError('Encoded GTID set has an invalid binary v1 type code');
    }
    format = 1;
  } else if (firstByte === 2 && formatCode === 2) {
    entryCount = readUnsignedLittleEndian(reader, 6);
    if (reader.readUInt8() !== 2) {
      throw new MySqlProtocolError('Encoded GTID set has an invalid binary v2 type code');
    }
    format = 2;
  } else {
    throw new MySqlProtocolError(`Unsupported encoded GTID set format code ${String(formatCode)}`);
  }

  if (format === 2) {
    return decodeGtidSetV2(reader, entryCount);
  }

  const tagged = format === 1;
  if (entryCount > Math.floor(reader.remaining / (tagged ? 25 : 24))) {
    throw new MySqlProtocolError('Encoded GTID set source count exceeds its length');
  }
  const entries: MySqlGtidSetEntry[] = [];
  for (let index = 0; index < entryCount; index += 1) {
    const sid = bytesToUuid(reader.readBytes(16));
    let tag: string | undefined;
    if (tagged) {
      const length = reader.readUInt8();
      const tagBytes = reader.readBytes(length);
      if (tagBytes.some((byte) => byte > 0x7f)) {
        throw new MySqlProtocolError('Encoded GTID set contains a non-ASCII tag');
      }
      const rawTag = tagBytes.toString('ascii');
      if (rawTag.length > 0) {
        try {
          tag = normalizeTag(rawTag);
        } catch (cause) {
          throw new MySqlProtocolError('Encoded GTID set contains an invalid tag', { cause });
        }
      }
    }
    const intervalCountBig = reader.readBigUInt64LE();
    if (intervalCountBig > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new MySqlProtocolError('Encoded GTID interval count is too large');
    }
    const intervalCount = Number(intervalCountBig);
    if (intervalCount > Math.floor(reader.remaining / 16)) {
      throw new MySqlProtocolError('Encoded GTID interval count exceeds its length');
    }
    const intervals: MySqlGtidInterval[] = [];
    for (let interval = 0; interval < intervalCount; interval += 1) {
      const start = reader.readBigUInt64LE();
      const end = reader.readBigUInt64LE();
      if (start === 0n || start > maximumGno || end <= start || end > maximumGnoExclusiveEnd) {
        throw new MySqlProtocolError('Encoded GTID set contains an invalid interval');
      }
      intervals.push(Object.freeze({ start, end }));
    }
    entries.push(Object.freeze({ sid, ...(tag === undefined || tag.length === 0 ? {} : { tag }), intervals: Object.freeze(intervals) }));
  }
  reader.assertDone();
  return Object.freeze(entries);
}

function decodeGtidSetV2(reader: BufferReader, entryCount: number): readonly MySqlGtidSetEntry[] {
  if (entryCount > Math.floor(reader.remaining / 2)) {
    throw new MySqlProtocolError('Encoded GTID set source count exceeds its length');
  }

  const tagCount = readMysqlBinaryVarintNumber(reader, 'GTID tag count');
  if (tagCount > Math.floor(reader.remaining / 2)) {
    throw new MySqlProtocolError('Encoded GTID tag count exceeds its length');
  }
  if (entryCount === 0) {
    if (tagCount !== 0) {
      throw new MySqlProtocolError('Encoded empty GTID set contains tags');
    }
    reader.assertDone();
    return Object.freeze([]);
  }

  const tags: string[] = [];
  for (let index = 0; index < tagCount; index += 1) {
    const length = readMysqlBinaryVarintNumber(reader, 'GTID tag length');
    if (length > 32) {
      throw new MySqlProtocolError('Encoded GTID set contains an overlong tag');
    }
    const bytes = reader.readBytes(length);
    if (bytes.some((byte) => byte > 0x7f)) {
      throw new MySqlProtocolError('Encoded GTID set contains a non-ASCII tag');
    }
    const rawTag = bytes.toString('ascii');
    if (rawTag.length === 0) {
      tags.push('');
    } else {
      try {
        tags.push(normalizeTag(rawTag));
      } catch (cause) {
        throw new MySqlProtocolError('Encoded GTID set contains an invalid tag', { cause });
      }
    }
  }

  const entries: MySqlGtidSetEntry[] = [];
  let previousSid: string | undefined;
  for (let index = 0; index < entryCount; index += 1) {
    const code = readMysqlBinaryVarint(reader, 'GTID TSID code');
    const tagIndex = code >> 1n;
    if (tagIndex >= BigInt(tags.length)) {
      throw new MySqlProtocolError('Encoded GTID set contains an invalid tag index');
    }
    const hasSid = (code & 1n) === 1n;
    if (previousSid === undefined && !hasSid) {
      throw new MySqlProtocolError('Encoded GTID set omits its first source UUID');
    }
    const sid = hasSid ? bytesToUuid(reader.readBytes(16)) : previousSid;
    if (sid === undefined) {
      throw new MySqlProtocolError('Encoded GTID set omits a source UUID');
    }
    const tag = tags[Number(tagIndex)] ?? '';
    const intervals = decodeGtidIntervalsV2(reader);
    entries.push(Object.freeze({
      sid,
      ...(tag.length === 0 ? {} : { tag }),
      intervals: Object.freeze(intervals),
    }));
    previousSid = sid;
  }
  reader.assertDone();
  return Object.freeze(entries);
}

function decodeGtidIntervalsV2(reader: BufferReader): MySqlGtidInterval[] {
  const encodedBoundaryCount = readMysqlBinaryVarint(reader, 'GTID interval boundary count');
  if (encodedBoundaryCount > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new MySqlProtocolError('Encoded GTID interval boundary count is too large');
  }
  const boundaryCount = Number(encodedBoundaryCount);
  const startsAtOne = (boundaryCount & 1) === 1;
  const encodedDeltaCount = boundaryCount;
  if (encodedDeltaCount > reader.remaining) {
    throw new MySqlProtocolError('Encoded GTID interval boundary count exceeds its length');
  }
  const totalBoundaryCount = boundaryCount + (startsAtOne ? 1 : 0);
  const intervals: MySqlGtidInterval[] = [];
  let previousBoundary = 0n;
  let intervalStart: bigint | undefined;
  for (let index = 0; index < totalBoundaryCount; index += 1) {
    let boundary: bigint;
    if (startsAtOne && index === 0) {
      boundary = 1n;
    } else {
      const delta = readMysqlBinaryVarint(reader, 'GTID interval boundary delta');
      boundary = index === 0 ? delta + 2n : previousBoundary + delta + 1n;
    }
    if (boundary <= 0n || boundary > maximumGnoExclusiveEnd) {
      throw new MySqlProtocolError('Encoded GTID set contains an out-of-range interval boundary');
    }
    if ((index & 1) === 0) {
      if (boundary > maximumGno) {
        throw new MySqlProtocolError('Encoded GTID set contains an out-of-range interval start');
      }
      intervalStart = boundary;
    } else {
      if (intervalStart === undefined || boundary <= intervalStart) {
        throw new MySqlProtocolError('Encoded GTID set contains an invalid interval');
      }
      intervals.push(Object.freeze({ start: intervalStart, end: boundary }));
      intervalStart = undefined;
    }
    previousBoundary = boundary;
  }
  if (intervalStart !== undefined) {
    throw new MySqlProtocolError('Encoded GTID set contains an incomplete interval');
  }
  return intervals;
}

function writeIntervals(writer: BufferWriter, intervals: readonly MySqlGtidInterval[]): void {
  const normalized = normalizeIntervals(intervals);
  writer.writeBigUInt64LE(BigInt(normalized.length));
  for (const { start, end } of normalized) {
    writer.writeBigUInt64LE(start).writeBigUInt64LE(end);
  }
}

function normalizeIntervals(intervals: readonly MySqlGtidInterval[]): MySqlGtidInterval[] {
  const sorted = [...intervals].sort((left, right) => left.start < right.start ? -1 : left.start > right.start ? 1 : 0);
  const merged: MySqlGtidInterval[] = [];
  for (const interval of sorted) {
    if (interval.start <= 0n || interval.start > maximumGno || interval.end <= interval.start || interval.end > maximumGnoExclusiveEnd) {
      throw new RangeError('GTID interval is outside the supported range');
    }
    const previous = merged.at(-1);
    if (previous !== undefined && interval.start <= previous.end) {
      merged[merged.length - 1] = Object.freeze({ start: previous.start, end: interval.end > previous.end ? interval.end : previous.end });
    } else {
      merged.push(Object.freeze({ start: interval.start, end: interval.end }));
    }
  }
  return merged;
}

function parseInterval(text: string): MySqlGtidInterval {
  const match = gtidIntervalPattern.exec(text);
  if (match === null) {
    throw new TypeError(`Invalid GTID interval '${text}'`);
  }
  const start = parseGtidNumber(match[1] ?? '0');
  const inclusiveEnd = parseGtidNumber(match[2] ?? match[1] ?? '0');
  if (start <= 0n || start > maximumGno || inclusiveEnd < start || inclusiveEnd > maximumGno) {
    throw new RangeError(`GTID interval '${text}' is outside the supported range`);
  }
  return Object.freeze({ start, end: inclusiveEnd + 1n });
}

function parseGtidNumber(text: string): bigint {
  let base: 8 | 10 | 16;
  let digits = text;
  if (/^0[xX]/.test(text)) {
    base = 16;
    digits = text.slice(2).replace(/^0+/, '') || '0';
  } else if (text.startsWith('0')) {
    base = 8;
    digits = text.slice(1).replace(/^0+/, '') || '0';
  } else {
    base = 10;
  }

  const maximumDigits = base === 8 ? 21 : base === 10 ? 19 : 16;
  if (digits.length > maximumDigits) {
    throw new RangeError('GTID sequence number is outside the supported range');
  }
  const value = base === 8
    ? BigInt(`0o${digits}`)
    : base === 16
      ? BigInt(`0x${digits}`)
      : BigInt(digits);
  if (value > maximumGno) {
    throw new RangeError('GTID sequence number is outside the supported range');
  }
  return value;
}

function normalizeTag(tag: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]{0,31}$/.test(tag)) {
    throw new TypeError(`Invalid GTID tag '${tag}'`);
  }
  return tag.toLowerCase();
}

function isInterval(text: string): boolean {
  return gtidIntervalPattern.test(text);
}

function normalizeSid(sid: string): string {
  const normalized = sid.toLowerCase();
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(normalized)) {
    throw new TypeError(`Invalid GTID source UUID '${sid}'`);
  }
  return normalized;
}

function uuidToBytes(sid: string): Buffer {
  return Buffer.from(sid.replaceAll('-', ''), 'hex');
}

function bytesToUuid(bytes: Buffer): string {
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function readUnsignedLittleEndian(reader: BufferReader, length: number): number {
  const value = readUnsignedLittleEndianBigInt(reader, length);
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new MySqlProtocolError('Encoded GTID set source count is too large');
  }
  return Number(value);
}

function readUnsignedLittleEndianBigInt(reader: BufferReader, length: number): bigint {
  const bytes = reader.readBytes(length);
  let value = 0n;
  for (let index = 0; index < bytes.length; index += 1) {
    value |= BigInt(bytes[index] ?? 0) << BigInt(index * 8);
  }
  return value;
}

function writeUnsignedLittleEndian(writer: BufferWriter, value: bigint, length: number): void {
  const bytes = Buffer.allocUnsafe(length);
  let remaining = value;
  for (let index = 0; index < length; index += 1) {
    bytes[index] = Number(remaining & 0xffn);
    remaining >>= 8n;
  }
  if (remaining !== 0n) {
    throw new RangeError(`Value does not fit in ${length} bytes`);
  }
  writer.writeBytes(bytes);
}

function compareEntries(left: MySqlGtidSetEntry, right: MySqlGtidSetEntry): number {
  return compareText(left.sid, right.sid) || compareText(left.tag ?? '', right.tag ?? '');
}

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
