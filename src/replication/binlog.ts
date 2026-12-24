import { constants as zlibConstants, crc32 as zlibCrc32, zstdDecompressSync } from 'node:zlib';
import { BufferReader } from '../protocol/codec.js';
import { decodeMySqlBinlogQuery } from '../protocol/charset.js';
import { MySqlProtocolError } from '../errors.js';
import { decodeGtidSet, type MySqlGtidSetEntry } from './gtid.js';
import { readMysqlBinarySignedVarint, readMysqlBinaryVarint, readMysqlBinaryVarintNumber } from './varint.js';

export enum MySqlBinlogEventType {
  Unknown = 0,
  StartV3 = 1,
  Query = 2,
  Stop = 3,
  Rotate = 4,
  Intvar = 5,
  Load = 6,
  Slave = 7,
  CreateFile = 8,
  AppendBlock = 9,
  ExecLoad = 10,
  DeleteFile = 11,
  NewLoad = 12,
  Rand = 13,
  UserVar = 14,
  FormatDescription = 15,
  Xid = 16,
  BeginLoadQuery = 17,
  ExecuteLoadQuery = 18,
  TableMap = 19,
  PreGaWriteRows = 20,
  PreGaUpdateRows = 21,
  PreGaDeleteRows = 22,
  WriteRowsV1 = 23,
  UpdateRowsV1 = 24,
  DeleteRowsV1 = 25,
  Incident = 26,
  HeartbeatV1 = 27,
  Ignorable = 28,
  RowsQuery = 29,
  WriteRowsV2 = 30,
  UpdateRowsV2 = 31,
  DeleteRowsV2 = 32,
  Gtid = 33,
  AnonymousGtid = 34,
  PreviousGtids = 35,
  TransactionContext = 36,
  ViewChange = 37,
  XaPrepare = 38,
  PartialUpdateRows = 39,
  TransactionPayload = 40,
  HeartbeatV2 = 41,
  GtidTagged = 42,
}

export interface MySqlBinlogEventHeader {
  readonly timestamp: number;
  readonly type: number;
  readonly typeName: string;
  readonly serverId: number;
  readonly eventSize: number;
  readonly logPosition: number;
  readonly flags: number;
}

export interface MySqlBinlogFormatDescription {
  readonly binlogVersion: number;
  readonly serverVersion: string;
  readonly createdAt: number;
  readonly commonHeaderLength: number;
  readonly eventHeaderLengths: Buffer;
  readonly checksumAlgorithm: 'off' | 'crc32' | 'unknown';
}

export interface MySqlBinlogQueryEvent {
  readonly threadId: number;
  readonly executionTime: number;
  readonly schema: string;
  readonly errorCode: number;
  readonly statusVariables: Buffer;
  readonly characterSet?: number;
  readonly query: string;
}

export interface MySqlBinlogRotateEvent {
  readonly position: bigint;
  readonly fileName: string;
}

export interface MySqlBinlogTableMapEvent {
  readonly tableId: bigint;
  readonly flags: number;
  readonly schema: string;
  readonly table: string;
  readonly columnTypes: Buffer;
  readonly columnMetadata: Buffer;
  readonly nullableColumns: Buffer;
  readonly optionalMetadata: Buffer;
}

export interface MySqlBinlogRowsEvent {
  readonly tableId: bigint;
  readonly flags: number;
  readonly extraData: Buffer;
  readonly columnCount: number;
  readonly columnsPresentBefore: Buffer;
  readonly columnsPresentAfter?: Buffer;
  readonly rowData: Buffer;
  readonly tableMap?: MySqlBinlogTableMapEvent;
}

export interface MySqlBinlogGtidEvent {
  readonly flags: number;
  readonly sid: string;
  readonly gno: bigint;
  readonly tag?: string;
  readonly data: Buffer;
}

export interface MySqlBinlogXidEvent {
  readonly xid: bigint;
}

export interface MySqlBinlogHeartbeatEvent {
  readonly fileName?: string;
  readonly position: bigint;
}

export interface MySqlBinlogTransactionPayload {
  readonly compressionType: 'none' | 'zstd';
  readonly compressedSize: number;
  readonly uncompressedSize: number;
  readonly declaredUncompressedSize?: number;
  readonly events: readonly MySqlBinlogEvent[];
}

export interface MySqlBinlogEvent {
  readonly header: MySqlBinlogEventHeader;
  readonly raw: Buffer;
  readonly payload: Buffer;
  readonly checksum?: { readonly algorithm: 'crc32'; readonly value: number; readonly valid: boolean };
  readonly formatDescription?: MySqlBinlogFormatDescription;
  readonly query?: MySqlBinlogQueryEvent;
  readonly rotate?: MySqlBinlogRotateEvent;
  readonly tableMap?: MySqlBinlogTableMapEvent;
  readonly rows?: MySqlBinlogRowsEvent;
  readonly gtid?: MySqlBinlogGtidEvent;
  readonly previousGtids?: readonly MySqlGtidSetEntry[];
  readonly xid?: MySqlBinlogXidEvent;
  readonly heartbeat?: MySqlBinlogHeartbeatEvent;
  readonly transactionPayload?: MySqlBinlogTransactionPayload;
}

export interface MySqlBinlogDecoderOptions {
  readonly verifyChecksums?: boolean | undefined;
  readonly initialFileName?: string | undefined;
  readonly maxTransactionPayloadBytes?: number | undefined;
  readonly maxTransactionPayloadEvents?: number | undefined;
}

const BINLOG_MINIMAL_HEADER_LENGTH = 19;
const FORMAT_DESCRIPTION_FIXED_PAYLOAD_LENGTH = 2 + 50 + 4 + 1;
const BINLOG_CHECKSUM_TRAILER_LENGTH = 1 + 4;
const DEFAULT_MAX_TRANSACTION_PAYLOAD_BYTES = 64 * 1024 * 1024;
const DEFAULT_MAX_TRANSACTION_PAYLOAD_EVENTS = 100_000;
const MAX_TRANSACTION_PAYLOAD_METADATA_FIELDS = 256;
const ROWS_EVENT_STMT_END_F = 0x0001;
const MAX_HEARTBEAT_FIELDS = 256;
const maximumGno = 0x7fff_ffff_ffff_ffffn;
const maximumGnoExclusiveEnd = maximumGno + 1n;
const forbiddenTransactionPayloadEventTypes = new Set<number>([
  MySqlBinlogEventType.Unknown,
  MySqlBinlogEventType.StartV3,
  MySqlBinlogEventType.Stop,
  MySqlBinlogEventType.Rotate,
  MySqlBinlogEventType.Slave,
  MySqlBinlogEventType.FormatDescription,
  MySqlBinlogEventType.Incident,
  MySqlBinlogEventType.HeartbeatV1,
  MySqlBinlogEventType.Gtid,
  MySqlBinlogEventType.AnonymousGtid,
  MySqlBinlogEventType.PreviousGtids,
  MySqlBinlogEventType.TransactionContext,
  MySqlBinlogEventType.ViewChange,
  MySqlBinlogEventType.TransactionPayload,
  MySqlBinlogEventType.HeartbeatV2,
  MySqlBinlogEventType.GtidTagged,
]);

export class MySqlBinlogDecoder {
  private readonly verifyChecksums: boolean;
  private readonly maxTransactionPayloadBytes: number;
  private readonly maxTransactionPayloadEvents: number;
  private checksumAlgorithm: 'off' | 'crc32' | 'unknown' = 'unknown';
  private commonHeaderLength = 19;
  private eventHeaderLengths = Buffer.alloc(0);
  private readonly tableMaps = new Map<bigint, MySqlBinlogTableMapEvent>();
  private currentFileName: string | undefined;

  constructor(options: MySqlBinlogDecoderOptions = {}) {
    this.verifyChecksums = options.verifyChecksums ?? true;
    this.maxTransactionPayloadBytes = options.maxTransactionPayloadBytes ?? DEFAULT_MAX_TRANSACTION_PAYLOAD_BYTES;
    if (!Number.isSafeInteger(this.maxTransactionPayloadBytes) ||
      this.maxTransactionPayloadBytes < 1 || this.maxTransactionPayloadBytes > 0x7fff_ffff) {
      throw new RangeError('maxTransactionPayloadBytes must be between 1 and 2147483647');
    }
    this.maxTransactionPayloadEvents = options.maxTransactionPayloadEvents ?? DEFAULT_MAX_TRANSACTION_PAYLOAD_EVENTS;
    if (!Number.isSafeInteger(this.maxTransactionPayloadEvents) || this.maxTransactionPayloadEvents < 1) {
      throw new RangeError('maxTransactionPayloadEvents must be a positive safe integer');
    }
    this.currentFileName = options.initialFileName;
  }

  get fileName(): string | undefined {
    return this.currentFileName;
  }

  decode(eventBytes: Buffer): MySqlBinlogEvent {
    return this.decodeEvent(eventBytes, true);
  }

  private decodeEvent(
    eventBytes: Buffer,
    checksumsEnabled: boolean,
    logPositionOverride?: number,
  ): MySqlBinlogEvent {
    if (eventBytes.length < BINLOG_MINIMAL_HEADER_LENGTH) {
      throw new MySqlProtocolError('Binlog event is shorter than its common header');
    }
    const headerReader = new BufferReader(eventBytes);
    const timestamp = headerReader.readUInt32LE();
    const type = headerReader.readUInt8();
    const serverId = headerReader.readUInt32LE();
    const eventSize = headerReader.readUInt32LE();
    const rawLogPosition = headerReader.readUInt32LE();
    const flags = headerReader.readUInt16LE();
    if (eventSize !== eventBytes.length) {
      throw new MySqlProtocolError(`Binlog event size ${eventSize} does not match received length ${eventBytes.length}`);
    }
    const eventHeaderLength = type === MySqlBinlogEventType.FormatDescription || type === MySqlBinlogEventType.Rotate
      ? BINLOG_MINIMAL_HEADER_LENGTH
      : this.commonHeaderLength;
    if (eventSize < eventHeaderLength) {
      throw new MySqlProtocolError(`Binlog event size ${eventSize} is smaller than its header`);
    }

    const header = Object.freeze({
      timestamp,
      type,
      typeName: getEventTypeName(type),
      serverId,
      eventSize,
      logPosition: logPositionOverride ?? rawLogPosition,
      flags,
    });
    const raw = Buffer.from(eventBytes);
    let payloadEnd = eventBytes.length;
    let checksum: MySqlBinlogEvent['checksum'];
    let nextChecksumAlgorithm = this.checksumAlgorithm;

    if (type === MySqlBinlogEventType.FormatDescription) {
      if (!checksumsEnabled) {
        throw new MySqlProtocolError('FORMAT_DESCRIPTION_EVENT cannot appear inside TRANSACTION_PAYLOAD_EVENT');
      }
      const trailer = detectFormatDescriptionTrailer(eventBytes);
      nextChecksumAlgorithm = trailer.algorithm;
      if (trailer.algorithm === 'crc32') {
        const expected = eventBytes.readUInt32LE(eventBytes.length - 4);
        const actual = crc32(eventBytes.subarray(0, eventBytes.length - 4));
        checksum = Object.freeze({ algorithm: 'crc32', value: expected, valid: expected === actual });
        if (this.verifyChecksums && expected !== actual) {
          throw new MySqlProtocolError('FORMAT_DESCRIPTION_EVENT checksum does not match');
        }
      }
      payloadEnd = eventBytes.length - trailer.length;
    } else if (checksumsEnabled && this.checksumAlgorithm === 'crc32') {
      if (eventBytes.length < eventHeaderLength + 4) {
        throw new MySqlProtocolError('Checksummed binlog event is shorter than its checksum');
      }
      const expected = eventBytes.readUInt32LE(eventBytes.length - 4);
      const actual = crc32(eventBytes.subarray(0, eventBytes.length - 4));
      checksum = Object.freeze({ algorithm: 'crc32', value: expected, valid: expected === actual });
      if (this.verifyChecksums && expected !== actual) {
        throw new MySqlProtocolError(`Binlog event ${header.typeName} checksum does not match`);
      }
      payloadEnd -= 4;
    }

    const payload = Buffer.from(eventBytes.subarray(eventHeaderLength, payloadEnd));
    const base = { header, raw, payload, ...(checksum === undefined ? {} : { checksum }) };
    switch (type) {
      case MySqlBinlogEventType.FormatDescription: {
        const formatDescription = this.decodeFormatDescription(payload, nextChecksumAlgorithm);
        return Object.freeze({ ...base, formatDescription });
      }
      case MySqlBinlogEventType.Query:
        return Object.freeze({ ...base, query: this.decodeQuery(payload, type) });
      case MySqlBinlogEventType.Rotate: {
        const rotate = this.decodeRotate(payload, type);
        this.currentFileName = rotate.fileName;
        this.tableMaps.clear();
        return Object.freeze({ ...base, rotate });
      }
      case MySqlBinlogEventType.TableMap: {
        const tableMap = this.decodeTableMap(payload, type);
        this.tableMaps.set(tableMap.tableId, copyTableMap(tableMap));
        return Object.freeze({ ...base, tableMap });
      }
      case MySqlBinlogEventType.WriteRowsV1:
      case MySqlBinlogEventType.UpdateRowsV1:
      case MySqlBinlogEventType.DeleteRowsV1:
      case MySqlBinlogEventType.WriteRowsV2:
      case MySqlBinlogEventType.UpdateRowsV2:
      case MySqlBinlogEventType.DeleteRowsV2:
      case MySqlBinlogEventType.PartialUpdateRows: {
        const rows = this.decodeRows(payload, type);
        if ((rows.flags & ROWS_EVENT_STMT_END_F) !== 0) {
          this.tableMaps.delete(rows.tableId);
        }
        return Object.freeze({ ...base, rows });
      }
      case MySqlBinlogEventType.Gtid:
        return Object.freeze({ ...base, gtid: decodeGtid(payload) });
      case MySqlBinlogEventType.AnonymousGtid:
        return Object.freeze({ ...base, gtid: decodeGtid(payload, true) });
      case MySqlBinlogEventType.GtidTagged:
        return Object.freeze({ ...base, gtid: decodeTaggedGtid(payload) });
      case MySqlBinlogEventType.PreviousGtids:
        return Object.freeze({ ...base, previousGtids: decodePreviousGtids(payload) });
      case MySqlBinlogEventType.TransactionPayload:
        return Object.freeze({ ...base, transactionPayload: this.decodeTransactionPayload(payload, header) });
      case MySqlBinlogEventType.Xid: {
        const reader = new BufferReader(payload);
        const xid = Object.freeze({ xid: reader.readBigUInt64LE() });
        reader.assertDone();
        return Object.freeze({ ...base, xid });
      }
      case MySqlBinlogEventType.HeartbeatV1: {
        const heartbeat = decodeHeartbeatV1(payload, header.logPosition, this.currentFileName);
        if (heartbeat.fileName !== undefined) {
          this.currentFileName = heartbeat.fileName;
        }
        return Object.freeze({ ...base, heartbeat });
      }
      case MySqlBinlogEventType.HeartbeatV2: {
        const heartbeat = decodeHeartbeatV2(payload);
        this.currentFileName = heartbeat.fileName;
        return Object.freeze({ ...base, heartbeat });
      }
      default:
        return Object.freeze(base);
    }
  }

  private decodeTransactionPayload(
    payload: Buffer,
    header: MySqlBinlogEventHeader,
  ): MySqlBinlogTransactionPayload {
    const reader = new BufferReader(payload);
    let compressionType: 'none' | 'zstd' | undefined;
    let compressedSize: number | undefined;
    let declaredUncompressedSize: number | undefined;
    let fieldCount = 0;
    let foundEndMark = false;

    while (reader.remaining > 0) {
      const fieldType = readBinlogLengthEncodedInteger(reader, 'transaction payload field type');
      if (fieldType === 0n) {
        foundEndMark = true;
        break;
      }
      fieldCount += 1;
      if (fieldCount > MAX_TRANSACTION_PAYLOAD_METADATA_FIELDS) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT metadata contains too many fields');
      }
      const fieldLength = readBinlogLengthEncodedInteger(reader, 'transaction payload field length');
      if (fieldLength > BigInt(reader.remaining)) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT metadata field exceeds its payload');
      }

      if (fieldType === 1n || fieldType === 2n || fieldType === 3n) {
        const valueOffset = reader.position;
        const value = readBinlogLengthEncodedInteger(reader, 'transaction payload metadata value');
        if (BigInt(reader.position - valueOffset) !== fieldLength) {
          throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT metadata field length does not match its value');
        }
        if (fieldType === 1n) {
          if (compressedSize !== undefined) {
            throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT contains a duplicate payload size field');
          }
          if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
            throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT payload size exceeds the supported range');
          }
          compressedSize = Number(value);
        } else if (fieldType === 2n) {
          if (compressionType !== undefined) {
            throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT contains a duplicate compression type field');
          }
          if (value === 0n) {
            compressionType = 'zstd';
          } else if (value === 255n) {
            compressionType = 'none';
          } else {
            throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT uses an unsupported compression type');
          }
        } else {
          if (declaredUncompressedSize !== undefined) {
            throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT contains a duplicate uncompressed size field');
          }
          if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
            throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT uncompressed size exceeds the supported range');
          }
          declaredUncompressedSize = Number(value);
        }
      } else {
        reader.readBytes(Number(fieldLength));
      }
    }

    if (!foundEndMark) {
      throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT metadata is missing its end mark');
    }
    if (compressedSize === undefined || compressionType === undefined) {
      throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT metadata is missing a required field');
    }
    if (compressedSize !== reader.remaining) {
      throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT payload size does not match its event size');
    }
    if (compressedSize === 0) {
      throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT payload cannot be empty');
    }

    const compressedPayload = reader.readBytes(compressedSize);
    let uncompressedPayload: Buffer;
    if (compressionType === 'none') {
      if (declaredUncompressedSize !== undefined && declaredUncompressedSize !== compressedSize) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT uncompressed size does not match its payload size');
      }
      if (compressedSize > this.maxTransactionPayloadBytes) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT exceeds the configured uncompressed payload limit');
      }
      uncompressedPayload = Buffer.from(compressedPayload);
    } else {
      if (declaredUncompressedSize !== undefined && declaredUncompressedSize > this.maxTransactionPayloadBytes) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT exceeds the configured uncompressed payload limit');
      }
      const windowLogMax = Math.max(10, Math.ceil(Math.log2(this.maxTransactionPayloadBytes)));
      try {
        uncompressedPayload = zstdDecompressSync(compressedPayload, {
          maxOutputLength: this.maxTransactionPayloadBytes,
          params: { [zlibConstants.ZSTD_d_windowLogMax]: windowLogMax },
        });
      } catch (cause) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT contains invalid Zstandard data', { cause });
      }
      if (declaredUncompressedSize !== undefined && uncompressedPayload.length !== declaredUncompressedSize) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT decompressed size does not match its metadata');
      }
    }

    const events = this.decodeTransactionPayloadEvents(uncompressedPayload, header);
    return Object.freeze({
      compressionType,
      compressedSize,
      uncompressedSize: uncompressedPayload.length,
      ...(declaredUncompressedSize === undefined ? {} : { declaredUncompressedSize }),
      events,
    });
  }

  private decodeTransactionPayloadEvents(
    payload: Buffer,
    outerHeader: MySqlBinlogEventHeader,
  ): readonly MySqlBinlogEvent[] {
    const previousTableMaps = new Map(this.tableMaps);
    const previousFileName = this.currentFileName;
    const events: MySqlBinlogEvent[] = [];
    let offset = 0;
    try {
      while (offset < payload.length) {
        const remaining = payload.length - offset;
        if (remaining < BINLOG_MINIMAL_HEADER_LENGTH) {
          throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT ends with an incomplete binlog event header');
        }
        const type = payload.readUInt8(offset + 4);
        if (forbiddenTransactionPayloadEventTypes.has(type)) {
          throw new MySqlProtocolError(
            'TRANSACTION_PAYLOAD_EVENT contains an event type that cannot be part of a transaction payload',
          );
        }
        const eventSize = payload.readUInt32LE(offset + 9);
        if (eventSize < this.commonHeaderLength || eventSize > remaining) {
          throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT contains an invalid embedded event size');
        }
        if (events.length >= this.maxTransactionPayloadEvents) {
          throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT exceeds the configured embedded event limit');
        }
        events.push(this.decodeEvent(payload.subarray(offset, offset + eventSize), false, outerHeader.logPosition));
        offset += eventSize;
      }
      if (events.length === 0) {
        throw new MySqlProtocolError('TRANSACTION_PAYLOAD_EVENT contains no embedded events');
      }
      return Object.freeze(events);
    } catch (cause) {
      this.tableMaps.clear();
      for (const [tableId, tableMap] of previousTableMaps) {
        this.tableMaps.set(tableId, tableMap);
      }
      this.currentFileName = previousFileName;
      throw cause;
    }
  }

  private decodeFormatDescription(
    payload: Buffer,
    checksumAlgorithm: MySqlBinlogFormatDescription['checksumAlgorithm'],
  ): MySqlBinlogFormatDescription {
    const reader = new BufferReader(payload);
    const binlogVersion = reader.readUInt16LE();
    const serverVersion = reader.readBytes(50).toString('ascii').replace(/\0.*$/s, '');
    const createdAt = reader.readUInt32LE();
    const commonHeaderLength = reader.readUInt8();
    if (commonHeaderLength < 19) {
      throw new MySqlProtocolError(`Unsupported binlog common header length ${commonHeaderLength}`);
    }
    const eventHeaderLengths = Buffer.from(reader.readRemaining());
    const formatDescription = Object.freeze({
      binlogVersion,
      serverVersion,
      createdAt,
      commonHeaderLength,
      eventHeaderLengths,
      checksumAlgorithm,
    });
    this.commonHeaderLength = commonHeaderLength;
    this.eventHeaderLengths = Buffer.from(eventHeaderLengths);
    this.checksumAlgorithm = checksumAlgorithm;
    return formatDescription;
  }

  private decodeQuery(payload: Buffer, type: number): MySqlBinlogQueryEvent {
    const reader = new BufferReader(payload);
    const postHeaderLength = this.getPostHeaderLength(type, 13);
    if (postHeaderLength < 13) {
      throw new MySqlProtocolError(`QUERY_EVENT post-header is too short: ${postHeaderLength}`);
    }
    const threadId = reader.readUInt32LE();
    const executionTime = reader.readUInt32LE();
    const schemaLength = reader.readUInt8();
    const errorCode = reader.readUInt16LE();
    const statusVariablesLength = reader.readUInt16LE();
    if (postHeaderLength > 13) {
      reader.readBytes(postHeaderLength - 13);
    }
    const statusVariables = Buffer.from(reader.readBytes(statusVariablesLength));
    const schemaBytes = reader.readBytes(schemaLength);
    if (reader.readUInt8() !== 0) {
      throw new MySqlProtocolError('QUERY_EVENT schema name is missing its terminator');
    }
    const queryBytes = reader.readRemaining();
    const { characterSet, databaseCharacterSet } = readQueryCharacterSets(statusVariables);
    const schemaCharacterSet = databaseCharacterSet ?? characterSet;
    const schema = schemaCharacterSet === undefined
      ? decodeBinlogText(schemaBytes, 45, 'QUERY_EVENT schema')
      : decodeBinlogText(schemaBytes, schemaCharacterSet, 'QUERY_EVENT schema');
    let query: string;
    if (characterSet === undefined) {
      query = decodeBinlogText(queryBytes, 45, 'QUERY_EVENT query');
    } else {
      query = decodeBinlogText(queryBytes, characterSet, 'QUERY_EVENT query');
    }
    return Object.freeze({
      threadId,
      executionTime,
      schema,
      errorCode,
      statusVariables,
      ...(characterSet === undefined ? {} : { characterSet }),
      query,
    });
  }

  private decodeRotate(payload: Buffer, type: number): MySqlBinlogRotateEvent {
    const reader = new BufferReader(payload);
    const postHeaderLength = this.getPostHeaderLength(type, 8);
    if (postHeaderLength < 8) {
      throw new MySqlProtocolError(`ROTATE_EVENT post-header is too short: ${postHeaderLength}`);
    }
    const position = reader.readBigUInt64LE();
    if (postHeaderLength > 8) {
      reader.readBytes(postHeaderLength - 8);
    }
    const fileName = reader.readRemaining().toString('utf8');
    if (fileName.includes('\0')) {
      throw new MySqlProtocolError('ROTATE_EVENT filename contains a zero byte');
    }
    return Object.freeze({ position, fileName });
  }

  private decodeTableMap(payload: Buffer, type: number): MySqlBinlogTableMapEvent {
    const reader = new BufferReader(payload);
    const postHeaderLength = this.getPostHeaderLength(type, 8);
    if (postHeaderLength < 8) {
      throw new MySqlProtocolError(`TABLE_MAP_EVENT post-header is too short: ${postHeaderLength}`);
    }
    const tableId = readUInt48LE(reader);
    const flags = reader.readUInt16LE();
    if (postHeaderLength > 8) {
      reader.readBytes(postHeaderLength - 8);
    }
    const schemaLength = reader.readUInt8();
    const schema = reader.readBytes(schemaLength).toString('utf8');
    if (reader.readUInt8() !== 0) {
      throw new MySqlProtocolError('TABLE_MAP_EVENT schema name is missing its terminator');
    }
    const tableLength = reader.readUInt8();
    const table = reader.readBytes(tableLength).toString('utf8');
    if (reader.readUInt8() !== 0) {
      throw new MySqlProtocolError('TABLE_MAP_EVENT table name is missing its terminator');
    }
    const columnCount = reader.readLengthEncodedNumber(0xffff);
    if (columnCount === null) {
      throw new MySqlProtocolError('TABLE_MAP_EVENT column count cannot be NULL');
    }
    const columnTypes = Buffer.from(reader.readBytes(columnCount));
    const metadataLength = reader.readLengthEncodedNumber(0xffff_ffff);
    if (metadataLength === null) {
      throw new MySqlProtocolError('TABLE_MAP_EVENT metadata length cannot be NULL');
    }
    const columnMetadata = Buffer.from(reader.readBytes(metadataLength));
    const nullableColumns = Buffer.from(reader.readBytes(Math.ceil(columnCount / 8)));
    const optionalMetadata = Buffer.from(reader.readRemaining());
    return Object.freeze({ tableId, flags, schema, table, columnTypes, columnMetadata, nullableColumns, optionalMetadata });
  }

  private decodeRows(payload: Buffer, type: number): MySqlBinlogRowsEvent {
    const reader = new BufferReader(payload);
    const isV2 = type === MySqlBinlogEventType.WriteRowsV2 ||
      type === MySqlBinlogEventType.UpdateRowsV2 ||
      type === MySqlBinlogEventType.DeleteRowsV2 ||
      type === MySqlBinlogEventType.PartialUpdateRows;
    const isUpdate = type === MySqlBinlogEventType.UpdateRowsV1 ||
      type === MySqlBinlogEventType.UpdateRowsV2 ||
      type === MySqlBinlogEventType.PartialUpdateRows;
    const tableId = readUInt48LE(reader);
    const flags = reader.readUInt16LE();
    let extraData = Buffer.alloc(0);
    if (isV2) {
      const extraDataLength = reader.readUInt16LE();
      if (extraDataLength < 2) {
        throw new MySqlProtocolError('Rows event extra data length is smaller than its length field');
      }
      extraData = Buffer.from(reader.readBytes(extraDataLength - 2));
    }
    const columnCount = reader.readLengthEncodedNumber(0xffff);
    if (columnCount === null || columnCount === 0) {
      throw new MySqlProtocolError('Rows event has an invalid column count');
    }
    const tableMap = this.tableMaps.get(tableId);
    if (tableMap !== undefined && columnCount !== tableMap.columnTypes.length) {
      throw new MySqlProtocolError(
        `Rows event column count ${columnCount} does not match TABLE_MAP column count ${tableMap.columnTypes.length}`,
      );
    }
    const bitmapLength = Math.ceil(columnCount / 8);
    const columnsPresentBefore = Buffer.from(reader.readBytes(bitmapLength));
    const columnsPresentAfter = isUpdate ? Buffer.from(reader.readBytes(bitmapLength)) : undefined;
    const rowData = Buffer.from(reader.readRemaining());
    return Object.freeze({
      tableId,
      flags,
      extraData,
      columnCount,
      columnsPresentBefore,
      ...(columnsPresentAfter === undefined ? {} : { columnsPresentAfter }),
      rowData,
      ...(tableMap === undefined ? {} : { tableMap: copyTableMap(tableMap) }),
    });
  }

  private getPostHeaderLength(type: number, fallback: number): number {
    return this.eventHeaderLengths[type - 1] ?? fallback;
  }
}

function readQueryCharacterSets(statusVariables: Buffer): {
  readonly characterSet: number | undefined;
  readonly databaseCharacterSet: number | undefined;
} {
  const reader = new BufferReader(statusVariables);
  let characterSet: number | undefined;
  let databaseCharacterSet: number | undefined;
  while (reader.remaining > 0) {
    const code = reader.readUInt8();
    switch (code) {
      case 0:
        reader.readBytes(4);
        break;
      case 1:
        reader.readBytes(8);
        break;
      case 2: {
        const length = reader.readUInt8();
        reader.readBytes(length);
        if (reader.readUInt8() !== 0) {
          throw new MySqlProtocolError('QUERY_EVENT catalog status variable is missing its terminator');
        }
        break;
      }
      case 3:
        reader.readBytes(4);
        break;
      case 4: {
        const value = reader.readUInt16LE();
        characterSet ??= value;
        reader.readBytes(4);
        break;
      }
      case 5:
      case 6:
        reader.readBytes(reader.readUInt8());
        break;
      case 7:
        reader.readBytes(2);
        break;
      case 8: {
        const value = reader.readUInt16LE();
        databaseCharacterSet ??= value;
        break;
      }
      case 9:
        reader.readBytes(8);
        break;
      case 10:
        reader.readBytes(4);
        break;
      case 11:
        reader.readBytes(reader.readUInt8());
        reader.readBytes(reader.readUInt8());
        break;
      case 12: {
        const databaseCount = reader.readUInt8();
        if (databaseCount > 16) {
          return { characterSet, databaseCharacterSet };
        }
        for (let index = 0; index < databaseCount; index += 1) {
          reader.readNullTerminatedBytes();
        }
        break;
      }
      case 13:
        reader.readBytes(3);
        break;
      case 14:
        reader.readBytes(7);
        break;
      case 15:
        reader.readBytes(14);
        break;
      case 16:
        reader.readBytes(1);
        break;
      case 17:
        reader.readBytes(8);
        break;
      case 18:
        reader.readBytes(2);
        break;
      case 19:
      case 20:
        reader.readBytes(1);
        break;
      case 21:
        reader.readBytes(1);
        break;
      default:
        return { characterSet, databaseCharacterSet };
    }
  }
  return { characterSet, databaseCharacterSet };
}

function decodeBinlogText(bytes: Buffer, characterSet: number, field: string): string {
  try {
    return decodeMySqlBinlogQuery(bytes, characterSet);
  } catch (cause) {
    if (cause instanceof MySqlProtocolError) {
      throw cause;
    }
    if (cause instanceof RangeError) {
      throw new MySqlProtocolError(`${field} uses unsupported character set collation ID ${characterSet}`, { cause });
    }
    throw new MySqlProtocolError(`${field} could not be decoded with collation ID ${characterSet}`, { cause });
  }
}

function decodeGtid(payload: Buffer, anonymous = false): MySqlBinlogGtidEvent {
  const reader = new BufferReader(payload);
  const flags = reader.readUInt8();
  const sid = bytesToUuid(reader.readBytes(16));
  const gno = reader.readBigUInt64LE();
  if ((!anonymous && gno === 0n) || gno > maximumGno) {
    throw new MySqlProtocolError('GTID event contains an out-of-range sequence number');
  }
  return Object.freeze({ flags, sid, gno, data: Buffer.from(reader.readRemaining()) });
}

function decodeTaggedGtid(payload: Buffer): MySqlBinlogGtidEvent {
  const reader = new BufferReader(payload);
  const serializationVersion = readMysqlBinaryVarintNumber(reader, 'GTID_TAGGED_LOG_EVENT serialization version');
  if (serializationVersion !== 1) {
    throw new MySqlProtocolError(`Unsupported GTID_TAGGED_LOG_EVENT serialization version ${serializationVersion}`);
  }
  const fieldsLength = readMysqlBinaryVarintNumber(reader, 'GTID_TAGGED_LOG_EVENT fields length');
  const lastNonIgnorableFieldId = readMysqlBinaryVarint(reader, 'GTID_TAGGED_LOG_EVENT last non-ignorable field ID');
  if (lastNonIgnorableFieldId !== 0n) {
    throw new MySqlProtocolError(
      `GTID_TAGGED_LOG_EVENT contains unsupported non-ignorable field ID ${lastNonIgnorableFieldId}`,
    );
  }
  const fields = new BufferReader(reader.readBytes(fieldsLength));
  reader.assertDone();

  const flagsFieldId = readMysqlBinaryVarintNumber(fields, 'GTID_TAGGED_LOG_EVENT flags field ID');
  if (flagsFieldId !== 0) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT is missing its flags field');
  }
  const flags = readMysqlBinaryVarintNumber(fields, 'GTID_TAGGED_LOG_EVENT flags');
  if (flags > 0xff) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT flags exceed one byte');
  }

  const sidFieldId = readMysqlBinaryVarintNumber(fields, 'GTID_TAGGED_LOG_EVENT SID field ID');
  if (sidFieldId !== 1) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT is missing its SID field');
  }
  const sidBytes = Buffer.allocUnsafe(16);
  for (let index = 0; index < sidBytes.length; index += 1) {
    const byte = readMysqlBinaryVarintNumber(fields, 'GTID_TAGGED_LOG_EVENT SID byte');
    if (byte > 0xff) {
      throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT SID byte exceeds one byte');
    }
    sidBytes[index] = byte;
  }
  const sid = bytesToUuid(sidBytes);

  const gnoFieldId = readMysqlBinaryVarintNumber(fields, 'GTID_TAGGED_LOG_EVENT sequence field ID');
  if (gnoFieldId !== 2) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT is missing its sequence field');
  }
  const gno = readMysqlBinarySignedVarint(fields, 'GTID_TAGGED_LOG_EVENT sequence number');
  if (gno <= 0n || gno > maximumGno) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT contains an out-of-range sequence number');
  }
  const tagFieldId = readMysqlBinaryVarintNumber(fields, 'GTID_TAGGED_LOG_EVENT tag field ID');
  if (tagFieldId !== 3) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT is missing its tag field');
  }
  const tagLength = readMysqlBinaryVarintNumber(fields, 'GTID_TAGGED_LOG_EVENT tag length');
  if (tagLength > 32) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT tag exceeds 32 bytes');
  }
  const tagBytes = fields.readBytes(tagLength);
  if (tagBytes.some((byte) => byte > 0x7f)) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT tag is not ASCII');
  }
  const rawTag = tagBytes.toString('ascii');
  const tag = rawTag.length === 0 ? undefined : rawTag.toLowerCase();
  if (tag !== undefined && !/^[a-z_][a-z0-9_]{0,31}$/.test(tag)) {
    throw new MySqlProtocolError('GTID_TAGGED_LOG_EVENT contains an invalid tag');
  }
  return Object.freeze({ flags, sid, gno, ...(tag === undefined ? {} : { tag }), data: Buffer.from(fields.readRemaining()) });
}

function decodePreviousGtids(payload: Buffer): readonly MySqlGtidSetEntry[] {
  try {
    const reader = new BufferReader(payload);
    const sourceCountBig = reader.readBigUInt64LE();
    if (sourceCountBig > BigInt(Math.floor(reader.remaining / 24))) {
      throw new MySqlProtocolError('PREVIOUS_GTIDS_EVENT source count exceeds its length');
    }
    const entries: MySqlGtidSetEntry[] = [];
    for (let source = 0; source < Number(sourceCountBig); source += 1) {
      const sid = bytesToUuid(reader.readBytes(16));
      const intervalCountBig = reader.readBigUInt64LE();
      if (intervalCountBig > BigInt(Math.floor(reader.remaining / 16))) {
        throw new MySqlProtocolError('PREVIOUS_GTIDS_EVENT interval count exceeds its length');
      }
      const intervals: { start: bigint; end: bigint }[] = [];
      for (let interval = 0; interval < Number(intervalCountBig); interval += 1) {
        const start = reader.readBigUInt64LE();
        const end = reader.readBigUInt64LE();
        if (start === 0n || start > maximumGno || end <= start || end > maximumGnoExclusiveEnd) {
          throw new MySqlProtocolError('PREVIOUS_GTIDS_EVENT contains an invalid interval');
        }
        intervals.push(Object.freeze({ start, end }));
      }
      entries.push(Object.freeze({ sid, intervals: Object.freeze(intervals) }));
    }
    reader.assertDone();
    return Object.freeze(entries);
  } catch (legacyError) {
    try {
      return decodeGtidSet(payload);
    } catch {
      throw legacyError;
    }
  }
}

function decodeHeartbeatV1(
  payload: Buffer,
  logPosition: number,
  currentFileName?: string,
): MySqlBinlogHeartbeatEvent {
  if (payload.includes(0) || logPosition < 4) {
    throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT contains invalid coordinates');
  }
  const fileName = payload.length === 0 ? currentFileName : payload.toString('utf8');
  return Object.freeze({ ...(fileName === undefined ? {} : { fileName }), position: BigInt(logPosition) });
}

function decodeHeartbeatV2(payload: Buffer): MySqlBinlogHeartbeatEvent {
  const reader = new BufferReader(payload);
  let fileName: string | undefined;
  let position: bigint | undefined;
  let fieldCount = 0;
  let foundEndMark = false;

  while (reader.remaining > 0) {
    const fieldType = readBinlogLengthEncodedInteger(reader, 'HEARTBEAT_LOG_EVENT_V2 field type');
    if (fieldType === 0n) {
      foundEndMark = true;
      break;
    }
    fieldCount += 1;
    if (fieldCount > MAX_HEARTBEAT_FIELDS) {
      throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 contains too many fields');
    }

    const fieldLength = readBinlogLengthEncodedInteger(reader, 'HEARTBEAT_LOG_EVENT_V2 field length');
    if (fieldLength > BigInt(reader.remaining)) {
      throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 field exceeds its payload');
    }
    const fieldPayload = reader.readBytes(Number(fieldLength));

    if (fieldType === 1n) {
      if (fileName !== undefined) {
        throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 contains a duplicate filename field');
      }
      if (fieldPayload.length === 0 || fieldPayload.includes(0)) {
        throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 contains an invalid binlog filename');
      }
      fileName = fieldPayload.toString('utf8');
    } else if (fieldType === 2n) {
      if (position !== undefined) {
        throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 contains a duplicate position field');
      }
      const positionReader = new BufferReader(fieldPayload);
      const decodedPosition = readBinlogLengthEncodedInteger(positionReader, 'HEARTBEAT_LOG_EVENT_V2 position');
      positionReader.assertDone();
      if (decodedPosition < 4n) {
        throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 contains an invalid binlog position');
      }
      position = decodedPosition;
    }
  }

  if (!foundEndMark) {
    throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 is missing its end marker');
  }
  reader.assertDone();
  if (fileName === undefined || position === undefined) {
    throw new MySqlProtocolError('HEARTBEAT_LOG_EVENT_V2 is missing its filename or position');
  }
  return Object.freeze({ fileName, position });
}

function detectFormatDescriptionTrailer(
  eventBytes: Buffer,
): { readonly algorithm: MySqlBinlogFormatDescription['checksumAlgorithm']; readonly length: number } {
  const minimumLength = BINLOG_MINIMAL_HEADER_LENGTH + FORMAT_DESCRIPTION_FIXED_PAYLOAD_LENGTH;
  if (eventBytes.length < minimumLength) {
    throw new MySqlProtocolError('FORMAT_DESCRIPTION_EVENT is shorter than its fixed payload');
  }

  const commonHeaderLengthOffset = BINLOG_MINIMAL_HEADER_LENGTH + FORMAT_DESCRIPTION_FIXED_PAYLOAD_LENGTH - 1;
  const commonHeaderLength = eventBytes[commonHeaderLengthOffset];
  if (commonHeaderLength === undefined || commonHeaderLength < BINLOG_MINIMAL_HEADER_LENGTH) {
    throw new MySqlProtocolError('FORMAT_DESCRIPTION_EVENT has an invalid common header length');
  }
  const serverVersionOffset = BINLOG_MINIMAL_HEADER_LENGTH + 2;
  const serverVersionEnd = serverVersionOffset + 50;
  if (eventBytes.length < serverVersionEnd) {
    throw new MySqlProtocolError('FORMAT_DESCRIPTION_EVENT is shorter than its server version field');
  }
  const serverVersion = eventBytes.subarray(serverVersionOffset, serverVersionEnd)
    .toString('ascii')
    .replace(/\0.*$/s, '');
  const version = parseBinlogServerVersion(serverVersion);
  const checksumVersion = serverVersion.includes('MariaDB') || serverVersion.includes('-maria-')
    ? [5, 3, 0]
    : [5, 6, 1];
  if (version === undefined || compareVersions(version, checksumVersion) < 0) {
    return { algorithm: 'unknown', length: 0 };
  }

  if (eventBytes.length < minimumLength + BINLOG_CHECKSUM_TRAILER_LENGTH) {
    throw new MySqlProtocolError('Checksum-aware FORMAT_DESCRIPTION_EVENT is shorter than its checksum trailer');
  }
  const algorithm = eventBytes[eventBytes.length - BINLOG_CHECKSUM_TRAILER_LENGTH];
  if (algorithm === 0) {
    return { algorithm: 'off', length: BINLOG_CHECKSUM_TRAILER_LENGTH };
  }
  if (algorithm === 1) {
    return { algorithm: 'crc32', length: BINLOG_CHECKSUM_TRAILER_LENGTH };
  }
  if (algorithm !== undefined && algorithm >= 2 && algorithm <= 127) {
    throw new MySqlProtocolError(`Unsupported binlog checksum algorithm ${algorithm}`);
  }
  throw new MySqlProtocolError(`Invalid binlog checksum algorithm ${algorithm ?? 'missing'}`);
}

function parseBinlogServerVersion(value: string): readonly [number, number, number] | undefined {
  const match = /^(\d+)\.(\d+)(?:\.(\d+))?/.exec(value);
  if (match === null) {
    return undefined;
  }
  const major = Number(match[1]);
  const minor = Number(match[2]);
  const patch = Number(match[3] ?? 0);
  if ([major, minor, patch].some((part) => !Number.isSafeInteger(part) || part < 0 || part >= 256)) {
    return undefined;
  }
  return [major, minor, patch];
}

function compareVersions(left: readonly number[], right: readonly number[]): number {
  for (let index = 0; index < Math.max(left.length, right.length); index += 1) {
    const difference = (left[index] ?? 0) - (right[index] ?? 0);
    if (difference !== 0) {
      return difference;
    }
  }
  return 0;
}

function readBinlogLengthEncodedInteger(reader: BufferReader, field: string): bigint {
  const value = reader.readLengthEncodedInteger();
  if (value === null) {
    throw new MySqlProtocolError(field + ' cannot be NULL');
  }
  return value;
}

function readUInt48LE(reader: BufferReader): bigint {
  const bytes = reader.readBytes(6);
  let value = 0n;
  for (let index = 0; index < bytes.length; index += 1) {
    value |= BigInt(bytes[index] ?? 0) << BigInt(index * 8);
  }
  return value;
}

function bytesToUuid(bytes: Buffer): string {
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function copyTableMap(tableMap: MySqlBinlogTableMapEvent): MySqlBinlogTableMapEvent {
  return Object.freeze({
    tableId: tableMap.tableId,
    flags: tableMap.flags,
    schema: tableMap.schema,
    table: tableMap.table,
    columnTypes: Buffer.from(tableMap.columnTypes),
    columnMetadata: Buffer.from(tableMap.columnMetadata),
    nullableColumns: Buffer.from(tableMap.nullableColumns),
    optionalMetadata: Buffer.from(tableMap.optionalMetadata),
  });
}

function getEventTypeName(type: number): string {
  return (MySqlBinlogEventType[type] as string | undefined) ?? `UNKNOWN_${type}`;
}

function crc32(bytes: Buffer): number {
  return zlibCrc32(bytes);
}
