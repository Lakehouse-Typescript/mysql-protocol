import { MySqlError, MySqlProtocolError } from '../errors.js';
import { BufferReader, BufferWriter } from './codec.js';
import { formatFloat, formatZeroFill, toWireFloat } from './numeric.js';
import { hasCapability, MySqlCapability } from './capabilities.js';
import {
  decodeMySqlString,
  decodeMySqlStringLossy,
  encodeMySqlString,
  encodeMySqlStringLossy,
  getMySqlBinaryCollationId,
  getMySqlCharacterEncoding,
  MYSQL_BINARY_COLLATION_ID,
  toSessionJson,
} from './charset.js';

export enum MySqlCommand {
  Sleep = 0x00,
  Quit = 0x01,
  InitDb = 0x02,
  Query = 0x03,
  FieldList = 0x04,
  CreateDb = 0x05,
  DropDb = 0x06,
  /** @deprecated MySQL removed COM_REFRESH and reserves this command value. */
  Refresh = 0x07,
  Unused2 = 0x07,
  /** @deprecated MySQL removed COM_SHUTDOWN and reserves this command value. */
  Shutdown = 0x08,
  Unused1 = 0x08,
  Statistics = 0x09,
  /** @deprecated MySQL removed COM_PROCESS_INFO and reserves this command value. */
  ProcessInfo = 0x0a,
  Unused4 = 0x0a,
  Connect = 0x0b,
  /** @deprecated MySQL removed COM_PROCESS_KILL and reserves this command value. */
  ProcessKill = 0x0c,
  Unused5 = 0x0c,
  Debug = 0x0d,
  Ping = 0x0e,
  Time = 0x0f,
  DelayedInsert = 0x10,
  ChangeUser = 0x11,
  BinlogDump = 0x12,
  TableDump = 0x13,
  ConnectOut = 0x14,
  RegisterSlave = 0x15,
  StmtPrepare = 0x16,
  StmtExecute = 0x17,
  StmtSendLongData = 0x18,
  StmtClose = 0x19,
  StmtReset = 0x1a,
  SetOption = 0x1b,
  StmtFetch = 0x1c,
  Daemon = 0x1d,
  BinlogDumpGtid = 0x1e,
  ResetConnection = 0x1f,
  Clone = 0x20,
  SubscribeGroupReplicationStream = 0x21,
  End = 0x22,
}

export enum MySqlResultsetMetadata {
  None = 0,
  Full = 1,
}

export enum MySqlSetOption {
  MultiStatementsOn = 0,
  MultiStatementsOff = 1,
}

export enum MySqlColumnType {
  Decimal = 0x00,
  Tiny = 0x01,
  Short = 0x02,
  Long = 0x03,
  Float = 0x04,
  Double = 0x05,
  Null = 0x06,
  Timestamp = 0x07,
  LongLong = 0x08,
  Int24 = 0x09,
  Date = 0x0a,
  Time = 0x0b,
  DateTime = 0x0c,
  Year = 0x0d,
  NewDate = 0x0e,
  VarChar = 0x0f,
  Bit = 0x10,
  Timestamp2 = 0x11,
  DateTime2 = 0x12,
  Time2 = 0x13,
  TypedArray = 0x14,
  Vector = 0xf2,
  Json = 0xf5,
  NewDecimal = 0xf6,
  Enum = 0xf7,
  Set = 0xf8,
  TinyBlob = 0xf9,
  MediumBlob = 0xfa,
  LongBlob = 0xfb,
  Blob = 0xfc,
  VarString = 0xfd,
  String = 0xfe,
  Geometry = 0xff,
}

export enum MySqlColumnFlag {
  NotNull = 0x0001,
  PrimaryKey = 0x0002,
  UniqueKey = 0x0004,
  MultipleKey = 0x0008,
  Blob = 0x0010,
  Unsigned = 0x0020,
  ZeroFill = 0x0040,
  Binary = 0x0080,
  Enum = 0x0100,
  AutoIncrement = 0x0200,
  Timestamp = 0x0400,
  Set = 0x0800,
  NoDefaultValue = 0x1000,
  OnUpdateNow = 0x2000,
  Numeric = 0x8000,
}

export enum MySqlServerStatus {
  InTransaction = 0x0001,
  AutoCommit = 0x0002,
  MoreResultsExists = 0x0008,
  NoGoodIndexUsed = 0x0010,
  NoIndexUsed = 0x0020,
  CursorExists = 0x0040,
  LastRowSent = 0x0080,
  DbDropped = 0x0100,
  NoBackslashEscapes = 0x0200,
  MetadataChanged = 0x0400,
  QueryWasSlow = 0x0800,
  PsOutParams = 0x1000,
  InTransactionReadonly = 0x2000,
  SessionStateChanged = 0x4000,
}

export enum MySqlCursorType {
  NoCursor = 0,
  ReadOnly = 1,
}

export interface ServerHandshake {
  readonly protocolVersion: number;
  readonly serverVersion: string;
  readonly connectionId: number;
  readonly authPluginData: Buffer;
  readonly capabilities: number;
  readonly characterSet: number;
  readonly statusFlags: number;
  readonly authPluginName: string;
}

export interface HandshakeResponse {
  readonly capabilities: number;
  readonly maxPacketSize: number;
  readonly characterSet: number;
  readonly user: string;
  readonly authResponse: Buffer;
  readonly database?: string;
  readonly authPluginName?: string;
  readonly attributes: ReadonlyMap<string, string>;
  readonly zstdCompressionLevel?: number;
}

export interface HandshakeResponseOptions {
  readonly capabilities: number;
  readonly maxPacketSize?: number;
  readonly characterSet?: number;
  readonly user?: string;
  readonly authResponse?: Uint8Array;
  readonly database?: string;
  readonly authPluginName?: string;
  readonly attributes?: Readonly<Record<string, string>>;
  readonly zstdCompressionLevel?: number;
}

export interface ChangeUserRequest {
  readonly user: string;
  readonly authResponse: Buffer;
  readonly database: string;
  readonly characterSet: number;
  readonly authPluginName: string;
  readonly attributes: ReadonlyMap<string, string>;
}

export interface ChangeUserCommandOptions {
  readonly capabilities: number;
  readonly user: string;
  readonly authResponse: Uint8Array;
  readonly database: string;
  readonly characterSet: number;
  readonly authPluginName?: string;
  readonly attributes?: Readonly<Record<string, string>>;
}

export interface OkPacket {
  readonly affectedRows: bigint;
  readonly lastInsertId: bigint;
  readonly statusFlags: number;
  readonly warningCount: number;
  readonly info: string;
  readonly sessionState?: Buffer;
}

export interface ColumnDefinition {
  readonly catalog: string;
  readonly schema: string;
  readonly table: string;
  readonly originalTable: string;
  readonly name: string;
  readonly originalName: string;
  readonly characterSet: number;
  readonly columnLength: number;
  readonly type: MySqlColumnType;
  readonly flags: number;
  readonly decimals: number;
}

type OptionalFields<T> = { readonly [Key in keyof T]?: T[Key] | undefined };

export interface ColumnDefinitionOptions extends OptionalFields<Omit<ColumnDefinition, 'name'>> {
  readonly name: string;
}

export interface FieldListColumnDefinition extends ColumnDefinition {
  readonly defaultValue: Buffer | null;
}

export function decodeHandshake(payload: Buffer): ServerHandshake {
  const reader = new BufferReader(payload);
  const protocolVersion = reader.readUInt8();
  if (protocolVersion !== 10) {
    throw new MySqlProtocolError(`Unsupported MySQL handshake protocol version ${protocolVersion}`);
  }
  const serverVersion = reader.readNullTerminatedString();
  const connectionId = reader.readUInt32LE();
  const seedFirstPart = reader.readBytes(8);
  if (reader.readUInt8() !== 0) {
    throw new MySqlProtocolError('MySQL handshake scramble terminator is not zero');
  }
  const lowerCapabilities = reader.readUInt16LE();
  if (reader.remaining === 0) {
    return {
      protocolVersion,
      serverVersion,
      connectionId,
      authPluginData: seedFirstPart,
      capabilities: lowerCapabilities,
      characterSet: 0,
      statusFlags: 0,
      authPluginName: 'mysql_native_password',
    };
  }

  const characterSet = reader.readUInt8();
  const statusFlags = reader.readUInt16LE();
  const upperCapabilities = reader.readUInt16LE();
  const capabilities = (lowerCapabilities | (upperCapabilities << 16)) >>> 0;
  const authPluginDataLength = reader.readUInt8();
  reader.readBytes(10);

  let seedSecondPart: Buffer = Buffer.alloc(0);
  if (hasCapability(capabilities, MySqlCapability.SecureConnection)) {
    const desiredLength = Math.max(13, authPluginDataLength - 8);
    seedSecondPart = reader.readBytes(desiredLength);
    if (seedSecondPart.at(-1) !== 0) {
      throw new MySqlProtocolError('MySQL handshake second scramble part is not zero-terminated');
    }
  }
  const seedLength = authPluginDataLength > 0 ? Math.max(8, authPluginDataLength - 1) : 20;
  const seed = Buffer.concat([seedFirstPart, seedSecondPart]).subarray(0, seedLength);

  let authPluginName = 'mysql_native_password';
  if (hasCapability(capabilities, MySqlCapability.PluginAuth)) {
    authPluginName = reader.readNullTerminatedString();
  }
  reader.assertDone();
  return {
    protocolVersion,
    serverVersion,
    connectionId,
    authPluginData: seed,
    capabilities,
    characterSet,
    statusFlags,
    authPluginName,
  };
}

export interface ServerHandshakeOptions {
  readonly serverVersion: string;
  readonly connectionId: number;
  readonly authPluginData: Uint8Array;
  readonly capabilities: number;
  readonly characterSet?: number;
  readonly statusFlags?: number;
  readonly authPluginName?: string;
}

export function encodeHandshake(options: ServerHandshakeOptions): Buffer {
  if (options.authPluginData.byteLength < 20) {
    throw new RangeError('MySQL handshake authentication data must contain at least 20 bytes');
  }
  const capabilities = options.capabilities >>> 0;
  const characterSet = options.characterSet ?? 45;
  getMySqlCharacterEncoding(characterSet);
  const seed = Buffer.from(options.authPluginData).subarray(0, 20);
  const pluginAuth = hasCapability(capabilities, MySqlCapability.PluginAuth);
  const secureConnection = hasCapability(capabilities, MySqlCapability.SecureConnection);
  const writer = new BufferWriter()
    .writeUInt8(10)
    .writeNullTerminatedString(options.serverVersion)
    .writeUInt32LE(options.connectionId)
    .writeBytes(seed.subarray(0, 8))
    .writeUInt8(0)
    .writeUInt16LE(capabilities & 0xffff)
    .writeUInt8(characterSet)
    .writeUInt16LE(options.statusFlags ?? MySqlServerStatus.AutoCommit)
    .writeUInt16LE(capabilities >>> 16)
    .writeUInt8(pluginAuth ? 21 : 0)
    .writeBytes(Buffer.alloc(10));
  if (secureConnection) {
    writer.writeBytes(seed.subarray(8, 20)).writeUInt8(0);
  }
  if (pluginAuth) {
    writer.writeNullTerminatedString(options.authPluginName ?? 'caching_sha2_password');
  }
  return writer.toBuffer();
}

export function encodeSslRequest(
  capabilities: number,
  maxPacketSize = 0x0100_0000,
  characterSet = 45,
): Buffer {
  getMySqlCharacterEncoding(characterSet);
  const writer = new BufferWriter()
    .writeUInt32LE(capabilities >>> 0)
    .writeUInt32LE(maxPacketSize)
    .writeUInt8(characterSet)
    .writeBytes(Buffer.alloc(23));
  return writer.toBuffer();
}

export function encodeHandshakeResponse(options: HandshakeResponseOptions): Buffer {
  const capabilities = options.capabilities >>> 0;
  const characterSet = options.characterSet ?? 45;
  getMySqlCharacterEncoding(characterSet);
  const authResponse = Buffer.from(options.authResponse ?? Buffer.alloc(0));
  const writer = new BufferWriter()
    .writeUInt32LE(capabilities)
    .writeUInt32LE(options.maxPacketSize ?? 0x0100_0000)
    .writeUInt8(characterSet)
    .writeBytes(Buffer.alloc(23));
  writer.writeBytes(encodeNullTerminatedString(options.user ?? '', characterSet));

  if (hasCapability(capabilities, MySqlCapability.PluginAuthLenencClientData)) {
    writer.writeLengthEncodedBytes(authResponse);
  } else if (hasCapability(capabilities, MySqlCapability.SecureConnection)) {
    if (authResponse.length > 0xff) {
      throw new RangeError('Authentication response exceeds the one-byte length limit');
    }
    writer.writeUInt8(authResponse.length).writeBytes(authResponse);
  } else {
    if (authResponse.includes(0)) {
      throw new TypeError('Authentication response cannot contain a zero byte without secure connection support');
    }
    writer.writeBytes(authResponse).writeUInt8(0);
  }

  if (hasCapability(capabilities, MySqlCapability.ConnectWithDb)) {
    writer.writeBytes(encodeNullTerminatedString(options.database ?? '', characterSet));
  }
  if (hasCapability(capabilities, MySqlCapability.PluginAuth)) {
    writer.writeNullTerminatedString(options.authPluginName ?? 'caching_sha2_password');
  }
  if (hasCapability(capabilities, MySqlCapability.ConnectAttrs)) {
    const attributes = new BufferWriter();
    for (const [name, value] of Object.entries(options.attributes ?? {})) {
      attributes.writeLengthEncodedBytes(encodeMySqlString(name, characterSet))
        .writeLengthEncodedBytes(encodeMySqlString(value, characterSet));
    }
    writer.writeLengthEncodedBytes(attributes.toBuffer());
  }
  if (hasCapability(capabilities, MySqlCapability.ZstdCompressionAlgorithm)) {
    const zstdCompressionLevel = options.zstdCompressionLevel ?? 3;
    if (!Number.isInteger(zstdCompressionLevel) || zstdCompressionLevel < 1 || zstdCompressionLevel > 22) {
      throw new RangeError('zstdCompressionLevel must be between 1 and 22');
    }
    writer.writeUInt8(zstdCompressionLevel);
  }
  return writer.toBuffer();
}

export function decodeHandshakeResponse(payload: Buffer): HandshakeResponse {
  const reader = new BufferReader(payload);
  const capabilities = reader.readUInt32LE();
  const maxPacketSize = reader.readUInt32LE();
  const characterSet = reader.readUInt8();
  getMySqlCharacterEncoding(characterSet);
  if (reader.readBytes(23).some((byte) => byte !== 0)) {
    throw new MySqlProtocolError('MySQL handshake response filler bytes are not zero');
  }
  const user = decodeMySqlString(reader.readNullTerminatedBytes(), characterSet);

  let authResponse: Buffer;
  if (hasCapability(capabilities, MySqlCapability.PluginAuthLenencClientData)) {
    const response = reader.readLengthEncodedBytes(reader.remaining);
    if (response === null) {
      throw new MySqlProtocolError('Handshake authentication response cannot be NULL');
    }
    authResponse = response;
  } else if (hasCapability(capabilities, MySqlCapability.SecureConnection)) {
    authResponse = reader.readBytes(reader.readUInt8());
  } else {
    authResponse = reader.readNullTerminatedBytes();
  }

  const database = hasCapability(capabilities, MySqlCapability.ConnectWithDb)
    ? decodeMySqlString(reader.readNullTerminatedBytes(), characterSet)
    : undefined;
  const authPluginName = hasCapability(capabilities, MySqlCapability.PluginAuth)
    ? reader.readNullTerminatedString()
    : undefined;
  const attributes = new Map<string, string>();
  const hasZstdCompression = hasCapability(capabilities, MySqlCapability.ZstdCompressionAlgorithm);
  if (hasCapability(capabilities, MySqlCapability.ConnectAttrs)) {
    const attributeLength = reader.readLengthEncodedNumber();
    if (attributeLength === null) {
      throw new MySqlProtocolError('Connection attribute block cannot be NULL');
    }
    const maximumAttributeLength = reader.remaining - (hasZstdCompression ? 1 : 0);
    if (attributeLength > maximumAttributeLength) {
      throw new MySqlProtocolError('Connection attribute block exceeds the handshake response');
    }
    const attributeBytes = reader.readBytes(attributeLength);
    const attributeReader = new BufferReader(attributeBytes);
    while (attributeReader.remaining > 0) {
      const nameBytes = attributeReader.readLengthEncodedBytes(attributeReader.remaining);
      const valueBytes = attributeReader.readLengthEncodedBytes(attributeReader.remaining);
      const name = nameBytes === null ? null : decodeMySqlString(nameBytes, characterSet);
      const value = valueBytes === null ? null : decodeMySqlString(valueBytes, characterSet);
      if (name === null || value === null) {
        throw new MySqlProtocolError('Connection attributes cannot be NULL');
      }
      attributes.set(name, value);
    }
  }
  const zstdCompressionLevel = hasZstdCompression ? reader.readUInt8() : undefined;
  if (zstdCompressionLevel !== undefined && (zstdCompressionLevel < 1 || zstdCompressionLevel > 22)) {
    throw new MySqlProtocolError('zstd compression level must be between 1 and 22');
  }
  reader.assertDone();
  return {
    capabilities,
    maxPacketSize,
    characterSet,
    user,
    authResponse,
    ...(database === undefined ? {} : { database }),
    ...(authPluginName === undefined ? {} : { authPluginName }),
    attributes,
    ...(zstdCompressionLevel === undefined ? {} : { zstdCompressionLevel }),
  };
}

export function encodeChangeUserCommand(options: ChangeUserCommandOptions): Buffer {
  const capabilities = options.capabilities >>> 0;
  const characterSet = options.characterSet;
  getMySqlCharacterEncoding(characterSet);
  const authResponse = Buffer.from(options.authResponse);
  const writer = new BufferWriter()
    .writeUInt8(MySqlCommand.ChangeUser)
    .writeBytes(encodeNullTerminatedString(options.user, characterSet));

  if (hasCapability(capabilities, MySqlCapability.SecureConnection)) {
    if (authResponse.length > 0xff) {
      throw new RangeError('Authentication response exceeds the one-byte length limit');
    }
    writer.writeUInt8(authResponse.length).writeBytes(authResponse);
  } else {
    if (authResponse.includes(0)) {
      throw new TypeError('Authentication response cannot contain a zero byte without secure connection support');
    }
    writer.writeBytes(authResponse).writeUInt8(0);
  }

  writer.writeBytes(encodeNullTerminatedString(options.database, characterSet));
  if (hasCapability(capabilities, MySqlCapability.Protocol41)) {
    writer.writeUInt16LE(characterSet);
  }
  if (hasCapability(capabilities, MySqlCapability.PluginAuth)) {
    writer.writeNullTerminatedString(options.authPluginName ?? 'caching_sha2_password');
  }
  if (hasCapability(capabilities, MySqlCapability.ConnectAttrs)) {
    const attributes = new BufferWriter();
    for (const [name, value] of Object.entries(options.attributes ?? {})) {
      attributes.writeLengthEncodedBytes(encodeMySqlString(name, characterSet))
        .writeLengthEncodedBytes(encodeMySqlString(value, characterSet));
    }
    writer.writeLengthEncodedBytes(attributes.toBuffer());
  }
  return writer.toBuffer();
}

export function decodeChangeUserCommand(
  payload: Buffer,
  capabilities: number,
  currentCharacterSet: number,
): ChangeUserRequest {
  const reader = new BufferReader(payload);
  const command = reader.readUInt8();
  if (command !== MySqlCommand.ChangeUser) {
    throw new MySqlProtocolError('Packet is not a COM_CHANGE_USER command');
  }
  const userBytes = reader.readNullTerminatedBytes();
  const authResponse = hasCapability(capabilities, MySqlCapability.SecureConnection)
    ? reader.readBytes(reader.readUInt8())
    : reader.readNullTerminatedBytes();
  const databaseBytes = reader.readNullTerminatedBytes();
  let characterSet = currentCharacterSet;
  let authPluginName = 'mysql_native_password';
  const attributes = new Map<string, string>();

  if (reader.remaining > 0) {
    if (hasCapability(capabilities, MySqlCapability.Protocol41)) {
      characterSet = reader.readUInt16LE();
      getMySqlCharacterEncoding(characterSet);
    }
    if (hasCapability(capabilities, MySqlCapability.PluginAuth)) {
      authPluginName = reader.readNullTerminatedString();
    }
    if (hasCapability(capabilities, MySqlCapability.ConnectAttrs)) {
      const attributeLength = reader.readLengthEncodedNumber();
      if (attributeLength === null) {
        throw new MySqlProtocolError('Connection attribute block cannot be NULL');
      }
      const attributeReader = new BufferReader(reader.readBytes(attributeLength));
      while (attributeReader.remaining > 0) {
        const nameBytes = attributeReader.readLengthEncodedBytes(attributeReader.remaining);
        const valueBytes = attributeReader.readLengthEncodedBytes(attributeReader.remaining);
        const name = nameBytes === null ? null : decodeMySqlString(nameBytes, characterSet);
        const value = valueBytes === null ? null : decodeMySqlString(valueBytes, characterSet);
        if (name === null || value === null) {
          throw new MySqlProtocolError('Connection attributes cannot be NULL');
        }
        attributes.set(name, value);
      }
    }
  }
  reader.assertDone();
  return {
    user: decodeMySqlString(userBytes, characterSet),
    authResponse,
    database: decodeMySqlString(databaseBytes, characterSet),
    characterSet,
    authPluginName,
    attributes,
  };
}

export function encodeOkPacket(
  packet: Partial<OkPacket> = {},
  capabilities = 0,
  marker: 0x00 | 0xfe = 0x00,
  characterSet = 45,
): Buffer {
  const tracksSessionState = hasCapability(capabilities, MySqlCapability.SessionTrack);
  if (tracksSessionState && !hasCapability(capabilities, MySqlCapability.Protocol41)) {
    throw new MySqlProtocolError('CLIENT_SESSION_TRACK requires CLIENT_PROTOCOL_41');
  }
  if (packet.sessionState !== undefined && !tracksSessionState) {
    throw new MySqlProtocolError('Cannot encode session state without CLIENT_SESSION_TRACK');
  }
  let statusFlags = packet.statusFlags ?? MySqlServerStatus.AutoCommit;
  if (tracksSessionState && packet.sessionState !== undefined) {
    statusFlags |= MySqlServerStatus.SessionStateChanged;
  }
  const writer = new BufferWriter()
    .writeUInt8(marker)
    .writeLengthEncodedInteger(packet.affectedRows ?? 0n)
    .writeLengthEncodedInteger(packet.lastInsertId ?? 0n);
  if (hasCapability(capabilities, MySqlCapability.Protocol41)) {
    writer.writeUInt16LE(statusFlags)
      .writeUInt16LE(packet.warningCount ?? 0);
  } else if (hasCapability(capabilities, MySqlCapability.Transactions)) {
    writer.writeUInt16LE(statusFlags);
  }
  const info = encodeMySqlStringLossy(packet.info ?? '', characterSet);
  const sessionStateChanged = tracksSessionState && (statusFlags & MySqlServerStatus.SessionStateChanged) !== 0;
  // MySQL sends the length of the text to every client, although its manual describes text up to the end of the packet.
  if (tracksSessionState || info.length > 0) {
    writer.writeLengthEncodedBytes(info);
  }
  if (sessionStateChanged) {
    writer.writeLengthEncodedBytes(packet.sessionState ?? Buffer.alloc(0));
  }
  return writer.toBuffer();
}

export function decodeOkPacket(payload: Buffer, capabilities = 0, characterSet = 45): OkPacket {
  const tracksSessionState = hasCapability(capabilities, MySqlCapability.SessionTrack);
  if (tracksSessionState && !hasCapability(capabilities, MySqlCapability.Protocol41)) {
    throw new MySqlProtocolError('CLIENT_SESSION_TRACK requires CLIENT_PROTOCOL_41');
  }
  const reader = new BufferReader(payload);
  const marker = reader.readUInt8();
  if (marker !== 0x00 && marker !== 0xfe) {
    throw new MySqlProtocolError('Packet is not an OK packet');
  }
  const affectedRows = reader.readLengthEncodedInteger();
  const lastInsertId = reader.readLengthEncodedInteger();
  if (affectedRows === null || lastInsertId === null) {
    throw new MySqlProtocolError('OK packet counters cannot be NULL');
  }
  let statusFlags = 0;
  let warningCount = 0;
  if (hasCapability(capabilities, MySqlCapability.Protocol41)) {
    statusFlags = reader.readUInt16LE();
    warningCount = reader.readUInt16LE();
  } else if (hasCapability(capabilities, MySqlCapability.Transactions)) {
    statusFlags = reader.readUInt16LE();
  }
  let info = '';
  let sessionState: Buffer | undefined;
  if (tracksSessionState) {
    const sessionStateChanged = (statusFlags & MySqlServerStatus.SessionStateChanged) !== 0;
    if (sessionStateChanged || reader.remaining > 0) {
      const infoBytes = reader.readLengthEncodedBytes(reader.remaining);
      if (infoBytes === null) {
        throw new MySqlProtocolError('OK packet info cannot be NULL');
      }
      info = decodeMySqlStringLossy(infoBytes, characterSet);
    }
    if (sessionStateChanged) {
      const state = reader.readLengthEncodedBytes(reader.remaining);
      if (state === null) {
        throw new MySqlProtocolError('OK packet session state cannot be NULL');
      }
      sessionState = Buffer.from(state);
    }
  } else {
    info = decodeMySqlStringLossy(readOkInfo(reader.readRemaining()), characterSet);
  }
  reader.assertDone();
  return {
    affectedRows,
    lastInsertId,
    statusFlags,
    warningCount,
    info,
    ...(sessionState === undefined ? {} : { sessionState }),
  };
}

/** Servers put the length before the text, but the manual describes text up to the end of the packet: accept both. */
function readOkInfo(bytes: Buffer): Buffer {
  try {
    const reader = new BufferReader(bytes);
    const info = reader.readLengthEncodedBytes(reader.remaining);
    if (info !== null && reader.remaining === 0) return info;
  } catch {
    // Not a length, so the text starts at once.
  }
  return bytes;
}

export function encodeEofPacket(statusFlags: number, warningCount = 0): Buffer {
  return new BufferWriter().writeUInt8(0xfe).writeUInt16LE(warningCount).writeUInt16LE(statusFlags).toBuffer();
}

export function isEofPacket(payload: Buffer): boolean {
  return payload.length < 9 && payload[0] === 0xfe;
}

export function decodeEofPacket(payload: Buffer): { readonly statusFlags: number; readonly warningCount: number } {
  if (!isEofPacket(payload)) {
    throw new MySqlProtocolError('Packet is not an EOF packet');
  }
  const reader = new BufferReader(payload);
  reader.readUInt8();
  const warningCount = reader.readUInt16LE();
  const statusFlags = reader.remaining >= 2 ? reader.readUInt16LE() : 0;
  reader.assertDone();
  return { statusFlags, warningCount };
}

export function encodeErrorPacket(error: MySqlError, capabilities = 0, characterSet = 45): Buffer {
  const writer = new BufferWriter().writeUInt8(0xff).writeUInt16LE(error.errno);
  if (hasCapability(capabilities, MySqlCapability.Protocol41)) {
    const state = error.sqlState.padEnd(5, '0').slice(0, 5);
    writer.writeUInt8(0x23).writeBytes(Buffer.from(state, 'ascii'));
  }
  writer.writeBytes(encodeMySqlStringLossy(error.message, characterSet));
  return writer.toBuffer();
}

export function decodeErrorPacket(payload: Buffer, characterSet = 45, capabilities?: number): MySqlError {
  const reader = new BufferReader(payload);
  if (reader.readUInt8() !== 0xff) {
    throw new MySqlProtocolError('Packet is not an error packet');
  }
  const errno = reader.readUInt16LE();
  let sqlState = 'HY000';
  if (capabilities === undefined && reader.remaining >= 6 && payload[3] === 0x23) {
    reader.readUInt8();
    sqlState = reader.readBytes(5).toString('ascii');
  } else if (capabilities !== undefined && hasCapability(capabilities, MySqlCapability.Protocol41)) {
    if (reader.remaining < 6 || reader.readUInt8() !== 0x23) {
      throw new MySqlProtocolError('Error packet is missing its SQL state');
    }
    sqlState = reader.readBytes(5).toString('ascii');
  }
  return new MySqlError(decodeMySqlStringLossy(reader.readRemaining(), characterSet), {
    errno,
    sqlState,
    fatal: sqlState.startsWith('08'),
  });
}

const DEFAULT_COLUMN_LENGTH = 1024;
const FLOAT_NOT_FIXED = 31;

export function encodeColumnDefinition(column: ColumnDefinitionOptions, characterSet = 45): Buffer {
  const writer = new BufferWriter();
  const type = column.type ?? MySqlColumnType.VarString;
  const binaryType = type === MySqlColumnType.Bit ||
    type === MySqlColumnType.TinyBlob ||
    type === MySqlColumnType.MediumBlob ||
    type === MySqlColumnType.LongBlob ||
    type === MySqlColumnType.Blob ||
    type === MySqlColumnType.Geometry ||
    type === MySqlColumnType.Vector;
  const stringType = type === MySqlColumnType.VarChar ||
    type === MySqlColumnType.VarString ||
    type === MySqlColumnType.String ||
    type === MySqlColumnType.Enum ||
    type === MySqlColumnType.Set;
  const isBinaryAttribute = stringType && ((column.flags ?? 0) & MySqlColumnFlag.Binary) !== 0;
  const columnCharacterSet = column.characterSet ?? (
    type === MySqlColumnType.Json || binaryType
      ? MYSQL_BINARY_COLLATION_ID
      : isBinaryAttribute ? getMySqlBinaryCollationId(characterSet) : characterSet
  );
  writer.writeLengthEncodedBytes(encodeMySqlString(column.catalog ?? 'def', characterSet))
    .writeLengthEncodedBytes(encodeMySqlString(column.schema ?? '', characterSet))
    .writeLengthEncodedBytes(encodeMySqlString(column.table ?? '', characterSet))
    .writeLengthEncodedBytes(encodeMySqlString(column.originalTable ?? '', characterSet))
    .writeLengthEncodedBytes(encodeMySqlString(column.name, characterSet))
    .writeLengthEncodedBytes(encodeMySqlString(column.originalName ?? column.name, characterSet))
    .writeLengthEncodedInteger(0x0c)
    .writeUInt16LE(columnCharacterSet)
    .writeUInt32LE(column.columnLength ?? DEFAULT_COLUMN_LENGTH)
    .writeUInt8(column.type ?? MySqlColumnType.VarString)
    .writeUInt16LE(column.flags ?? 0)
    .writeUInt8(column.decimals ?? (type === MySqlColumnType.Float || type === MySqlColumnType.Double ? FLOAT_NOT_FIXED : 0))
    .writeUInt16LE(0);
  return writer.toBuffer();
}

export function decodeColumnDefinition(payload: Buffer, characterSet = 45): ColumnDefinition {
  const reader = new BufferReader(payload);
  const column = decodeColumnDefinitionFields(reader, characterSet);
  reader.readRemaining();
  return column;
}

export function encodeFieldListColumnDefinition(
  column: ColumnDefinitionOptions,
  defaultValue: string | Uint8Array | null = null,
  characterSet = 45,
): Buffer {
  let defaultBytes: Uint8Array | null;
  if (typeof defaultValue === 'string') {
    const isSessionText = column.characterSet === undefined || column.characterSet === MYSQL_BINARY_COLLATION_ID;
    defaultBytes = encodeMySqlString(
      isSessionText && column.type === MySqlColumnType.Json ? toSessionJson(defaultValue, characterSet) : defaultValue,
      isSessionText ? characterSet : column.characterSet,
    );
  } else {
    defaultBytes = defaultValue;
  }
  return new BufferWriter()
    .writeBytes(encodeColumnDefinition(column, characterSet))
    .writeLengthEncodedBytes(defaultBytes)
    .toBuffer();
}

export function decodeFieldListColumnDefinition(payload: Buffer, characterSet = 45): FieldListColumnDefinition {
  const reader = new BufferReader(payload);
  const column = decodeColumnDefinitionFields(reader, characterSet);
  const defaultValue = reader.readLengthEncodedBytes();
  reader.assertDone();
  return { ...column, defaultValue };
}

function decodeColumnDefinitionFields(reader: BufferReader, characterSet: number): ColumnDefinition {
  const catalog = readRequiredLengthEncodedString(reader, characterSet);
  const schema = readRequiredLengthEncodedString(reader, characterSet);
  const table = readRequiredLengthEncodedString(reader, characterSet);
  const originalTable = readRequiredLengthEncodedString(reader, characterSet);
  const name = readRequiredLengthEncodedString(reader, characterSet);
  const originalName = readRequiredLengthEncodedString(reader, characterSet);
  const fixedLength = reader.readLengthEncodedNumber(1024);
  if (fixedLength === null || fixedLength < 12) {
    throw new MySqlProtocolError('Column definition has an invalid fixed-field length');
  }
  const fixedFields = new BufferReader(reader.readBytes(fixedLength));
  const columnSet = fixedFields.readUInt16LE();
  const columnLength = fixedFields.readUInt32LE();
  const type = fixedFields.readUInt8() as MySqlColumnType;
  const flags = fixedFields.readUInt16LE();
  const decimals = fixedFields.readUInt8();
  fixedFields.readBytes(Math.min(2, fixedFields.remaining));
  return { catalog, schema, table, originalTable, name, originalName, characterSet: columnSet, columnLength, type, flags, decimals };
}

/** Prepares a value returned by a server handler for either row format. */
export function toWireValue(value: string | number | bigint | boolean | Date | Uint8Array | null): string | number | bigint | Date | Buffer | null {
  if (typeof value === 'boolean') return value ? 1 : 0;
  if (value instanceof Uint8Array) return Buffer.isBuffer(value) ? value : Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  return value;
}

type TextColumn = Pick<ColumnDefinitionOptions, 'characterSet' | 'type' | 'flags' | 'decimals' | 'columnLength'> &
  { readonly name?: string };

function formatTextNumber(input: number | bigint | boolean, column: TextColumn | undefined): string {
  const value = typeof input === 'boolean' ? Number(input) : input;
  if (column === undefined) {
    return String(value);
  }
  const { type, flags = 0 } = column;
  let text: string;
  switch (type) {
    case MySqlColumnType.Float:
    case MySqlColumnType.Double: {
      const single = type === MySqlColumnType.Float;
      const stored = toWireFloat(value, single, (flags & MySqlColumnFlag.Unsigned) !== 0);
      text = formatFloat(stored, column.decimals ?? FLOAT_NOT_FIXED, single);
      break;
    }
    case MySqlColumnType.Year:
      return String(value).padStart(4, '0');
    case MySqlColumnType.Tiny:
    case MySqlColumnType.Short:
    case MySqlColumnType.Int24:
    case MySqlColumnType.Long:
    case MySqlColumnType.LongLong:
      text = String(value);
      break;
    default:
      return String(value);
  }
  return (flags & MySqlColumnFlag.ZeroFill) === 0
    ? text
    : formatZeroFill(text, column.columnLength ?? DEFAULT_COLUMN_LENGTH);
}

export function encodeTextRow(
  values: readonly (string | number | bigint | boolean | Date | Uint8Array | null)[],
  characterSet = 45,
  columns?: readonly TextColumn[],
): Buffer {
  if (columns !== undefined && columns.length !== values.length) {
    throw new MySqlProtocolError('Text row column metadata does not match its values');
  }
  const writer = new BufferWriter();
  for (let index = 0; index < values.length; index += 1) {
    const value = values[index];
    const column = columns?.[index];
    if (value === null) {
      writer.writeUInt8(0xfb);
    } else if (value instanceof Uint8Array) {
      writer.writeLengthEncodedBytes(value);
    } else if (typeof value === 'number' || typeof value === 'bigint' || typeof value === 'boolean') {
      writer.writeLengthEncodedUtf8(formatTextNumber(value, column));
    } else {
      if (typeof value !== 'string' && !(value instanceof Date)) {
        throw new TypeError(`Result column ${column === undefined ? index + 1 : `"${column.name ?? index + 1}"`} has an unsupported value of type ${typeof value}; use null for a missing value`);
      }
      const isSessionText = column?.characterSet === undefined || column.characterSet === MYSQL_BINARY_COLLATION_ID;
      const valueCharacterSet = isSessionText ? characterSet : column.characterSet;
      const text = typeof value !== 'string'
        ? formatTextDate(value, column?.type)
        : isSessionText && column?.type === MySqlColumnType.Json ? toSessionJson(value, characterSet) : value;
      if (getMySqlCharacterEncoding(valueCharacterSet) === 'utf8mb4' && text.isWellFormed()) {
        writer.writeLengthEncodedUtf8(text);
      } else {
        writer.writeLengthEncodedBytes(encodeMySqlString(text, valueCharacterSet));
      }
    }
  }
  return writer.toBuffer();
}

export function decodeTextRow(payload: Buffer, columnCount: number, maximumFieldBytes = 64 * 1024 * 1024): readonly (Buffer | null)[] {
  if (!Number.isSafeInteger(columnCount) || columnCount < 0 || columnCount > 0xffff) {
    throw new RangeError('columnCount must be between 0 and 65535');
  }
  if (!Number.isSafeInteger(maximumFieldBytes) || maximumFieldBytes < 0) {
    throw new RangeError('maximumFieldBytes must be a non-negative safe integer');
  }
  const reader = new BufferReader(payload);
  const values: (Buffer | null)[] = [];
  for (let column = 0; column < columnCount; column += 1) {
    values.push(reader.readLengthEncodedBytes(maximumFieldBytes));
  }
  reader.assertDone();
  return values;
}

export function throwIfErrorPacket(payload: Buffer, characterSet = 45, capabilities?: number): void {
  if (payload[0] === 0xff) {
    throw decodeErrorPacket(payload, characterSet, capabilities);
  }
}

function readRequiredLengthEncodedString(reader: BufferReader, characterSet: number): string {
  const value = reader.readLengthEncodedBytes(16 * 1024 * 1024);
  if (value === null) {
    throw new MySqlProtocolError('Column definition fields cannot be NULL');
  }
  return decodeMySqlStringLossy(value, characterSet);
}

function encodeNullTerminatedString(value: string, characterSet: number): Buffer {
  if (value.includes('\0')) {
    throw new TypeError('Null-terminated strings cannot contain a zero byte');
  }
  return Buffer.concat([encodeMySqlString(value, characterSet), Buffer.from([0])]);
}

function formatDateTime(value: Date): string {
  if (Number.isNaN(value.getTime())) {
    throw new TypeError('Date query values must be valid dates');
  }
  const year = value.getUTCFullYear();
  if (year < 1000 || year > 9999) {
    throw new RangeError('Date values must use MySQL DATE/DATETIME years 1000–9999');
  }
  const pad = (part: number): string => String(part).padStart(2, '0');
  const fraction = value.getUTCMilliseconds();
  return `${String(year).padStart(4, '0')}-${pad(value.getUTCMonth() + 1)}-${pad(value.getUTCDate())} ` +
    `${pad(value.getUTCHours())}:${pad(value.getUTCMinutes())}:${pad(value.getUTCSeconds())}` +
    (fraction === 0 ? '' : `.${String(fraction).padStart(3, '0')}`);
}

function formatTextDate(value: Date, type: MySqlColumnType | undefined): string {
  const dateTime = formatDateTime(value);
  if (type === MySqlColumnType.Date || type === MySqlColumnType.NewDate) {
    return dateTime.slice(0, 10);
  }
  if (type === MySqlColumnType.Time || type === MySqlColumnType.Time2 || type === MySqlColumnType.Year) {
    throw new TypeError(`Date values cannot be encoded for MySQL column type ${type}; use a matching SQL value`);
  }
  return dateTime;
}
