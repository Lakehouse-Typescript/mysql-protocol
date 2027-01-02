import {
  MYSQL_COMPRESSED_PACKET_HEADER_LENGTH,
  MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES,
} from './protocol/packet.js';
import {
  encodeMySqlString,
  getMySqlCharacterEncoding,
  isSupportedMySqlCharacterSet,
  MySqlCapability,
} from './protocol/index.js';
import type { MySqlChangeUserOptions, MySqlProtocolClientOptions } from './types.js';

export const defaultMaximumMessageBytes = 64 * 1024 * 1024;

export function buildClientCapabilities(options: MySqlProtocolClientOptions, requestTls: boolean): number {
  let capabilities = MySqlCapability.LongPassword |
    MySqlCapability.LongFlag |
    MySqlCapability.Protocol41 |
    MySqlCapability.Transactions |
    MySqlCapability.SecureConnection |
    MySqlCapability.MultiResults |
    MySqlCapability.PsMultiResults |
    MySqlCapability.PluginAuth |
    MySqlCapability.PluginAuthLenencClientData |
    MySqlCapability.ConnectAttrs |
    MySqlCapability.DeprecateEof;
  capabilities |= MySqlCapability.QueryAttributes | MySqlCapability.SessionTrack;
  capabilities |= MySqlCapability.OptionalResultsetMetadata;
  if (options.multiStatements === true) {
    capabilities |= MySqlCapability.MultiStatements;
  }
  if (options.foundRows === true) {
    capabilities |= MySqlCapability.FoundRows;
  }
  capabilities |= MySqlCapability.MultiFactorAuthentication;
  if (options.compression === 'zlib' || options.compression === 'auto') {
    capabilities |= MySqlCapability.Compress;
  }
  if (options.compression === 'zstd' || options.compression === 'auto') {
    capabilities |= MySqlCapability.ZstdCompressionAlgorithm;
  }
  if (options.database !== undefined) {
    capabilities |= MySqlCapability.ConnectWithDb;
  }
  if (options.localInfile !== undefined) {
    capabilities |= MySqlCapability.LocalFiles;
  }
  if (requestTls) {
    capabilities |= MySqlCapability.Ssl;
  }
  return capabilities >>> 0;
}

export function getMaximumReceiveMessageBytes(options: Pick<MySqlProtocolClientOptions, 'maxMessageBytes' | 'maxPacketBytes'>): number {
  const maxMessageBytes = options.maxMessageBytes ?? defaultMaximumMessageBytes;
  return Math.min(maxMessageBytes, options.maxPacketBytes ?? maxMessageBytes);
}

export function getConnectionOptions(options: MySqlProtocolClientOptions): { path: string } | { host: string; port: number } {
  if (options.socketPath !== undefined) {
    return { path: options.socketPath };
  }
  return { host: options.host ?? '127.0.0.1', port: options.port ?? 3306 };
}

export function validateChangeUserOptions(options: MySqlChangeUserOptions): void {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new TypeError('changeUser options must be an object');
  }
  if (typeof options.user !== 'string' || options.user.includes('\0')) {
    throw new TypeError('user must be a string without a zero byte');
  }
  if (options.password !== undefined && typeof options.password !== 'string') {
    throw new TypeError('password must be a string');
  }
  if (options.additionalFactorPasswords !== undefined &&
    (!Array.isArray(options.additionalFactorPasswords) || options.additionalFactorPasswords.length > 2 ||
      options.additionalFactorPasswords.some((password) => typeof password !== 'string'))) {
    throw new TypeError('additionalFactorPasswords must be an array of up to two strings');
  }
  if (options.database !== undefined &&
    (typeof options.database !== 'string' || options.database.includes('\0'))) {
    throw new TypeError('database must be a string without a zero byte');
  }
  if (options.characterSet !== undefined) {
    if (!Number.isInteger(options.characterSet) || options.characterSet < 0 || options.characterSet > 0xffff) {
      throw new RangeError('characterSet must be a supported collation ID between 0 and 65535');
    }
    getMySqlCharacterEncoding(options.characterSet);
  }
  if (options.authPluginName !== undefined &&
    options.authPluginName !== 'mysql_native_password' && options.authPluginName !== 'caching_sha2_password' &&
    options.authPluginName !== 'sha256_password') {
    throw new TypeError('Unsupported MySQL authentication plugin');
  }
}

export function validateOptions(options: MySqlProtocolClientOptions): void {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new TypeError('MySQL client options must be an object');
  }
  if (typeof options.user !== 'string') {
    throw new TypeError('user must be a string');
  }
  if (options.password !== undefined && typeof options.password !== 'string') {
    throw new TypeError('password must be a string');
  }
  if (options.signal !== undefined && (typeof options.signal.aborted !== 'boolean' ||
    typeof options.signal.addEventListener !== 'function' || typeof options.signal.removeEventListener !== 'function')) {
    throw new TypeError('signal must be an AbortSignal');
  }
  if (options.localInfile !== undefined && typeof options.localInfile !== 'function') {
    throw new TypeError('localInfile must be a function');
  }
  if (options.additionalFactorPasswords !== undefined &&
    (!Array.isArray(options.additionalFactorPasswords) || options.additionalFactorPasswords.length > 2 ||
      options.additionalFactorPasswords.some((password) => typeof password !== 'string'))) {
    throw new TypeError('additionalFactorPasswords must be an array of up to two strings');
  }
  if (options.database !== undefined && typeof options.database !== 'string') {
    throw new TypeError('database must be a string');
  }
  if (options.host !== undefined && typeof options.host !== 'string') {
    throw new TypeError('host must be a string');
  }
  if (options.socketPath !== undefined && typeof options.socketPath !== 'string') {
    throw new TypeError('socketPath must be a string');
  }
  if (options.multiStatements !== undefined && typeof options.multiStatements !== 'boolean') {
    throw new TypeError('multiStatements must be a boolean');
  }
  if (options.foundRows !== undefined && typeof options.foundRows !== 'boolean') {
    throw new TypeError('foundRows must be a boolean');
  }
  if (options.compression !== undefined && options.compression !== false &&
    options.compression !== 'zlib' && options.compression !== 'zstd' && options.compression !== 'auto') {
    throw new TypeError('compression must be false, zlib, zstd, or auto');
  }
  if (options.zstdCompressionLevel !== undefined &&
    (!Number.isInteger(options.zstdCompressionLevel) || options.zstdCompressionLevel < 1 || options.zstdCompressionLevel > 22)) {
    throw new RangeError('zstdCompressionLevel must be between 1 and 22');
  }
  if (options.zstdCompressionLevel !== undefined && options.compression !== 'zstd' && options.compression !== 'auto') {
    throw new TypeError('zstdCompressionLevel requires compression to be zstd or auto');
  }
  if (options.socketPath !== undefined && (options.socketPath.length === 0 || options.socketPath.includes('\0'))) {
    throw new TypeError('socketPath must be non-empty and contain no zero byte');
  }
  if (options.socketPath !== undefined && (options.host !== undefined || options.port !== undefined)) {
    throw new TypeError('socketPath cannot be combined with host or port');
  }
  if (options.host !== undefined && (options.host.length === 0 || options.host.includes('\0'))) {
    throw new TypeError('host must be non-empty and contain no zero byte');
  }
  if (options.port !== undefined && (!Number.isInteger(options.port) || options.port < 1 || options.port > 65535)) {
    throw new RangeError('port must be between 1 and 65535');
  }
  if (options.connectionTimeoutMs !== undefined && (!Number.isSafeInteger(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0 || options.connectionTimeoutMs > 0x7fff_ffff)) {
    throw new RangeError('connectionTimeoutMs must be between 0 and 2147483647');
  }
  if (options.maxMessageBytes !== undefined && (!Number.isSafeInteger(options.maxMessageBytes) || options.maxMessageBytes < 1 || options.maxMessageBytes > 0x7fff_ffff)) {
    throw new RangeError('maxMessageBytes must be between 1 and 2147483647');
  }
  if (options.maxPacketBytes !== undefined && (!Number.isSafeInteger(options.maxPacketBytes) || options.maxPacketBytes < 1 || options.maxPacketBytes > 0xffff_ffff)) {
    throw new RangeError('maxPacketBytes must be between 1 and 4294967295');
  }
  if (options.maxBufferedBytes !== undefined && (!Number.isSafeInteger(options.maxBufferedBytes) || options.maxBufferedBytes < 4)) {
    throw new RangeError('maxBufferedBytes must be an integer of at least 4');
  }
  if (options.statementCacheSize !== undefined && (!Number.isSafeInteger(options.statementCacheSize) || options.statementCacheSize < 0)) {
    throw new RangeError('statementCacheSize must be a non-negative safe integer');
  }
  const maxMessageBytes = options.maxMessageBytes ?? defaultMaximumMessageBytes;
  const maxReadMessageBytes = getMaximumReceiveMessageBytes(options);
  const minimumBufferedBytes = Math.min(maxReadMessageBytes, 0xff_ffff) + MYSQL_COMPRESSED_PACKET_HEADER_LENGTH + MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES;
  const maxBufferedBytes = options.maxBufferedBytes ?? Math.max(maxMessageBytes + 4, minimumBufferedBytes, 1024 * 1024);
  if (maxBufferedBytes < minimumBufferedBytes) {
    throw new RangeError('maxBufferedBytes must fit one maximum-size packet frame plus stream read-ahead headroom');
  }
  const characterSet = options.characterSet ?? 45;
  if (!isSupportedMySqlCharacterSet(characterSet) || characterSet > 0xff) {
    throw new RangeError(`Unsupported MySQL character set collation ID ${characterSet}`);
  }
  if (options.decodeValuesAs !== undefined && options.decodeValuesAs !== 'string' && options.decodeValuesAs !== 'buffer') {
    throw new TypeError("decodeValuesAs must be 'string' or 'buffer'");
  }
  if (options.ssl !== undefined && options.ssl !== false && options.ssl !== true && options.ssl !== 'prefer' &&
    (typeof options.ssl !== 'object' || options.ssl === null || Array.isArray(options.ssl) || Buffer.isBuffer(options.ssl))) {
    throw new TypeError("ssl must be false, true, 'prefer', or TLS connection options");
  }
  if (options.authPluginName !== undefined && options.authPluginName !== 'caching_sha2_password' &&
    options.authPluginName !== 'mysql_native_password' && options.authPluginName !== 'sha256_password') {
    throw new TypeError('Unsupported MySQL authentication plugin');
  }
  if (options.allowPublicKeyRetrieval !== undefined && typeof options.allowPublicKeyRetrieval !== 'boolean') {
    throw new TypeError('allowPublicKeyRetrieval must be a boolean');
  }
  if (options.serverPublicKey !== undefined && typeof options.serverPublicKey !== 'string' && !Buffer.isBuffer(options.serverPublicKey)) {
    throw new TypeError('serverPublicKey must be a string or Buffer');
  }
  if (options.connectAttributes !== undefined && (typeof options.connectAttributes !== 'object' || options.connectAttributes === null || Array.isArray(options.connectAttributes))) {
    throw new TypeError('connectAttributes must be a string record');
  }
  if (options.database?.includes('\0') || options.user.includes('\0')) {
    throw new TypeError('user and database names cannot contain zero bytes');
  }
  encodeMySqlString(options.user, characterSet);
  if (options.database !== undefined) {
    encodeMySqlString(options.database, characterSet);
  }
  for (const [name, value] of Object.entries(options.connectAttributes ?? {})) {
    if (typeof value !== 'string') {
      throw new TypeError(`Connection attribute '${name}' must be a string`);
    }
    encodeMySqlString(name, characterSet);
    encodeMySqlString(value, characterSet);
  }
}
