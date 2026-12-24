import { generateKeyPair, randomBytes } from 'node:crypto';
import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { createSecureContext, type SecureContext } from 'node:tls';
import { performance } from 'node:perf_hooks';
import { debuglog, promisify } from 'node:util';
import { type AuthenticationKeys, endConnection, MySqlConnection } from './connection.js';
import {
  getDefaultMaximumBufferedBytes,
  getMinimumCompressedBufferedBytes,
  MYSQL_COMPRESSED_PACKET_HEADER_LENGTH,
  MYSQL_MAX_PACKET_PAYLOAD,
  MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES,
} from './protocol/packet.js';
import { MySqlError } from './errors.js';
import { isSupportedMySqlCharacterSet } from './protocol/charset.js';
import { encodeErrorPacket } from './protocol/messages.js';
import type { MySqlProtocolServerOptions, MySqlSessionContext } from './types.js';

const serverDebug = debuglog('mysql-protocol:server');

/** Accepts MySQL clients and passes their SQL to your `execute` function. */
export class MySqlProtocolServer {
  private readonly server: Server;
  private readonly sockets = new Set<Socket>();
  private readonly connectionTasks = new Set<Promise<void>>();
  private readonly connections = new Map<number, MySqlConnection>();
  private readonly secureContext: SecureContext | undefined;
  private authenticationKeys: Promise<AuthenticationKeys> | undefined;
  private readonly startedAt = performance.now();
  private executedQueries = 0n;
  private readonly serverId = randomBytes(4).readUInt32LE(0) || 1;
  private nextConnectionId = this.serverId;
  private closed = false;
  private listenPromise: Promise<AddressInfo | string | null> | undefined;
  private closePromise: Promise<void> | undefined;

  constructor(private readonly options: MySqlProtocolServerOptions) {
    validateOptions(options);
    this.secureContext = options.tls === undefined ? undefined : createSecureContext(options.tls);
    this.server = createServer((socket) => this.accept(socket));
  }

  /** Where the server listens, or `null` when it does not. */
  address(): AddressInfo | string | null {
    return this.server.address();
  }

  /** Starts listening and resolves with the address. */
  listen(): Promise<AddressInfo | string | null> {
    if (this.closed) {
      return Promise.reject(new Error('MySQL protocol server has been closed'));
    }
    if (this.server.listening) {
      return Promise.resolve(this.server.address());
    }
    if (this.listenPromise !== undefined) {
      return this.listenPromise;
    }
    this.listenPromise = new Promise((resolve, reject) => {
      const onError = (error: Error): void => {
        this.server.off('listening', onListening);
        this.listenPromise = undefined;
        reject(error);
      };
      const onListening = (): void => {
        this.server.off('error', onError);
        this.listenPromise = undefined;
        // Later errors concern single connections, for example when the process has no file descriptor left for one.
        this.server.on('error', (error) => this.reportError(error));
        serverDebug('listening on %j', this.server.address());
        resolve(this.server.address());
      };
      this.server.once('error', onError);
      this.server.once('listening', onListening);
      this.server.listen(getListenOptions(this.options));
    });
    return this.listenPromise;
  }

  /** Same as `close()`, for `await using`. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  /** Stops listening, disconnects every client, and waits for running handlers. */
  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closed = true;
    this.closePromise = this.closeInternal();
    return this.closePromise;
  }

  private async closeInternal(): Promise<void> {
    await this.listenPromise?.catch(() => null);
    for (const socket of this.sockets) {
      socket.destroy();
    }
    if (this.server.listening) {
      await new Promise<void>((resolve, reject) => {
        this.server.close((error) => {
          if (error !== undefined) {
            reject(error);
          } else {
            resolve();
          }
        });
      });
    }
    await Promise.allSettled([...this.connectionTasks]);
  }

  private accept(socket: Socket): void {
    // A client can reset its connection at any moment, also while nothing reads from it. Without a listener, that error would
    // end the process.
    socket.on('error', (error) => serverDebug('socket error: %s', error.message));
    if (this.closed) {
      socket.destroy();
      return;
    }
    socket.setNoDelay(true);
    const { maxConnections = 0 } = this.options;
    if (maxConnections > 0 && this.sockets.size >= maxConnections) {
      this.refuse(socket);
      return;
    }
    this.sockets.add(socket);
    socket.once('close', () => this.sockets.delete(socket));
    const connection = new MySqlConnection(socket, this.options, {
      secureContext: this.secureContext,
      getAuthenticationKeys: () => this.authenticationKeys ??= createAuthenticationKeys(),
      nextConnectionId: () => this.allocateConnectionId(),
      getStatistics: () => this.getStatistics(),
      recordQuery: () => {
        this.executedQueries += 1n;
      },
      reportError: (error, context) => this.reportError(error, context),
      killQuery: (connectionId, user) => this.connections.get(connectionId)?.killQuery(user) ?? false,
    });
    this.connections.set(connection.connectionId, connection);
    const task = connection.run().catch((cause: unknown) => {
      this.reportError(cause instanceof Error ? cause : new Error(String(cause)));
      socket.destroy();
    });
    this.connectionTasks.add(task);
    void task.then(() => {
      this.connectionTasks.delete(task);
      this.connections.delete(connection.connectionId);
    });
  }

  /** Tells a client that the limit is reached, which MySQL does with an error in place of the greeting. */
  private refuse(socket: Socket): void {
    const refusal = encodeErrorPacket(new MySqlError('Too many connections', { code: 'ER_CON_COUNT_ERROR' }), 0);
    socket.write(Buffer.concat([Buffer.from([refusal.length, 0, 0, 0]), refusal]));
    endConnection(socket);
  }

  private allocateConnectionId(): number {
    const id = this.nextConnectionId;
    this.nextConnectionId = (this.nextConnectionId + 1) >>> 0;
    if (this.nextConnectionId === 0) {
      this.nextConnectionId = 1;
    }
    return id;
  }

  private getStatistics(): string {
    const elapsedSeconds = Math.max((performance.now() - this.startedAt) / 1000, 0.001);
    const queriesPerSecond = Number(this.executedQueries) / elapsedSeconds;
    return `Uptime: ${Math.floor(elapsedSeconds)} Threads: ${this.sockets.size} Queries: ${this.executedQueries} Queries per second avg: ${queriesPerSecond.toFixed(2)}`;
  }

  private reportError(error: Error, context?: MySqlSessionContext): void {
    try {
      this.options.onError?.(error, context);
    } catch (callbackError) {
      serverDebug('onError callback failed: %s', callbackError instanceof Error ? callbackError.message : String(callbackError));
    }
  }
}

/**
 * Creates a server that speaks the MySQL protocol. Call `listen()` to start it.
 *
 * @example
 * const server = createMySqlProtocolServer({
 *   authentication: { mode: 'trust' },
 *   execute: () => ({ columns: [{ name: 'answer', type: MySqlColumnType.Long }], rows: [[42]] }),
 * });
 * await server.listen();
 */
export function createMySqlProtocolServer(options: MySqlProtocolServerOptions): MySqlProtocolServer {
  return new MySqlProtocolServer(options);
}

/** Creates the key pair with which clients encrypt a password on a plain connection. This can take a second, so only when needed. */
async function createAuthenticationKeys(): Promise<AuthenticationKeys> {
  const { privateKey, publicKey } = await promisify(generateKeyPair)('rsa', {
    modulusLength: 2048,
    publicKeyEncoding: { type: 'spki', format: 'pem' },
    privateKeyEncoding: { type: 'pkcs8', format: 'pem' },
  });
  return { privateKey, publicKey: Buffer.from(publicKey, 'utf8') };
}

function validateOptions(options: MySqlProtocolServerOptions): void {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new TypeError('MySQL server options must be an object');
  }
  if (options.multiStatements !== undefined && typeof options.multiStatements !== 'boolean') {
    throw new TypeError('multiStatements must be a boolean');
  }
  if (options.allowLocalInfile !== undefined && typeof options.allowLocalInfile !== 'boolean') {
    throw new TypeError('allowLocalInfile must be a boolean');
  }
  if (options.compression !== undefined && options.compression !== false &&
    options.compression !== 'zlib' && options.compression !== 'zstd' && options.compression !== 'auto') {
    throw new TypeError('compression must be false, zlib, zstd, or auto');
  }
  if (typeof options.execute !== 'function') {
    throw new TypeError('execute must be a function');
  }
  if (options.authentication === null || typeof options.authentication !== 'object') {
    throw new TypeError('authentication must be configured');
  }
  if (options.authentication.mode === 'password' && typeof options.authentication.getPassword !== 'function') {
    throw new TypeError('authentication.getPassword must be a function');
  }
  if (options.authentication.mode === 'password' && options.authentication.getAdditionalFactors !== undefined &&
    typeof options.authentication.getAdditionalFactors !== 'function') {
    throw new TypeError('authentication.getAdditionalFactors must be a function');
  }
  if (options.authentication.mode !== 'trust' && options.authentication.mode !== 'password') {
    throw new TypeError('Unsupported MySQL authentication mode');
  }
  if (options.socketPath !== undefined && typeof options.socketPath !== 'string') {
    throw new TypeError('socketPath must be a string');
  }
  if (options.host !== undefined && typeof options.host !== 'string') {
    throw new TypeError('host must be a string');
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
  if (options.port !== undefined && (!Number.isInteger(options.port) || options.port < 0 || options.port > 65535)) {
    throw new RangeError('port must be between 0 and 65535');
  }
  if (options.requireTls !== undefined && typeof options.requireTls !== 'boolean') {
    throw new TypeError('requireTls must be a boolean');
  }
  if (options.requireTls === true && options.tls === undefined) {
    throw new TypeError('TLS is required when requireTls is enabled');
  }
  if (options.tls !== undefined && (typeof options.tls !== 'object' || options.tls === null || Array.isArray(options.tls) || Buffer.isBuffer(options.tls))) {
    throw new TypeError('tls must be TLS connection options');
  }
  if (options.maxMessageBytes !== undefined && (!Number.isSafeInteger(options.maxMessageBytes) || options.maxMessageBytes < 1 || options.maxMessageBytes > 0x7fff_ffff)) {
    throw new RangeError('maxMessageBytes must be between 1 and 2147483647');
  }
  if (options.maxLongDataBytes !== undefined && (!Number.isSafeInteger(options.maxLongDataBytes) || options.maxLongDataBytes < 0 || options.maxLongDataBytes > 0x7fff_ffff)) {
    throw new RangeError('maxLongDataBytes must be between 0 and 2147483647');
  }
  if (options.maxBufferedBytes !== undefined && (!Number.isSafeInteger(options.maxBufferedBytes) || options.maxBufferedBytes < 4)) {
    throw new RangeError('maxBufferedBytes must be an integer of at least 4');
  }
  const maxMessageBytes = options.maxMessageBytes ?? 64 * 1024 * 1024;
  const compressionEnabled = options.compression !== undefined && options.compression !== false;
  const minimumBufferedBytes = compressionEnabled
    ? getMinimumCompressedBufferedBytes(maxMessageBytes, MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES)
    : Math.min(maxMessageBytes, MYSQL_MAX_PACKET_PAYLOAD) + MYSQL_COMPRESSED_PACKET_HEADER_LENGTH + MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES;
  const maxBufferedBytes = options.maxBufferedBytes ?? getDefaultMaximumBufferedBytes(
    maxMessageBytes,
    maxMessageBytes,
    MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES,
    compressionEnabled,
  );
  if (maxBufferedBytes < minimumBufferedBytes) {
    throw new RangeError(compressionEnabled
      ? `maxBufferedBytes must be at least ${minimumBufferedBytes} bytes to fit retained decompressed data, one maximum decompressed frame, and stream read-ahead headroom`
      : 'maxBufferedBytes must fit one maximum-size packet frame plus stream read-ahead headroom');
  }
  if (options.connectionTimeoutMs !== undefined && (!Number.isSafeInteger(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0 || options.connectionTimeoutMs > 0x7fff_ffff)) {
    throw new RangeError('connectionTimeoutMs must be between 0 and 2147483647');
  }
  if (options.maxConnections !== undefined && (!Number.isSafeInteger(options.maxConnections) || options.maxConnections < 0)) {
    throw new RangeError('maxConnections must be a non-negative safe integer');
  }
  if (options.serverVersion !== undefined && typeof options.serverVersion !== 'string') {
    throw new TypeError('serverVersion must be a string');
  }
  if (options.serverVersion !== undefined && (options.serverVersion.length === 0 || options.serverVersion.includes('\0'))) {
    throw new TypeError('serverVersion must be non-empty and contain no zero byte');
  }
  if (options.characterSet !== undefined &&
    (!isSupportedMySqlCharacterSet(options.characterSet) || options.characterSet > 0xff)) {
    throw new RangeError(`Unsupported MySQL character set collation ID ${options.characterSet}`);
  }
  if (options.authPluginName !== undefined && typeof options.authPluginName !== 'string') {
    throw new TypeError('authPluginName must be a string');
  }
  if (options.authPluginName !== undefined && options.authPluginName.includes('\0')) {
    throw new TypeError('authPluginName cannot contain a zero byte');
  }
  if (options.authPluginName !== undefined && options.authPluginName !== 'caching_sha2_password' &&
    options.authPluginName !== 'mysql_native_password' && options.authPluginName !== 'sha256_password') {
    throw new TypeError('Unsupported MySQL authentication plugin');
  }
  if (options.authentication.mode === 'password' && options.authentication.plugin !== undefined &&
    options.authentication.plugin !== 'caching_sha2_password' && options.authentication.plugin !== 'mysql_native_password' &&
    options.authentication.plugin !== 'sha256_password') {
    throw new TypeError('Unsupported MySQL authentication plugin');
  }
  for (const [name, callback] of Object.entries({
    describe: options.describe,
    listFields: options.listFields,
    onDebug: options.onDebug,
    replicateBinlog: options.replicateBinlog,
    onConnect: options.onConnect,
    onResetConnection: options.onResetConnection,
    onClose: options.onClose,
    onError: options.onError,
  })) {
    if (callback !== undefined && typeof callback !== 'function') {
      throw new TypeError(`${name} must be a function`);
    }
  }
}

function getListenOptions(options: MySqlProtocolServerOptions): { path: string } | { port: number; host: string } {
  if (options.socketPath !== undefined) {
    return { path: options.socketPath };
  }
  return { port: options.port ?? 3306, host: options.host ?? '127.0.0.1' };
}
