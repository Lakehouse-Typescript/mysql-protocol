import { randomBytes, timingSafeEqual } from 'node:crypto';
import { TLSSocket, type SecureContext } from 'node:tls';
import type { Socket } from 'node:net';
import { debuglog } from 'node:util';
import { MySqlError, MySqlProtocolError } from './errors.js';
import { decryptSha256PasswordBytes, verifyAuthenticationResponse } from './auth.js';
import { BufferReader, BufferWriter } from './protocol/codec.js';
import { MYSQL_MAX_PACKET_PAYLOAD, PacketChannel } from './protocol/packet.js';
import { mayChangeSession, parseSetNamesCharacterSets } from './protocol/set-names.js';
import { isConnectionClosedError } from './protocol/socket-reader.js';
import {
  ColumnDefinitionOptions,
  decodeMySqlString,
  decodeChangeUserCommand,
  decodeErrorPacket,
  decodeHandshakeResponse,
  encodeColumnDefinition,
  encodeEofPacket,
  encodeErrorPacket,
  encodeFieldListColumnDefinition,
  encodeHandshake,
  encodeOkPacket,
  encodeTextRow,
  encodeMySqlString,
  getMySqlCharacterEncoding,
  hasCapability,
  isSupportedMySqlCharacterSet,
  MySqlCapability,
  MySqlColumnType,
  MySqlCommand,
  MySqlCursorType,
  MySqlSetOption,
  MySqlServerStatus,
  MySqlResultsetMetadata,
} from './protocol/index.js';
import {
  decodeQueryPacket,
  decodeStatementExecute,
  encodeBinaryRow,
  type MySqlExecuteParameterMetadata,
  type MySqlParameterType,
} from './protocol/prepared.js';
import { decodeGtidSet, formatGtidSet } from './replication/gtid.js';
import type {
  MySqlAuthenticationRequest,
  MySqlBinlogDumpRequest,
  MySqlProtocolServerOptions,
  MySqlQueryExecution,
  MySqlQueryInput,
  MySqlQueryAttribute,
  MySqlParameterValue,
  MySqlQueryRow,
  MySqlQueryResultSet,
  MySqlLocalInfileChunkHandler,
  MySqlSessionContext,
  MySqlStatementDescription,
} from './types.js';

const serverDebug = debuglog('mysql-protocol:server');
const defaultMaximumMessageBytes = 64 * 1024 * 1024;
/** Enough for a login with 64 KiB of connection attributes, which is what MySQL accepts. */
const maximumLoginMessageBytes = 128 * 1024;

export interface AuthenticationKeys {
  readonly privateKey: string;
  readonly publicKey: Buffer;
}

interface ConnectionServices {
  readonly secureContext: SecureContext | undefined;
  readonly getAuthenticationKeys: () => Promise<AuthenticationKeys>;
  readonly nextConnectionId: () => number;
  readonly getStatistics: () => string;
  readonly recordQuery: () => void;
  readonly reportError: (error: Error, context?: MySqlSessionContext) => void;
  /** Stops the statement of another session. Returns false when this user has no such session. */
  readonly killQuery: (connectionId: number, user: string) => boolean;
}

interface PreparedServerStatement {
  readonly id: number;
  readonly sql: string;
  readonly parameterCount: number;
  readonly parameterDefinitions: readonly ColumnDefinitionOptions[];
  readonly columns: readonly ColumnDefinitionOptions[];
  parameterTypes: readonly MySqlParameterType[] | undefined;
  parameterMetadata: readonly MySqlExecuteParameterMetadata[] | undefined;
  longDataBytes: number;
  readonly longData: Map<number, { readonly chunks: Buffer[]; length: number }>;
  cursor: PreparedServerCursor | undefined;
}

interface PreparedServerCursor {
  readonly iterator: AsyncIterator<MySqlQueryRow>;
  readonly columns: readonly ColumnDefinitionOptions[];
  readonly warningCount: number;
  readonly statusFlags: number;
  readonly controller: AbortController;
}

type MutableMySqlSessionContext = {
  -readonly [Property in keyof MySqlSessionContext]: MySqlSessionContext[Property];
};

const closeTimeoutMs = 1000;

/**
 * Closes a connection after what is still to be sent. Input is read and dropped meanwhile, because closing with unread input
 * would discard the last message. A client that does not close its side is cut off.
 */
export function endConnection(stream: Socket): void {
  if (stream.destroyed) return;
  const timeout = setTimeout(() => stream.destroy(), closeTimeoutMs);
  stream.once('close', () => clearTimeout(timeout));
  stream.resume();
  stream.end();
}

export class MySqlConnection {
  private stream: Socket | TLSSocket;
  private readonly channel: PacketChannel;
  readonly connectionId: number;
  private readonly authChallenge = randomBytes(20);
  private clientCapabilities = 0;
  private characterSet = 45;
  private multiStatementsEnabled = false;
  private secure = false;
  private tlsEstablished = false;
  private closed = false;
  private context: MutableMySqlSessionContext | undefined;
  private activeAbort: AbortController | undefined;
  private nextStatementId = 1;
  private readonly preparedStatements = new Map<number, PreparedServerStatement>();
  private readonly pendingLongDataErrors = new Map<number, MySqlError>();
  private pendingLongDataError: MySqlError | undefined;
  private pendingLongDataBytes = 0;

  constructor(
    private readonly socket: Socket,
    private readonly options: MySqlProtocolServerOptions,
    private readonly services: ConnectionServices,
  ) {
    this.connectionId = services.nextConnectionId();
    this.characterSet = options.characterSet ?? 45;
    this.stream = socket;
    this.channel = new PacketChannel(socket, {
      ...(options.maxMessageBytes === undefined ? {} : { maxMessageBytes: options.maxMessageBytes }),
      ...(options.maxBufferedBytes === undefined ? {} : { maxBufferedBytes: options.maxBufferedBytes }),
    });
    socket.once('close', () => {
      this.activeAbort?.abort(new Error('Client connection closed'));
      for (const statement of this.preparedStatements.values()) {
        statement.cursor?.controller.abort(new Error('Client connection closed'));
      }
    });
  }

  async run(): Promise<void> {
    try {
      await this.logIn();
      if (this.context === undefined) {
        return;
      }
      for (;;) {
        if (this.closed || this.stream.destroyed) {
          break;
        }
        this.channel.resetSequenceId();
        const packet = await this.channel.readPacket();
        if (packet.length === 0) {
          throw new MySqlProtocolError('Client sent an empty command packet');
        }
        if (this.context !== undefined) {
          this.context.statusFlags &= ~(MySqlServerStatus.CursorExists | MySqlServerStatus.LastRowSent);
        }
        const continueConnection = await this.handleCommand(packet);
        if (!continueConnection) {
          break;
        }
      }
    } catch (cause) {
      const error = cause instanceof Error ? cause : new Error(String(cause));
      const isProtocolError = cause instanceof MySqlProtocolError;
      const peerClosed = isConnectionClosedError(error) || (this.stream.destroyed && !isProtocolError);
      if (!peerClosed) {
        this.services.reportError(error, this.context);
      }
      const explained = !isProtocolError || cause.code === 'ER_NET_PACKET_TOO_LARGE';
      if (!peerClosed && !this.stream.destroyed && explained) {
        try {
          await this.sendError(error);
        } catch {
          this.stream.destroy();
        }
      }
    } finally {
      this.closed = true;
      this.activeAbort?.abort(new Error('MySQL connection closed'));
      for (const statement of this.preparedStatements.values()) {
        try {
          await this.closeStatementCursor(statement);
        } catch (cause) {
          this.services.reportError(cause instanceof Error ? cause : new Error(String(cause)), this.context);
        }
        this.clearStatementLongData(statement);
      }
      this.preparedStatements.clear();
      this.channel.detach();
      if (this.context !== undefined) {
        try {
          await this.options.onClose?.(this.context);
        } catch (cause) {
          this.services.reportError(cause instanceof Error ? cause : new Error(String(cause)), this.context);
        }
      }
      endConnection(this.stream);
    }
  }

  /** Stops the statement this session is running. Returns false when the session belongs to another user. */
  killQuery(user: string): boolean {
    if (this.context?.user !== user) return false;
    this.activeAbort?.abort(new MySqlError('Query execution was interrupted', { code: 'ER_QUERY_INTERRUPTED' }));
    return true;
  }

  /** Runs the handshake with a deadline and a small message limit, because anyone can get this far. */
  private async logIn(): Promise<void> {
    const { connectionTimeoutMs = 10_000 } = this.options;
    this.channel.setMaxReadMessageBytes(Math.min(this.options.maxMessageBytes ?? defaultMaximumMessageBytes, maximumLoginMessageBytes));
    const timeout = connectionTimeoutMs === 0 ? undefined : setTimeout(() => {
      serverDebug('connection %d did not log in within %d ms', this.connectionId, connectionTimeoutMs);
      this.stream.destroy();
    }, connectionTimeoutMs);
    try {
      await this.handshake();
    } finally {
      clearTimeout(timeout);
    }
  }

  private async handshake(): Promise<void> {
    const serverCapabilities = this.serverCapabilities();
    await this.channel.writePacket(encodeHandshake({
      serverVersion: this.options.serverVersion ?? '8.4.0-mysql-protocol',
      connectionId: this.connectionId,
      authPluginData: this.authChallenge,
      capabilities: serverCapabilities,
      characterSet: this.options.characterSet ?? 45,
      statusFlags: MySqlServerStatus.AutoCommit,
      authPluginName: this.serverAuthPlugin(),
    }));

    let responsePacket = await this.channel.readPacket();
    if (responsePacket.length === 32) {
      const sslRequest = new BufferReader(responsePacket);
      const sslCapabilities = sslRequest.readUInt32LE();
      sslRequest.readUInt32LE();
      const sslCharacterSet = sslRequest.readUInt8();
      const reserved = sslRequest.readBytes(23);
      sslRequest.assertDone();
      if (!hasCapability(sslCapabilities, MySqlCapability.Protocol41) ||
        !hasCapability(sslCapabilities, MySqlCapability.Ssl) ||
        !isSupportedMySqlCharacterSet(sslCharacterSet) ||
        reserved.some((byte) => byte !== 0)) {
        throw new MySqlProtocolError('Client sent an invalid SSL request packet');
      }
      if (this.services.secureContext === undefined) {
        this.clientCapabilities = (sslCapabilities & serverCapabilities) >>> 0;
        await this.sendError(new MySqlError('MySQL server TLS is not configured', { code: 'CR_SSL_CONNECTION_ERROR', fatal: true }));
        return;
      }
      const bufferedTlsBytes = this.channel.detachBuffered();
      if (bufferedTlsBytes.length > 0) {
        this.socket.unshift(bufferedTlsBytes);
      }
      const tlsSocket = new TLSSocket(this.socket, { isServer: true, secureContext: this.services.secureContext });
      tlsSocket.on('error', (error) => serverDebug('TLS error: %s', error.message));
      this.stream = tlsSocket;
      this.channel.replaceStream(tlsSocket);
      this.secure = true;
      this.tlsEstablished = true;
      responsePacket = await this.channel.readPacket();
    } else if (this.options.requireTls === true) {
      if (responsePacket.length >= 4) {
        this.clientCapabilities = (responsePacket.readUInt32LE(0) & serverCapabilities) >>> 0;
      }
      await this.sendError(new MySqlError('A secure MySQL connection is required', { code: 'ER_SECURE_TRANSPORT_REQUIRED', fatal: true }));
      return;
    } else if (this.socket.remoteAddress === undefined) {
      this.secure = true;
    }

    if (responsePacket[0] === 0xff) {
      throw decodeErrorPacket(responsePacket, this.characterSet, this.clientCapabilities);
    }
    const response = decodeHandshakeResponse(responsePacket);
    // Some clients advertise the maximum wire frame size here and support
    // larger logical messages split across multiple frames.
    if (response.maxPacketSize > 0 && response.maxPacketSize !== MYSQL_MAX_PACKET_PAYLOAD) {
      this.channel.setMaxWriteMessageBytes(response.maxPacketSize);
    }
    if (hasCapability(response.capabilities, MySqlCapability.Ssl) !== this.tlsEstablished) {
      throw new MySqlProtocolError('Client SSL capability does not match the established TLS connection');
    }
    this.characterSet = response.characterSet;
    this.clientCapabilities = (response.capabilities & serverCapabilities) >>> 0;
    this.multiStatementsEnabled = hasCapability(this.clientCapabilities, MySqlCapability.MultiStatements);
    if (!hasCapability(this.clientCapabilities, MySqlCapability.Protocol41)) {
      throw new MySqlProtocolError('Client does not support the MySQL 4.1 protocol');
    }
    const authRequest: MySqlAuthenticationRequest = {
      user: response.user,
      database: response.database ?? '',
      authPluginName: response.authPluginName ?? 'mysql_native_password',
      secure: this.secure,
      connectionAttributes: response.attributes,
      ...(this.socket.remoteAddress === undefined ? {} : { remoteAddress: this.socket.remoteAddress }),
    };
    const { authenticated, usingPassword } = await this.authenticate(response.authResponse, authRequest);
    if (!authenticated) {
      await this.sendError(this.accessDenied(response.user, usingPassword));
      return;
    }

    this.context = {
      user: response.user,
      database: response.database ?? '',
      connectionId: this.connectionId,
      characterSet: this.characterSet,
      connectionAttributes: response.attributes,
      secure: this.secure,
      statusFlags: MySqlServerStatus.AutoCommit,
    };
    await this.options.onConnect?.(this.context);
    await this.channel.writePacket(encodeOkPacket({ statusFlags: this.context.statusFlags }, this.clientCapabilities, 0x00, this.characterSet));
    const compression = hasCapability(this.clientCapabilities, MySqlCapability.Compress)
      ? 'zlib'
      : hasCapability(this.clientCapabilities, MySqlCapability.ZstdCompressionAlgorithm)
        ? 'zstd'
        : undefined;
    this.channel.setMaxReadMessageBytes(this.options.maxMessageBytes ?? defaultMaximumMessageBytes);
    if (compression !== undefined) {
      this.channel.enableCompression(compression, response.zstdCompressionLevel ?? 3);
    }
    serverDebug('accepted connection %d for user %s', this.connectionId, response.user);
  }

  private accessDenied(user: string, usingPassword: boolean): MySqlError {
    const host = this.socket.remoteAddress ?? 'localhost';
    return new MySqlError(`Access denied for user '${user}'@'${host}' (using password: ${usingPassword ? 'YES' : 'NO'})`, {
      code: 'ER_ACCESS_DENIED_ERROR',
      fatal: true,
    });
  }

  private async authenticate(
    initialResponse: Buffer,
    request: MySqlAuthenticationRequest,
  ): Promise<{ readonly authenticated: boolean; readonly usingPassword: boolean }> {
    const config = this.options.authentication;
    if (config.mode === 'trust') {
      return { authenticated: true, usingPassword: false };
    }
    const plugin = config.plugin ?? this.serverAuthPlugin();
    let expectedPassword: string | null;
    try {
      expectedPassword = await config.getPassword({ ...request, authPluginName: plugin });
      if (expectedPassword !== null && typeof expectedPassword !== 'string') {
        throw new TypeError('MySQL password provider must return a string or null');
      }
    } catch (cause) {
      this.services.reportError(cause instanceof Error ? cause : new Error(String(cause)));
      expectedPassword = null;
    }
    let response = initialResponse;
    if (request.authPluginName !== plugin) {
      const authSwitch = new BufferWriter()
        .writeUInt8(0xfe)
        .writeNullTerminatedString(plugin)
        .writeBytes(this.authChallenge)
        .writeUInt8(0)
        .toBuffer();
      await this.channel.writePacket(authSwitch);
      response = await this.channel.readPacket();
    }
    const usingPassword = !isEmptyPasswordResponse(response);

    // An unknown user goes through the same exchange as a known one, so that the difference does not show.
    const password = expectedPassword ?? randomBytes(20).toString('hex');
    const verified = await this.verifyPasswordFactor(plugin, password, this.authChallenge, response);
    const authenticated = verified && expectedPassword !== null && await this.verifyAdditionalFactors(plugin, request);
    return { authenticated, usingPassword };
  }

  private async verifyAdditionalFactors(plugin: string, request: MySqlAuthenticationRequest): Promise<boolean> {
    const config = this.options.authentication;
    if (config.mode === 'trust') return true;
    let additionalFactors;
    try {
      additionalFactors = await config.getAdditionalFactors?.({ ...request, authPluginName: plugin }) ?? [];
    } catch (cause) {
      this.services.reportError(cause instanceof Error ? cause : new Error(String(cause)));
      return false;
    }
    if (!Array.isArray(additionalFactors) || additionalFactors.length > 2) {
      this.services.reportError(new TypeError('MySQL authentication supports up to two additional factors'));
      return false;
    }
    if (additionalFactors.length > 0 &&
      !hasCapability(this.clientCapabilities, MySqlCapability.MultiFactorAuthentication)) {
      return false;
    }
    for (const factor of additionalFactors) {
      if (factor === null || typeof factor !== 'object' ||
        (factor.plugin !== 'mysql_native_password' && factor.plugin !== 'caching_sha2_password' &&
          factor.plugin !== 'sha256_password') ||
        typeof factor.password !== 'string') {
        this.services.reportError(new TypeError('MySQL additional authentication factors require a supported plugin and password'));
        return false;
      }
      const challenge = randomBytes(20);
      const nextFactor = new BufferWriter()
        .writeUInt8(0x02)
        .writeNullTerminatedString(factor.plugin)
        .writeBytes(challenge)
        .writeUInt8(0)
        .toBuffer();
      await this.channel.writePacket(nextFactor);
      const factorResponse = await this.channel.readPacket();
      if (!await this.verifyPasswordFactor(factor.plugin, factor.password, challenge, factorResponse)) {
        return false;
      }
    }
    return true;
  }

  private async verifyPasswordFactor(
    plugin: string,
    password: string,
    challenge: Buffer,
    response: Buffer,
  ): Promise<boolean> {
    const expectedPasswordBytes = Buffer.from(password, 'utf8');
    if (plugin === 'mysql_native_password') {
      return verifyAuthenticationResponse(plugin, password, challenge, response);
    }
    if (plugin === 'sha256_password') {
      return this.verifySha256Password(expectedPasswordBytes, challenge, response);
    }
    if (plugin !== 'caching_sha2_password') {
      throw new MySqlError(`Unsupported server authentication plugin '${plugin}'`, { code: 'CR_AUTH_PLUGIN_CANNOT_LOAD' });
    }
    // MySQL asks for the password itself when it has no hash to compare with. This server always knows the password, so a wrong
    // response is final, and an empty password needs no further packet.
    if (isEmptyPasswordResponse(response)) return password === '';
    if (password === '' || !verifyAuthenticationResponse(plugin, password, challenge, response)) return false;
    await this.channel.writePacket(Buffer.from([0x01, 0x03]));
    return true;
  }

  private async verifySha256Password(
    expectedPasswordBytes: Buffer,
    challenge: Buffer,
    response: Buffer,
  ): Promise<boolean> {
    if (isEmptyPasswordResponse(response)) {
      return expectedPasswordBytes.length === 0;
    }
    let passwordPacket = response;
    if (!this.secure) {
      const { privateKey, publicKey } = await this.services.getAuthenticationKeys();
      if (response.length === 1 && response[0] === 0x01) {
        await this.channel.writePacket(Buffer.concat([Buffer.from([0x01]), publicKey]));
        passwordPacket = await this.channel.readPacket();
      }
      try {
        const decrypted = decryptSha256PasswordBytes(
          passwordPacket,
          challenge,
          privateKey,
        );
        return constantTimeBufferEqual(expectedPasswordBytes, decrypted);
      } catch {
        return false;
      }
    }

    if (passwordPacket.length !== expectedPasswordBytes.length + 1 || passwordPacket.at(-1) !== 0 ||
      passwordPacket.subarray(0, -1).includes(0)) {
      return false;
    }
    return constantTimeBufferEqual(expectedPasswordBytes, passwordPacket.subarray(0, -1));
  }

  private async handleCommand(packet: Buffer): Promise<boolean> {
    const command = packet[0];
    const body = packet.subarray(1);
    try {
      switch (command) {
        case MySqlCommand.Quit:
          if (body.length !== 0) {
            throw new MySqlProtocolError('COM_QUIT must not contain a payload');
          }
          return false;
        case MySqlCommand.Ping:
          if (body.length !== 0) {
            throw new MySqlProtocolError('COM_PING must not contain a payload');
          }
          await this.sendOk();
          return true;
        case MySqlCommand.Debug:
          if (body.length !== 0) {
            throw new MySqlProtocolError('COM_DEBUG must not contain a payload');
          }
          return await this.handleDebug();
        case MySqlCommand.Statistics:
          if (body.length !== 0) {
            throw new MySqlProtocolError('COM_STATISTICS must not contain a payload');
          }
          await this.channel.writePacket(encodeMySqlString(this.services.getStatistics(), this.characterSet));
          return true;
        case MySqlCommand.InitDb:
          return await this.handleInitDb(body);
        case MySqlCommand.ChangeUser:
          return await this.handleChangeUser(packet);
        case MySqlCommand.ResetConnection:
          if (body.length !== 0) {
            throw new MySqlProtocolError('COM_RESET_CONNECTION must not contain a payload');
          }
          return await this.handleResetConnection();
        case MySqlCommand.Query:
          {
            const query = decodeQueryPacket(
              body,
              hasCapability(this.clientCapabilities, MySqlCapability.QueryAttributes),
              this.options.maxMessageBytes ?? defaultMaximumMessageBytes,
              this.characterSet,
            );
            await this.handleQuery(query.sql, false, [], undefined, query.attributes);
          }
          return true;
        case MySqlCommand.FieldList:
          return await this.handleFieldList(body);
        case MySqlCommand.StmtPrepare:
          await this.handleStatementPrepare(decodeMySqlString(body, this.characterSet));
          return true;
        case MySqlCommand.StmtExecute:
          await this.handleStatementExecute(body);
          return true;
        case MySqlCommand.StmtClose:
          await this.handleStatementClose(body);
          return true;
        case MySqlCommand.StmtFetch:
          await this.handleStatementFetch(body);
          return true;
        case MySqlCommand.StmtSendLongData:
          this.handleStatementLongData(body);
          return true;
        case MySqlCommand.StmtReset:
          await this.handleStatementReset(body);
          return true;
        case MySqlCommand.SetOption: {
          if (body.length !== 2) {
            throw new MySqlProtocolError('COM_SET_OPTION must contain a two-byte option');
          }
          const option = body.readUInt16LE(0);
          if (option === MySqlSetOption.MultiStatementsOn) {
            if (this.options.multiStatements !== true) {
              throw new MySqlError('Multi-statement queries are not supported by this server adapter', { code: 'ER_NOT_SUPPORTED_YET' });
            }
            this.multiStatementsEnabled = true;
          } else if (option === MySqlSetOption.MultiStatementsOff) {
            this.multiStatementsEnabled = false;
          } else {
            throw new MySqlError(`Unsupported COM_SET_OPTION value ${option}`, { code: 'ER_NOT_SUPPORTED_YET' });
          }
          await this.sendCommandEof();
          return true;
        }
        case MySqlCommand.BinlogDump:
          return await this.handleBinlogDump(body, false);
        case MySqlCommand.BinlogDumpGtid:
          return await this.handleBinlogDump(body, true);
        case MySqlCommand.RegisterSlave:
          // Replicas announce themselves before they ask for the binary log. The content is only for the server's own listing.
          if (this.options.replicateBinlog === undefined) throw unknownCommand(command);
          await this.sendOk();
          return true;
        default:
          throw unknownCommand(command);
      }
    } catch (cause) {
      const error = cause instanceof Error ? cause : new Error(String(cause));
      this.services.reportError(error, this.context);
      if (!this.stream.destroyed) {
        await this.sendError(error);
      }
      if (cause instanceof MySqlProtocolError || (cause instanceof MySqlError && cause.fatal)) {
        return false;
      }
      return true;
    }
  }

  private async handleInitDb(body: Buffer): Promise<boolean> {
    if (this.context === undefined) {
      throw new MySqlProtocolError('Command received before authentication');
    }
    if (body.includes(0)) {
      throw new MySqlError('Database name contains a zero byte', { code: 'ER_BAD_DB_ERROR' });
    }
    this.context.database = decodeMySqlString(body, this.characterSet);
    const sessionState = hasCapability(this.clientCapabilities, MySqlCapability.SessionTrack)
      ? this.encodeSchemaSessionState(this.context.database)
      : undefined;
    await this.sendOk(sessionState);
    return true;
  }

  private async handleFieldList(body: Buffer): Promise<boolean> {
    if (this.context === undefined) {
      throw new MySqlProtocolError('Command received before authentication');
    }
    const reader = new BufferReader(body);
    const tableBytes = reader.readNullTerminatedBytes();
    if (tableBytes.length === 0) {
      throw new MySqlProtocolError('COM_FIELD_LIST table name cannot be empty');
    }
    const wildcardBytes = reader.readRemaining();
    const table = decodeMySqlString(tableBytes, this.characterSet);
    const wildcard = decodeMySqlString(wildcardBytes, this.characterSet);
    if (this.context.database.length === 0) {
      throw new MySqlError('No database selected', { code: 'ER_NO_DB_ERROR' });
    }
    const listFields = this.options.listFields;
    if (listFields === undefined) {
      throw new MySqlError('COM_FIELD_LIST is not configured', { code: 'ER_NOT_SUPPORTED_YET' });
    }
    const columns = await listFields({ table, wildcard, context: this.context });
    if (!Array.isArray(columns)) {
      throw new TypeError('listFields must return an array of column definitions');
    }
    for (const column of columns) {
      await this.channel.queuePacket(encodeFieldListColumnDefinition({
        ...column,
        schema: column.schema ?? this.context.database,
        table: column.table ?? table,
        originalTable: column.originalTable ?? column.table ?? table,
      }, column.defaultValue, this.characterSet));
    }
    const terminator = hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)
      ? encodeOkPacket({ statusFlags: this.context.statusFlags }, this.clientCapabilities, 0xfe, this.characterSet)
      : encodeEofPacket(this.context.statusFlags);
    await this.channel.writePacket(terminator);
    return true;
  }

  private async handleDebug(): Promise<boolean> {
    if (this.context === undefined) {
      throw new MySqlProtocolError('Command received before authentication');
    }
    if (this.options.onDebug === undefined) {
      throw new MySqlError('COM_DEBUG is not configured', { code: 'ER_NOT_SUPPORTED_YET' });
    }
    await this.options.onDebug(this.context);
    await this.sendCommandEof();
    return true;
  }

  private async handleChangeUser(packet: Buffer): Promise<boolean> {
    if (this.context === undefined) {
      throw new MySqlProtocolError('Command received before authentication');
    }
    const request = decodeChangeUserCommand(packet, this.clientCapabilities, this.characterSet);
    const authRequest: MySqlAuthenticationRequest = {
      user: request.user,
      database: request.database,
      authPluginName: request.authPluginName,
      secure: this.secure,
      connectionAttributes: request.attributes,
      ...(this.socket.remoteAddress === undefined ? {} : { remoteAddress: this.socket.remoteAddress }),
    };
    let result: Awaited<ReturnType<MySqlConnection['authenticate']>>;
    try {
      result = await this.authenticate(request.authResponse, authRequest);
    } catch (cause) {
      throw new MySqlError('MySQL user change authentication failed', {
        code: 'ER_ACCESS_DENIED_ERROR',
        fatal: true,
        cause,
      });
    }
    if (!result.authenticated) {
      await this.sendError(this.accessDenied(request.user, result.usingPassword));
      return false;
    }

    await this.closeSessionStatements();
    try {
      await this.options.onResetConnection?.(Object.freeze({ ...this.context }));
    } catch (cause) {
      throw new MySqlError('Unable to clear MySQL session state while changing users', {
        code: 'ER_UNKNOWN_ERROR',
        fatal: true,
        cause,
      });
    }
    this.preparedStatements.clear();
    this.pendingLongDataErrors.clear();
    this.pendingLongDataError = undefined;
    this.characterSet = request.characterSet;
    this.context.user = request.user;
    this.context.database = request.database;
    this.context.characterSet = request.characterSet;
    this.context.connectionAttributes = request.attributes;
    this.context.statusFlags = MySqlServerStatus.AutoCommit;
    const sessionState = hasCapability(this.clientCapabilities, MySqlCapability.SessionTrack)
      ? this.encodeSchemaSessionState(request.database)
      : undefined;
    await this.sendOk(sessionState);
    return true;
  }

  private async handleBinlogDump(body: Buffer, gtidMode: boolean): Promise<boolean> {
    if (this.options.replicateBinlog === undefined) {
      await this.sendError(new MySqlError('This MySQL server adapter has no binary log source configured', { code: 'ER_SOURCE_FATAL_ERROR_READING_BINLOG' }));
      return true;
    }

    const request = this.decodeBinlogDumpRequest(body, gtidMode);
    const controller = new AbortController();
    this.activeAbort = controller;
    try {
      const events = await this.options.replicateBinlog({ ...request, signal: controller.signal });
      for await (const input of events) {
        if (controller.signal.aborted || this.closed || this.stream.destroyed) {
          return false;
        }
        const event = Buffer.from(input);
        if (event.length < 19 || event.readUInt32LE(9) !== event.length) {
          throw new MySqlProtocolError('Binary log source yielded an event with an invalid size');
        }
        await this.channel.writePacket(Buffer.concat([Buffer.from([0x00]), event]));
      }
      if (!this.stream.destroyed) {
        if ((request.serverId === 0 && !request.nonBlocking) ||
          (request.nonBlocking && isMariaDbServerVersion(this.options.serverVersion))) {
          await this.channel.writePacket(encodeEofPacket(this.context?.statusFlags ?? MySqlServerStatus.AutoCommit));
        } else {
          await this.sendError(new MySqlError('The configured binary log source has reached its end', { code: 'ER_SOURCE_FATAL_ERROR_READING_BINLOG' }));
        }
      }
      return false;
    } finally {
      if (this.activeAbort === controller) {
        this.activeAbort = undefined;
      }
    }
  }

  private decodeBinlogDumpRequest(body: Buffer, gtidMode: boolean): Omit<MySqlBinlogDumpRequest, 'signal'> {
    const reader = new BufferReader(body);
    if (!gtidMode) {
      const position = BigInt(reader.readUInt32LE());
      const flags = reader.readUInt16LE();
      const serverId = reader.readUInt32LE();
      const fileName = decodeMySqlString(reader.readRemaining(), this.characterSet);
      reader.assertDone();
      if (position < 4n || fileName.includes('\0') || (flags & ~0x0001) !== 0) {
        throw new MySqlProtocolError('COM_BINLOG_DUMP contains invalid position, filename, or flags');
      }
      return { mode: 'position', fileName, position, serverId, flags, nonBlocking: (flags & 1) !== 0 };
    }

    const flags = reader.readUInt16LE();
    const serverId = reader.readUInt32LE();
    const fileNameLength = reader.readUInt32LE();
    const fileName = decodeMySqlString(reader.readBytes(fileNameLength), this.characterSet);
    const position = reader.readBigUInt64LE();
    const hasGtidFlag = (flags & 0x0004) !== 0;
    const hasGtidSet = hasGtidFlag || reader.remaining > 0;
    const gtidSet = hasGtidSet
      ? formatGtidSet(decodeGtidSet(reader.readBytes(reader.readUInt32LE())))
      : undefined;
    if (position < 4n || fileName.includes('\0') || (flags & ~0x0007) !== 0) {
      throw new MySqlProtocolError('COM_BINLOG_DUMP_GTID contains invalid position, filename, or flags');
    }
    return {
      mode: hasGtidSet ? 'gtid' : 'position',
      fileName,
      position,
      serverId,
      flags,
      nonBlocking: (flags & 1) !== 0,
      ...(gtidSet === undefined ? {} : { gtidSet }),
    };
  }

  private async handleResetConnection(): Promise<boolean> {
    await this.closeSessionStatements();
    if (this.context !== undefined) {
      await this.options.onResetConnection?.(Object.freeze({ ...this.context }));
    }
    this.preparedStatements.clear();
    this.pendingLongDataErrors.clear();
    this.pendingLongDataError = undefined;
    if (this.context !== undefined) {
      this.characterSet = this.options.characterSet ?? 45;
      this.context.characterSet = this.characterSet;
      this.context.statusFlags = MySqlServerStatus.AutoCommit;
    }
    await this.sendOk();
    return true;
  }

  private async closeSessionStatements(): Promise<void> {
    for (const statement of this.preparedStatements.values()) {
      await this.closeStatementCursor(statement);
      this.clearStatementLongData(statement);
    }
  }

  private async handleQuery(
    sql: string,
    prepared: boolean,
    parameters: readonly MySqlParameterValue[] = [],
    cursorStatement?: PreparedServerStatement,
    attributes: readonly MySqlQueryAttribute[] = [],
  ): Promise<void> {
    if (this.context === undefined) {
      throw new MySqlProtocolError('Command received before authentication');
    }
    this.services.recordQuery();
    // A client stops a statement by sending KILL QUERY on another connection. Other forms of KILL reach `execute`.
    const kill = sql.length > 100 ? null : /^\s*KILL\s+QUERY\s+(\d+)\s*;?\s*$/i.exec(sql);
    if (kill !== null && this.services.killQuery(Number(kill[1]), this.context.user)) {
      await this.sendOk();
      return;
    }
    const input: MySqlQueryInput = prepared
      ? { mode: 'prepared', sql, parameters, ...(attributes.length === 0 ? {} : { attributes }) }
      : { mode: 'query', sql, parameters: [], ...(attributes.length === 0 ? {} : { attributes }) };
    const initialCharacterSet = this.characterSet;
    const resultCharacterSets = mayChangeSession(sql, this.multiStatementsEnabled)
      ? parseSetNamesCharacterSets(
          sql,
          initialCharacterSet,
          this.options.characterSet ?? 45,
          this.options.serverVersion ?? '8.4.0-mysql-protocol',
        )
      : [];
    const controller = new AbortController();
    this.activeAbort = controller;
    let localInfileTask: Promise<void> | undefined;
    let executionCallbackActive = true;
    const requestLocalInfile = this.options.allowLocalInfile === true &&
      hasCapability(this.clientCapabilities, MySqlCapability.LocalFiles)
      ? (filename: string, onChunk: MySqlLocalInfileChunkHandler): Promise<void> => {
          if (!executionCallbackActive) {
            return Promise.reject(new MySqlError('LOCAL INFILE must be requested during query execution', { code: 'CR_COMMANDS_OUT_OF_SYNC' }));
          }
          if (localInfileTask !== undefined) {
            return Promise.reject(new MySqlError('A query can request LOCAL INFILE only once', { code: 'ER_NOT_SUPPORTED_YET' }));
          }
          localInfileTask = this.requestLocalInfile(filename, onChunk);
          return localInfileTask;
        }
      : undefined;
    try {
      const execution: MySqlQueryExecution = {
        input,
        context: this.context,
        signal: controller.signal,
        foundRowsRequested: hasCapability(this.clientCapabilities, MySqlCapability.FoundRows),
        multiStatementsEnabled: this.multiStatementsEnabled,
        ...(requestLocalInfile === undefined ? {} : { requestLocalInfile }),
      };
      let result: MySqlQueryResultSet | readonly MySqlQueryResultSet[];
      try {
        result = await this.options.execute(execution);
      } catch (cause) {
        executionCallbackActive = false;
        await localInfileTask?.catch(() => undefined);
        throw cause;
      }
      executionCallbackActive = false;
      await localInfileTask;
      const finalCharacterSet = resultCharacterSets.at(-1) ?? initialCharacterSet;
      if (finalCharacterSet !== this.characterSet) {
        this.characterSet = finalCharacterSet;
        this.context.characterSet = finalCharacterSet;
      }
      await this.sendQueryResults(
        result,
        prepared,
        cursorStatement === undefined ? undefined : { statement: cursorStatement, controller },
        resultCharacterSets,
        initialCharacterSet,
      );
    } catch (cause) {
      const { signal } = controller;
      throw signal.aborted && signal.reason instanceof MySqlError ? signal.reason : cause;
    } finally {
      if (this.activeAbort === controller) {
        this.activeAbort = undefined;
      }
    }
  }

  private async requestLocalInfile(filename: string, onChunk: MySqlLocalInfileChunkHandler): Promise<void> {
    if (typeof filename !== 'string' || filename.length === 0 || filename.includes('\0')) {
      throw new TypeError('LOCAL INFILE filename must be non-empty and contain no zero byte');
    }
    if (typeof onChunk !== 'function') {
      throw new TypeError('LOCAL INFILE chunk handler must be a function');
    }
    const request = Buffer.concat([Buffer.from([0xfb]), encodeMySqlString(filename, this.characterSet)]);
    await this.channel.writePacket(request);
    let failed = false;
    let failure: unknown;
    for (;;) {
      const packet = await this.channel.readPacket();
      if (packet.length === 0) {
        break;
      }
      if (!failed) {
        try {
          await onChunk(packet);
        } catch (cause) {
          failed = true;
          failure = cause;
        }
      }
    }
    if (failed) {
      throw failure instanceof Error ? failure : new Error(String(failure));
    }
  }

  private async handleStatementPrepare(sql: string): Promise<void> {
    if (this.context === undefined) {
      throw new MySqlProtocolError('Command received before authentication');
    }
    if (sql.includes('\0')) {
      throw new MySqlProtocolError('Prepared statement text contains a zero byte');
    }
    const description: MySqlStatementDescription = await this.options.describe?.({ sql, context: this.context }) ?? {};
    const parameterCount = description.parameterTypes?.length ?? countPlaceholders(
      sql,
      this.options.serverVersion ?? '8.4.0-mysql-protocol',
      this.characterSet,
    );
    if (parameterCount > 0xffff) {
      throw new MySqlError('Prepared statement exceeds the protocol parameter limit', { code: 'ER_PS_MANY_PARAM' });
    }
    const parameterDefinitions: ColumnDefinitionOptions[] = Array.from({ length: parameterCount }, (_, index) => ({
      name: `?${index + 1}`,
      type: description.parameterTypes?.[index] ?? MySqlColumnType.VarString,
    }));
    const columns: readonly ColumnDefinitionOptions[] = description.columns ?? [];
    if (columns.length > 0xffff) {
      throw new MySqlError('Prepared statement exceeds the protocol column limit', { code: 'ER_TOO_MANY_FIELDS' });
    }
    const id = this.allocateStatementId();
    this.pendingLongDataErrors.delete(id);
    const statement: PreparedServerStatement = {
      id,
      sql,
      parameterCount,
      parameterDefinitions,
      columns,
      parameterTypes: undefined,
      parameterMetadata: undefined,
      longDataBytes: 0,
      longData: new Map(),
      cursor: undefined,
    };
    this.preparedStatements.set(id, statement);
    const response = new BufferWriter()
      .writeUInt8(0x00)
      .writeUInt32LE(id)
      .writeUInt16LE(columns.length)
      .writeUInt16LE(parameterCount)
      .writeUInt8(0)
      .writeUInt16LE(0);
    if (hasCapability(this.clientCapabilities, MySqlCapability.OptionalResultsetMetadata)) {
      response.writeUInt8(MySqlResultsetMetadata.Full);
    }
    await this.channel.queuePacket(response.toBuffer());
    for (const parameter of parameterDefinitions) {
      await this.channel.queuePacket(encodeColumnDefinition(parameter, this.characterSet));
    }
    if (parameterDefinitions.length > 0 && !hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)) {
      await this.channel.queuePacket(encodeEofPacket(this.context.statusFlags));
    }
    for (const column of columns) {
      await this.channel.queuePacket(encodeColumnDefinition(column, this.characterSet));
    }
    if (columns.length > 0 && !hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)) {
      await this.channel.queuePacket(encodeEofPacket(this.context.statusFlags));
    }
    await this.channel.flushPackets();
  }

  private allocateStatementId(): number {
    if (this.preparedStatements.size >= 0xffff_ffff) {
      throw new MySqlError('All prepared statement identifiers are in use', { code: 'ER_MAX_PREPARED_STMT_COUNT_REACHED' });
    }
    const firstId = this.nextStatementId;
    do {
      const id = this.nextStatementId;
      this.nextStatementId = id === 0xffff_ffff ? 1 : id + 1;
      if (!this.preparedStatements.has(id)) {
        return id;
      }
    } while (this.nextStatementId !== firstId);
    throw new MySqlError('All prepared statement identifiers are in use', { code: 'ER_MAX_PREPARED_STMT_COUNT_REACHED' });
  }

  private async handleStatementExecute(body: Buffer): Promise<void> {
    const statementId = body.length >= 4 ? body.readUInt32LE(0) : -1;
    let pendingLongDataError = this.pendingLongDataErrors.get(statementId);
    if (pendingLongDataError !== undefined) {
      this.pendingLongDataErrors.delete(statementId);
    } else {
      pendingLongDataError = this.pendingLongDataError;
      this.pendingLongDataError = undefined;
    }
    const statement = this.preparedStatements.get(statementId);
    if (statement === undefined) {
      throw pendingLongDataError ?? new MySqlError(`Unknown prepared statement ${statementId}`, { code: 'ER_UNKNOWN_STMT_HANDLER' });
    }
    if (pendingLongDataError !== undefined) {
      this.clearStatementLongData(statement);
      throw pendingLongDataError;
    }
    const longDataIndexes = new Set(statement.longData.keys());
    let decoded: ReturnType<typeof decodeStatementExecute>;
    try {
      decoded = decodeStatementExecute(
        body,
        statement.parameterCount,
        statement.parameterTypes,
        longDataIndexes,
        this.options.maxMessageBytes ?? defaultMaximumMessageBytes,
        this.characterSet,
        hasCapability(this.clientCapabilities, MySqlCapability.QueryAttributes),
        statement.parameterMetadata,
      );
    } catch (cause) {
      this.clearStatementLongData(statement);
      throw cause;
    }
    if (decoded.statementId !== statement.id) {
      throw new MySqlProtocolError('Prepared execute statement ID changed while decoding');
    }
    const cursorType = decoded.flags & 0x07;
    if ((decoded.flags & ~0x09) !== 0 || (cursorType !== 0 && cursorType !== MySqlCursorType.ReadOnly)) {
      this.clearStatementLongData(statement);
      throw new MySqlError('Unsupported prepared statement cursor type', { code: 'ER_NOT_SUPPORTED_YET' });
    }
    if (decoded.iterationCount !== 1) {
      this.clearStatementLongData(statement);
      throw new MySqlProtocolError('COM_STMT_EXECUTE iteration count must be 1');
    }
    await this.closeStatementCursor(statement);
    statement.parameterTypes = decoded.parameterTypes;
    statement.parameterMetadata = decoded.parameterMetadata;
    const parameters = [...decoded.parameters];
    for (const [index, longData] of statement.longData) {
      if (index >= parameters.length) {
        this.clearStatementLongData(statement);
        throw new MySqlProtocolError('Long data parameter index exceeds the prepared statement parameter count');
      }
      const parameterType = decoded.parameterTypes[index]?.type;
      if (parameterType === undefined || parameterType < MySqlColumnType.TinyBlob || parameterType > MySqlColumnType.String) {
        this.clearStatementLongData(statement);
        throw new MySqlError('Incorrect arguments to mysqld_stmt_execute', { code: 'ER_WRONG_ARGUMENTS' });
      }
      const value = Buffer.concat(longData.chunks, longData.length);
      parameters[index] = parameterType === MySqlColumnType.VarString || parameterType === MySqlColumnType.String
        ? decodeMySqlString(value, this.characterSet)
        : value;
    }
    this.clearStatementLongData(statement);
    await this.handleQuery(statement.sql, true, parameters, cursorType === MySqlCursorType.ReadOnly ? statement : undefined, decoded.attributes);
  }

  private async handleStatementClose(body: Buffer): Promise<void> {
    if (body.length !== 4) {
      throw new MySqlProtocolError('COM_STMT_CLOSE has an invalid payload length');
    }
    const statementId = body.readUInt32LE(0);
    const statement = this.preparedStatements.get(statementId);
    if (statement !== undefined) {
      await this.closeStatementCursor(statement);
      this.clearStatementLongData(statement);
    }
    this.preparedStatements.delete(statementId);
    this.pendingLongDataErrors.delete(statementId);
  }

  private async handleStatementFetch(body: Buffer): Promise<void> {
    if (body.length !== 8) {
      throw new MySqlProtocolError('COM_STMT_FETCH has an invalid payload length');
    }
    const statementId = body.readUInt32LE(0);
    const rowLimit = body.readUInt32LE(4);
    const statement = this.preparedStatements.get(statementId);
    if (statement === undefined) {
      throw new MySqlError(`Unknown prepared statement ${statementId}`, { code: 'ER_UNKNOWN_STMT_HANDLER' });
    }
    const cursor = statement.cursor;
    if (cursor === undefined) {
      throw new MySqlError('Prepared statement cursor is not open', { code: 'ER_SP_CURSOR_ALREADY_OPEN' });
    }

    let lastRowSent = false;
    const { signal } = cursor.controller;
    const throwIfInterrupted = (): void => {
      if (!signal.aborted) return;
      throw signal.reason instanceof MySqlError ? signal.reason : new MySqlError('Query execution was interrupted', { code: 'ER_QUERY_INTERRUPTED' });
    };
    this.activeAbort = cursor.controller;
    try {
      for (let index = 0; index < rowLimit; index += 1) {
        throwIfInterrupted();
        const next = await cursor.iterator.next();
        throwIfInterrupted();
        if (next.done) {
          lastRowSent = true;
          break;
        }
        if (next.value.length !== cursor.columns.length) {
          throw new MySqlProtocolError('Query result row does not match its column description');
        }
        const sent = this.channel.queuePacket(encodeBinaryRow(next.value, cursor.columns, this.characterSet));
        if (sent !== undefined) await sent;
      }
      const statusFlags = (cursor.statusFlags & ~(MySqlServerStatus.CursorExists | MySqlServerStatus.LastRowSent | MySqlServerStatus.MoreResultsExists)) |
        (lastRowSent ? MySqlServerStatus.LastRowSent : MySqlServerStatus.CursorExists);
      const terminator = hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)
        ? encodeOkPacket({ statusFlags, warningCount: cursor.warningCount }, this.clientCapabilities, 0xfe, this.characterSet)
        : encodeEofPacket(statusFlags, cursor.warningCount);
      await this.channel.writePacket(terminator);
      if (this.context !== undefined) this.context.statusFlags = statusFlags;
      if (lastRowSent) {
        statement.cursor = undefined;
      }
    } catch (cause) {
      await this.closeStatementCursor(statement);
      throw signal.aborted && signal.reason instanceof MySqlError ? signal.reason : cause;
    } finally {
      if (this.activeAbort === cursor.controller) this.activeAbort = undefined;
    }
  }

  private handleStatementLongData(body: Buffer): void {
    if (body.length < 6) {
      const statementId = body.length >= 4 ? body.readUInt32LE(0) : undefined;
      this.recordLongDataError(statementId, new MySqlError('COM_STMT_SEND_LONG_DATA has an invalid payload length', { code: 'ER_WRONG_ARGUMENTS' }));
      return;
    }
    const statementId = body.readUInt32LE(0);
    const parameterId = body.readUInt16LE(4);
    if (this.pendingLongDataErrors.has(statementId)) {
      return;
    }
    const statement = this.preparedStatements.get(statementId);
    if (statement === undefined) {
      return;
    }
    if (parameterId >= statement.parameterCount) {
      this.recordLongDataError(statementId, new MySqlError('Long data parameter index exceeds the prepared statement parameter count', { code: 'ER_WRONG_ARGUMENTS' }));
      return;
    }
    // Copied, because a small part would otherwise keep the whole block it arrived in.
    const data = Buffer.from(body.subarray(6));
    const longData = statement.longData.get(parameterId) ?? { chunks: [], length: 0 };
    const maxLongDataBytes = this.options.maxLongDataBytes ?? this.options.maxMessageBytes ?? defaultMaximumMessageBytes;
    if (this.pendingLongDataBytes + data.length > maxLongDataBytes) {
      this.recordLongDataError(statementId, new MySqlError('Staged prepared statement data exceeds maxLongDataBytes', { code: 'ER_NET_PACKET_TOO_LARGE', fatal: true }));
      return;
    }
    if (data.length > 0) {
      longData.chunks.push(data);
      longData.length += data.length;
      statement.longDataBytes += data.length;
      this.pendingLongDataBytes += data.length;
    }
    statement.longData.set(parameterId, longData);
  }

  private recordLongDataError(statementId: number | undefined, error: MySqlError): void {
    if (statementId === undefined) {
      this.pendingLongDataError ??= error;
      return;
    }
    if (!this.preparedStatements.has(statementId)) {
      return;
    }
    if (!this.pendingLongDataErrors.has(statementId)) {
      this.pendingLongDataErrors.set(statementId, error);
      const statement = this.preparedStatements.get(statementId);
      if (statement !== undefined) {
        this.clearStatementLongData(statement);
      }
    }
  }

  private async handleStatementReset(body: Buffer): Promise<void> {
    if (body.length !== 4) {
      throw new MySqlProtocolError('COM_STMT_RESET has an invalid payload length');
    }
    const statementId = body.readUInt32LE(0);
    const statement = this.preparedStatements.get(statementId);
    if (statement === undefined) {
      throw new MySqlError('Unknown prepared statement', { code: 'ER_UNKNOWN_STMT_HANDLER' });
    }
    await this.closeStatementCursor(statement);
    this.clearStatementLongData(statement);
    this.pendingLongDataErrors.delete(statementId);
    await this.sendOk();
  }

  private clearStatementLongData(statement: PreparedServerStatement): void {
    this.pendingLongDataBytes = Math.max(0, this.pendingLongDataBytes - statement.longDataBytes);
    statement.longDataBytes = 0;
    statement.longData.clear();
  }

  private async closeStatementCursor(statement: PreparedServerStatement): Promise<void> {
    const cursor = statement.cursor;
    if (cursor === undefined) {
      return;
    }
    statement.cursor = undefined;
    cursor.controller.abort(new Error('Prepared statement cursor closed'));
    if (this.activeAbort === cursor.controller) this.activeAbort = undefined;
    if (this.context !== undefined) {
      this.context.statusFlags &= ~(MySqlServerStatus.CursorExists | MySqlServerStatus.LastRowSent);
    }
    try {
      await cursor.iterator.return?.();
    } catch (cause) {
      this.services.reportError(cause instanceof Error ? cause : new Error(String(cause)), this.context);
    }
  }

  private async sendQueryResults(
    resultInput: MySqlQueryResultSet | readonly MySqlQueryResultSet[],
    binary: boolean,
    cursorRequest?: { readonly statement: PreparedServerStatement; readonly controller: AbortController },
    resultCharacterSets: readonly number[] = [],
    initialCharacterSet = this.characterSet,
  ): Promise<void> {
    const results: readonly MySqlQueryResultSet[] = Array.isArray(resultInput) ? resultInput : [resultInput as MySqlQueryResultSet];
    if (results.length === 0) {
      await this.sendOk();
      return;
    }
    const clientHandlesMultipleResults = binary
      ? hasCapability(this.clientCapabilities, MySqlCapability.PsMultiResults)
      : hasCapability(this.clientCapabilities, MySqlCapability.MultiResults) ||
        hasCapability(this.clientCapabilities, MySqlCapability.MultiStatements) ||
        this.multiStatementsEnabled;
    if (results.length > 1 && !clientHandlesMultipleResults) {
      throw new MySqlError('Client did not negotiate multiple result sets', { code: 'ER_NOT_SUPPORTED_YET' });
    }
    let outputCharacterSet = initialCharacterSet;
    const finalCharacterSet = this.characterSet;
    try {
      for (let resultIndex = 0; resultIndex < results.length; resultIndex += 1) {
        const result = results[resultIndex];
        if (result === undefined) {
          throw new MySqlProtocolError('Query callback returned an empty result slot');
        }
        const resultCharacterSet = resultCharacterSets[resultIndex];
        if (resultCharacterSet !== undefined) outputCharacterSet = resultCharacterSet;
        this.characterSet = outputCharacterSet;
        const columns = result.columns ?? [];
        if (columns.length > 0xffff) {
          throw new MySqlError('Query result exceeds the protocol column limit', { code: 'ER_TOO_MANY_FIELDS' });
        }
        const metadataAvailable = !hasCapability(this.clientCapabilities, MySqlCapability.OptionalResultsetMetadata) ||
          result.metadataAvailable !== false;
        if (binary && !metadataAvailable) {
          throw new MySqlError('Prepared results require full column metadata', { code: 'ER_NOT_SUPPORTED_YET' });
        }
        const statusFlags = ((result.statusFlags ?? this.context?.statusFlags ?? MySqlServerStatus.AutoCommit) &
          ~(MySqlServerStatus.MoreResultsExists | MySqlServerStatus.SessionStateChanged)) |
          (resultIndex < results.length - 1 ? MySqlServerStatus.MoreResultsExists : 0);
        const sessionState = hasCapability(this.clientCapabilities, MySqlCapability.SessionTrack)
          ? result.sessionState
          : undefined;
        if (columns.length === 0) {
          if (result.rows !== undefined) {
            if (!Array.isArray(result.rows)) {
              const iterator = (result.rows as AsyncIterable<unknown>)[Symbol.asyncIterator]();
              const first = await iterator.next();
              if (!first.done) {
                await iterator.return?.();
                throw new MySqlProtocolError('Query result rows require a column description');
              }
            } else if (result.rows.length !== 0) {
              throw new MySqlProtocolError('Query result rows require a column description');
            }
          }
          await this.channel.writePacket(encodeOkPacket({
            affectedRows: toBigInt(result.affectedRows ?? 0),
            lastInsertId: toBigInt(result.insertId ?? 0),
            statusFlags,
            warningCount: result.warningCount ?? 0,
            info: result.info ?? '',
            ...(sessionState === undefined ? {} : { sessionState }),
          }, this.clientCapabilities, 0x00, this.characterSet));
          if (this.context !== undefined) this.context.statusFlags = statusFlags;
          continue;
        }
        const resultsetHeader = new BufferWriter();
        resultsetHeader.writeLengthEncodedInteger(columns.length);
        if (hasCapability(this.clientCapabilities, MySqlCapability.OptionalResultsetMetadata)) {
          resultsetHeader.writeUInt8(metadataAvailable ? MySqlResultsetMetadata.Full : MySqlResultsetMetadata.None);
        }
        await this.channel.writePacket(resultsetHeader.toBuffer());
        if (metadataAvailable) {
          for (const column of columns) {
            await this.channel.queuePacket(encodeColumnDefinition(column, this.characterSet));
          }
        }
        if (!hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)) {
          await this.channel.queuePacket(encodeEofPacket(statusFlags, result.warningCount ?? 0));
        }
        if (cursorRequest !== undefined && results.length === 1) {
          const rows = result.rows ?? [];
          const iterator = toAsyncIterable(rows)[Symbol.asyncIterator]();
          const cursorStatusFlags = (statusFlags & ~(MySqlServerStatus.CursorExists | MySqlServerStatus.LastRowSent | MySqlServerStatus.MoreResultsExists)) |
            MySqlServerStatus.CursorExists;
          cursorRequest.statement.cursor = {
            iterator,
            columns,
            warningCount: result.warningCount ?? 0,
            statusFlags: statusFlags & ~(MySqlServerStatus.CursorExists | MySqlServerStatus.LastRowSent | MySqlServerStatus.MoreResultsExists),
            controller: cursorRequest.controller,
          };
          const terminator = hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)
            ? encodeOkPacket({
                statusFlags: cursorStatusFlags,
                warningCount: result.warningCount ?? 0,
                ...(sessionState === undefined ? {} : { sessionState }),
              }, this.clientCapabilities, 0xfe, this.characterSet)
            : encodeEofPacket(cursorStatusFlags, result.warningCount ?? 0);
          await this.channel.writePacket(terminator);
          if (this.context !== undefined) this.context.statusFlags = cursorStatusFlags;
          return;
        }
        await this.sendRows(result.rows ?? [], columns, binary);
        const terminator = hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)
          ? encodeOkPacket({
              statusFlags,
              warningCount: result.warningCount ?? 0,
              ...(sessionState === undefined ? {} : { sessionState }),
            }, this.clientCapabilities, 0xfe, this.characterSet)
          : encodeEofPacket(statusFlags, result.warningCount ?? 0);
        await this.channel.queuePacket(terminator);
        await this.channel.flushPackets();
        if (this.context !== undefined) this.context.statusFlags = statusFlags;
      }
    } finally {
      this.characterSet = finalCharacterSet;
    }
  }

  /** Sends rows in blocks. Waits only when a block is on its way, or for a source that delivers rows over time. */
  private async sendRows(
    rows: readonly MySqlQueryRow[] | AsyncIterable<MySqlQueryRow>,
    columns: readonly ColumnDefinitionOptions[],
    binary: boolean,
  ): Promise<void> {
    const signal = this.activeAbort?.signal;
    const send = (row: MySqlQueryRow): Promise<void> | undefined => {
      if (signal?.aborted === true) throw signal.reason;
      if (row.length !== columns.length) {
        throw new MySqlProtocolError('Query result row does not match its column description');
      }
      return this.channel.queuePacket(binary
        ? encodeBinaryRow(row, columns, this.characterSet)
        : encodeTextRow(row, this.characterSet, columns));
    };
    if (Array.isArray(rows)) {
      for (const row of rows as readonly MySqlQueryRow[]) {
        const sent = send(row);
        if (sent !== undefined) await sent;
      }
      return;
    }
    for await (const row of rows as AsyncIterable<MySqlQueryRow>) {
      const sent = send(row);
      if (sent !== undefined) await sent;
    }
  }

  private async sendOk(sessionState?: Buffer): Promise<void> {
    await this.channel.writePacket(encodeOkPacket({
      statusFlags: this.context?.statusFlags ?? MySqlServerStatus.AutoCommit,
      ...(sessionState === undefined ? {} : { sessionState }),
    }, this.clientCapabilities, 0x00, this.characterSet));
  }

  private async sendCommandEof(): Promise<void> {
    const statusFlags = this.context?.statusFlags ?? MySqlServerStatus.AutoCommit;
    const packet = hasCapability(this.clientCapabilities, MySqlCapability.DeprecateEof)
      ? encodeOkPacket({ statusFlags }, this.clientCapabilities, 0xfe, this.characterSet)
      : encodeEofPacket(statusFlags);
    await this.channel.writePacket(packet);
  }

  private encodeSchemaSessionState(database: string): Buffer {
    const value = new BufferWriter().writeLengthEncodedBytes(encodeMySqlString(database, this.characterSet)).toBuffer();
    return new BufferWriter()
      .writeUInt8(0x01)
      .writeLengthEncodedBytes(value)
      .toBuffer();
  }

  private async sendError(cause: Error): Promise<void> {
    const error = cause instanceof MySqlError
      ? cause
      : new MySqlError('Internal server error', { cause });
    await this.channel.writePacket(encodeErrorPacket(error, this.clientCapabilities, this.characterSet));
  }

  private serverCapabilities(): number {
    let capabilities = MySqlCapability.LongPassword |
      MySqlCapability.FoundRows |
      MySqlCapability.LongFlag |
      MySqlCapability.ConnectWithDb |
      MySqlCapability.Protocol41 |
      MySqlCapability.Transactions |
      MySqlCapability.SecureConnection |
      MySqlCapability.MultiResults |
      MySqlCapability.PsMultiResults |
      MySqlCapability.PluginAuth |
      MySqlCapability.ConnectAttrs |
      MySqlCapability.PluginAuthLenencClientData |
      MySqlCapability.DeprecateEof |
      MySqlCapability.QueryAttributes |
      MySqlCapability.SessionTrack |
      MySqlCapability.OptionalResultsetMetadata;
    if (this.options.allowLocalInfile === true) {
      capabilities |= MySqlCapability.LocalFiles;
    }
    if (this.options.multiStatements === true) {
      capabilities |= MySqlCapability.MultiStatements;
    }
    if (this.options.compression === 'zlib' || this.options.compression === 'auto') {
      capabilities |= MySqlCapability.Compress;
    }
    if (this.options.compression === 'zstd' || this.options.compression === 'auto') {
      capabilities |= MySqlCapability.ZstdCompressionAlgorithm;
    }
    if (this.services.secureContext !== undefined) {
      capabilities |= MySqlCapability.Ssl;
    }
    if (this.options.authentication.mode === 'password' && this.options.authentication.getAdditionalFactors !== undefined) {
      capabilities |= MySqlCapability.MultiFactorAuthentication;
    }
    return capabilities >>> 0;
  }

  private serverAuthPlugin(): string {
    return this.options.authentication.mode === 'password'
      ? this.options.authentication.plugin ?? this.options.authPluginName ?? 'caching_sha2_password'
      : this.options.authPluginName ?? 'caching_sha2_password';
  }
}

function unknownCommand(command: number | undefined): MySqlError {
  return new MySqlError(`Unknown command ${command ?? -1}`, { code: 'ER_UNKNOWN_COM_ERROR' });
}

function countPlaceholders(sql: string, serverVersion: string, characterSet: number): number {
  const mariaDb = isMariaDbServerVersion(serverVersion);
  const serverVersionId = getSqlServerVersionId(serverVersion, mariaDb);

  const countRange = (start: number, end: number, noBackslashEscapes: boolean, ansiQuotes: boolean): number => {
    let count = 0;
    let quote: '\'' | '"' | '`' | undefined;
    let lineComment = false;
    for (let index = start; index < end; index += 1) {
      const character = sql[index];
      const next = sql[index + 1];
      if (lineComment) {
        if (character === '\n' || character === '\r') lineComment = false;
        continue;
      }
      if (quote !== undefined) {
        if (character === '\\' && quote !== '`' && !noBackslashEscapes && !(quote === '"' && ansiQuotes)) {
          index += 1;
        } else if (character === quote) {
          if (next === quote) index += 1;
          else quote = undefined;
        }
        continue;
      }
      if (character === '/' && next === '*') {
        const executableBodyStart = getExecutableCommentBodyStart(sql, index, serverVersionId, mariaDb, characterSet);
        const commentEnd = executableBodyStart === undefined
          ? sql.indexOf('*/', index + 2)
          : findExecutableCommentEnd(sql, executableBodyStart, noBackslashEscapes, ansiQuotes, characterSet);
        if (commentEnd < 0 || commentEnd >= end) {
          throw new MySqlError('Prepared statement contains an unterminated comment', { code: 'ER_PARSE_ERROR' });
        }
        if (executableBodyStart !== undefined) {
          count += countRange(executableBodyStart, commentEnd, noBackslashEscapes, ansiQuotes);
        }
        index = commentEnd + 1;
      } else if (character === '-' && next === '-' && isSqlWhitespaceOrControl(sql[index + 2], characterSet)) {
        lineComment = true;
        index += 1;
      } else if (character === '#') {
        lineComment = true;
      } else if (character === '\'' || character === '"' || character === '`') {
        quote = character;
      } else if (character === '?' && !isSqlIdentifierCharacter(next, characterSet)) {
        count += 1;
      }
    }
    if (quote !== undefined) {
      throw new MySqlError('Prepared statement contains an unterminated quote', { code: 'ER_PARSE_ERROR' });
    }
    return count;
  };

  const counts: number[] = [];
  const errors: MySqlError[] = [];
  for (const ansiQuotes of [false, true]) {
    for (const noBackslashEscapes of [false, true]) {
      try {
        counts.push(countRange(0, sql.length, noBackslashEscapes, ansiQuotes));
      } catch (cause) {
        if (!(cause instanceof MySqlError)) throw cause;
        errors.push(cause);
      }
    }
  }
  const count = counts[0];
  if (count === undefined) {
    throw errors[0] ?? new MySqlError('Unable to count prepared statement parameters', { code: 'ER_PARSE_ERROR' });
  }
  if (counts.length !== 4 || counts.some((candidate) => candidate !== count)) {
    throw new MySqlError(
      'Prepared statement parameter count depends on sql_mode; return parameterTypes from describe for this SQL',
      { code: 'ER_UNSUPPORTED_PS' },
    );
  }
  return count;
}

function isMariaDbServerVersion(serverVersion: string | undefined): boolean {
  return /MariaDB|-maria-/i.test(serverVersion ?? '');
}

function getExecutableCommentBodyStart(
  sql: string,
  commentStart: number,
  serverVersionId: number | undefined,
  mariaDb: boolean,
  characterSet: number,
): number | undefined {
  const mariaDbComment = sql.startsWith('/*M!', commentStart);
  if (mariaDbComment ? !mariaDb : !sql.startsWith('/*!', commentStart)) {
    return undefined;
  }

  const markerLength = mariaDbComment ? 4 : 3;
  const versionStart = commentStart + markerLength;
  if (!isAsciiDigit(sql[versionStart])) {
    return versionStart;
  }

  let digitCount = 0;
  while (isAsciiDigit(sql[versionStart + digitCount])) digitCount += 1;
  if (digitCount < 5 || serverVersionId === undefined) {
    return undefined;
  }

  let versionLength = 5;
  if (digitCount >= 6 && isSqlWhitespaceOrControl(sql[versionStart + 6], characterSet)) {
    versionLength = 6;
  }
  const minimumVersion = Number(sql.slice(versionStart, versionStart + versionLength));
  if (!mariaDbComment && mariaDb && minimumVersion >= 50_700 && minimumVersion <= 99_999) {
    return undefined;
  }
  return minimumVersion <= serverVersionId ? versionStart + versionLength : undefined;
}

function findExecutableCommentEnd(
  sql: string,
  bodyStart: number,
  noBackslashEscapes: boolean,
  ansiQuotes: boolean,
  characterSet: number,
): number {
  let commentDepth = 1;
  let quote: '\'' | '"' | '`' | undefined;
  let lineComment = false;
  for (let index = bodyStart; index < sql.length; index += 1) {
    const character = sql[index];
    const next = sql[index + 1];
    if (lineComment) {
      if (character === '\n' || character === '\r') lineComment = false;
      continue;
    }
    if (commentDepth > 1) {
      if (character === '/' && next === '*') {
        commentDepth += 1;
        index += 1;
      } else if (character === '*' && next === '/') {
        commentDepth -= 1;
        index += 1;
      }
      continue;
    }
    if (quote !== undefined) {
      if (character === '\\' && quote !== '`' && !noBackslashEscapes && !(quote === '"' && ansiQuotes)) {
        index += 1;
      } else if (character === quote) {
        if (next === quote) index += 1;
        else quote = undefined;
      }
    } else if (character === '/' && next === '*') {
      commentDepth += 1;
      index += 1;
    } else if (character === '*' && next === '/') {
      return index;
    } else if (character === '-' && next === '-' && isSqlWhitespaceOrControl(sql[index + 2], characterSet)) {
      lineComment = true;
      index += 1;
    } else if (character === '#') {
      lineComment = true;
    } else if (character === '\'' || character === '"' || character === '`') {
      quote = character;
    }
  }
  return -1;
}

function getSqlServerVersionId(serverVersion: string, mariaDb: boolean): number | undefined {
  const versionString = mariaDb
    ? serverVersion.replace(/^5\.5\.5-(?=\d+\.\d+)/i, '')
    : serverVersion;
  const match = /(\d+)\.(\d+)(?:\.(\d+))?/.exec(versionString);
  if (match === null) return undefined;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  const patch = Number(match[3] ?? 0);
  if ([major, minor, patch].some((part) => !Number.isSafeInteger(part) || part < 0 || part >= 100)) {
    return undefined;
  }
  return major * 10_000 + minor * 100 + patch;
}

function isAsciiDigit(value: string | undefined): boolean {
  return value !== undefined && value >= '0' && value <= '9';
}

// These ranges follow MySQL's latin1 ctype identifier flags.
const latin1IdentifierByteRanges = [
  [0x83, 0x83],
  [0x8a, 0x8a],
  [0x8c, 0x8c],
  [0x8e, 0x8e],
  [0x9a, 0x9a],
  [0x9c, 0x9c],
  [0x9e, 0x9f],
  [0xc0, 0xd6],
  [0xd8, 0xf6],
  [0xf8, 0xff],
] as const;

function isSqlIdentifierCharacter(value: string | undefined, characterSet: number): boolean {
  if (value === undefined) return false;
  const code = value.codePointAt(0) ?? 0;
  if ((code >= 0x30 && code <= 0x39) ||
    (code >= 0x41 && code <= 0x5a) ||
    (code >= 0x61 && code <= 0x7a) ||
    code === 0x24 ||
    code === 0x5f) {
    return true;
  }
  if (code < 0x80 || getMySqlCharacterEncoding(characterSet) !== 'latin1') {
    return code >= 0x80;
  }
  const byte = encodeMySqlString(value, characterSet)[0];
  return byte !== undefined && latin1IdentifierByteRanges.some(([start, end]) => byte >= start && byte <= end);
}

function isSqlWhitespaceOrControl(value: string | undefined, characterSet: number): boolean {
  if (value === undefined) return true;
  const code = value.codePointAt(0) ?? 0;
  if (code <= 0x20 || code === 0x7f) return true;
  return getMySqlCharacterEncoding(characterSet) === 'latin1' && encodeMySqlString(value, characterSet)[0] === 0xa0;
}

function toAsyncIterable(rows: readonly MySqlQueryRow[] | AsyncIterable<MySqlQueryRow>): AsyncIterable<MySqlQueryRow> {
  if (Array.isArray(rows)) {
    return (async function* (): AsyncGenerator<MySqlQueryRow> {
      for (const row of rows) yield row;
    })();
  }
  return rows as AsyncIterable<MySqlQueryRow>;
}

function isEmptyPasswordResponse(response: Buffer): boolean {
  return response.length === 0 || (response.length === 1 && response[0] === 0);
}

function constantTimeBufferEqual(expected: Uint8Array, received: Uint8Array): boolean {
  return expected.byteLength === received.byteLength && timingSafeEqual(expected, received);
}

function stripTrailingZero(buffer: Buffer): Buffer {
  return buffer.length > 0 && buffer[buffer.length - 1] === 0 ? buffer.subarray(0, buffer.length - 1) : buffer;
}

function toBigInt(value: bigint | number): bigint {
  if (typeof value === 'bigint') return value;
  if (!Number.isSafeInteger(value)) {
    throw new RangeError('Affected rows and insert IDs must be safe integers or bigint values');
  }
  return BigInt(value);
}
