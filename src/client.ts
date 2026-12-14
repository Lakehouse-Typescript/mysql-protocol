import { AsyncLocalStorage } from 'node:async_hooks';
import { once } from 'node:events';
import { createConnection, isIP, type Socket } from 'node:net';
import { connect as connectTls, type ConnectionOptions, type TLSSocket } from 'node:tls';
import type { Duplex } from 'node:stream';
import { MySqlError, MySqlProtocolError } from './errors.js';
import {
  createSha256PasswordResponse,
  encryptCachingSha2Password,
  encryptSha256Password,
  getAuthenticationResponse,
} from './auth.js';
import { BufferReader, BufferWriter } from './protocol/codec.js';
import { getMySqlCharacterSetCollation } from './protocol/charset.js';
import { parseSetNamesCharacterSets } from './protocol/set-names.js';
import {
  MYSQL_COMPRESSED_PACKET_HEADER_LENGTH,
  MYSQL_MAX_PACKET_PAYLOAD,
  MYSQL_PACKET_HEADER_LENGTH,
  MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES,
  PacketChannel,
} from './protocol/packet.js';
import { decodeBinaryRow, encodeQueryPacket, encodeStatementExecute, isBinaryColumn } from './protocol/prepared.js';
import {
  encodeBinlogDumpCommand,
  encodeBinlogDumpGtidCommand,
  MySqlBinlogDecoder,
  MySqlBinlogReplicationStream,
} from './replication/index.js';
import type { MySqlBinlogReplicationOptions } from './replication/index.js';
import { formatGtidSet, parseGtidSet } from './replication/gtid.js';
import { MYSQL_BINARY_COLLATION_ID, MYSQL_UTF8MB4_BINARY_COLLATION_ID } from './protocol/charset.js';
import {
  decodeColumnDefinition,
  decodeEofPacket,
  decodeErrorPacket,
  decodeFieldListColumnDefinition,
  decodeHandshake,
  decodeMySqlString,
  decodeOkPacket,
  decodeTextRow,
  encodeHandshakeResponse,
  encodeChangeUserCommand,
  encodeMySqlString,
  encodeSslRequest,
  getMySqlCharacterEncoding,
  isEofPacket,
  isSupportedMySqlCharacterSet,
  MySqlColumnType,
  MySqlCommand,
  MySqlCapability,
  MySqlCursorType,
  MySqlSetOption,
  MySqlServerStatus,
  MySqlResultsetMetadata,
  hasCapability,
} from './protocol/index.js';
import { MySqlLongData } from './types.js';
import type {
  MySqlFieldValue,
  MySqlFieldListColumn,
  MySqlChangeUserOptions,
  MySqlAuthPlugin,
  MySqlLocalInfileSource,
  MySqlLongDataSource,
  MySqlParameter,
  MySqlPreparedStatementStreamOptions,
  MySqlProtocolClientOptions,
  MySqlProtocolSslMode,
  MySqlQueryResult,
  MySqlQueryOptions,
  MySqlQueryStreamOptions,
  MySqlQueryStreamRow,
  MySqlQuerySummary,
  MySqlResultColumn,
} from './types.js';

interface MutableQueryResult {
  readonly columns: readonly MySqlResultColumn[];
  readonly rows: MySqlFieldValue[][];
  affectedRows: bigint;
  insertId: bigint;
  warningCount: number;
  statusFlags: number;
  info: string;
}

interface QueryStreamCallbackScope {
  active: boolean;
}

class QueryStreamBusyError extends MySqlError {
  constructor() {
    super('Cannot run MySQL commands from a queryStream callback on the same client', { code: 2014 });
    this.name = 'QueryStreamBusyError';
  }
}

export class MySqlProtocolClient {
  private stream: Duplex;
  private readonly socket: Socket;
  private channel: PacketChannel;
  private readonly options: MySqlProtocolClientOptions;
  private readonly configuredCharacterSet: number;
  private characterSet: number;
  private currentDatabase: string;
  private currentPassword: string;
  private currentAdditionalFactorPasswords: readonly string[];
  private currentAuthPluginName: MySqlAuthPlugin;
  private capabilities = 0;
  private secure = false;
  private multiStatementsEnabled = false;
  private resetCharacterSetSql: string | undefined;
  private connected = false;
  private destroyed = false;
  private closing = false;
  private tlsHandshakeFailed = false;
  private queryQueue: Promise<void> = Promise.resolve();
  private closePromise: Promise<void> | undefined;
  private binlogReplication: MySqlBinlogReplicationStream | undefined;
  private readonly preparedStatements = new Map<number, MySqlPreparedStatement>();
  private readonly preparedStatementSql = new Map<number, string>();
  private readonly preparedStatementColumns = new Map<number, readonly MySqlResultColumn[]>();
  private readonly queryStreamCallbackContext = new AsyncLocalStorage<QueryStreamCallbackScope>();
  private readonly drainedLocalInfileErrors = new WeakSet<Error>();

  private constructor(socket: Socket, options: MySqlProtocolClientOptions) {
    this.socket = socket;
    this.stream = socket;
    this.options = options;
    this.configuredCharacterSet = options.characterSet ?? 45;
    this.characterSet = this.configuredCharacterSet;
    this.currentDatabase = options.database ?? '';
    this.currentPassword = options.password ?? '';
    this.currentAdditionalFactorPasswords = [...(options.additionalFactorPasswords ?? [])];
    this.currentAuthPluginName = options.authPluginName ?? 'caching_sha2_password';
    this.channel = new PacketChannel(socket, {
      ...(options.maxMessageBytes === undefined ? {} : { maxMessageBytes: options.maxMessageBytes }),
      maxReadMessageBytes: getMaximumReceiveMessageBytes(options),
      ...(options.maxBufferedBytes === undefined ? {} : { maxBufferedBytes: options.maxBufferedBytes }),
    });
    socket.once('close', () => this.markClosed());
  }

  static async connect(options: MySqlProtocolClientOptions): Promise<MySqlProtocolClient> {
    validateOptions(options);
    const signal = options.signal;
    if (signal?.aborted) throw getConnectionAbortError(signal.reason);
    const socket = createConnection(getConnectionOptions(options));
    socket.setNoDelay(true);
    const timeoutMs = options.connectionTimeoutMs ?? 10_000;
    const deadline = timeoutMs > 0 ? Date.now() + timeoutMs : undefined;
    let timeout: NodeJS.Timeout | undefined;
    if (timeoutMs > 0) {
      timeout = setTimeout(() => socket.destroy(new Error('MySQL connection timed out')), timeoutMs);
      timeout.unref?.();
    }
    const abortConnection = (): void => {
      socket.destroy(getConnectionAbortError(signal?.reason));
    };
    signal?.addEventListener('abort', abortConnection, { once: true });
    if (signal?.aborted) abortConnection();
    let client: MySqlProtocolClient | undefined;
    try {
      await once(socket, 'connect');
      client = new MySqlProtocolClient(socket, options);
      await client.initialize();
      return client;
    } catch (cause) {
      socket.destroy();
      if (options.ssl === 'prefer' && client?.tlsHandshakeFailed) {
        const remainingTimeoutMs = deadline === undefined ? 0 : deadline - Date.now();
        if (deadline !== undefined && remainingTimeoutMs <= 0) {
          throw cause;
        }
        return MySqlProtocolClient.connect({
          ...options,
          ssl: false,
          ...(deadline === undefined ? {} : { connectionTimeoutMs: remainingTimeoutMs }),
        });
      }
      throw cause;
    } finally {
      if (timeout !== undefined) {
        clearTimeout(timeout);
      }
      signal?.removeEventListener('abort', abortConnection);
    }
  }

  get isConnected(): boolean {
    return this.hasLiveTransport && !this.closing;
  }

  get isSecure(): boolean {
    return this.secure;
  }

  get isMultiStatementsEnabled(): boolean {
    return this.multiStatementsEnabled;
  }

  get serverVersion(): string | undefined {
    return this.serverHandshake?.serverVersion;
  }

  get connectionId(): number | undefined {
    return this.serverHandshake?.connectionId;
  }

  get statusFlags(): number {
    return this.status;
  }

  get lastSessionState(): Buffer | undefined {
    return this.latestSessionState === undefined ? undefined : Buffer.from(this.latestSessionState);
  }

  get inTransaction(): boolean {
    return (this.status & MySqlServerStatus.InTransaction) !== 0;
  }

  private serverHandshake: ReturnType<typeof decodeHandshake> | undefined;
  private status = MySqlServerStatus.AutoCommit;
  private latestSessionState: Buffer | undefined;

  async query(
    sql: string,
    parameters?: readonly MySqlParameter[] | MySqlQueryOptions,
  ): Promise<readonly MySqlQueryResult[]> {
    if (typeof sql !== 'string') {
      throw new TypeError('Query must be a string');
    }
    if (sql.includes('\0')) {
      throw new TypeError('Query text cannot contain a zero byte');
    }
    const queryOptions = normalizeQueryOptions(parameters);
    const parameterValues = queryOptions.parameters ?? [];
    if (parameterValues.length > 0) {
      return this.enqueue(async () => {
        this.assertCommandReady();
        const statement = await this.prepareOnQueue(sql);
        let operationFailed = false;
        try {
          if (parameterValues.length !== statement.parameterCount) {
            throw new RangeError(`Prepared statement expects ${statement.parameterCount} parameters but received ${parameterValues.length}`);
          }
          return await this.executeStatementOnQueue(statement.id, parameterValues, queryOptions.attributes);
        } catch (cause) {
          operationFailed = true;
          throw cause;
        } finally {
          try {
            await this.closeStatementOnQueue(statement.id);
          } catch (cause) {
            this.destroy(cause instanceof Error ? cause : new Error(String(cause)));
            if (!operationFailed) throw cause;
          } finally {
            statement.invalidate();
          }
        }
      });
    }
    return this.enqueue(async () => {
      this.assertCommandReady();
      const resultCharacterSets = parseSetNamesCharacterSets(
        sql,
        this.characterSet,
        this.serverHandshake?.characterSet,
        this.serverHandshake?.serverVersion ?? '',
      );
      return this.queryTextOnQueue(sql, resultCharacterSets, queryOptions.attributes);
    });
  }

  private async queryTextOnQueue(
    sql: string,
    resultCharacterSets?: readonly number[],
    attributes?: MySqlQueryOptions['attributes'],
  ): Promise<readonly MySqlQueryResult[]> {
    const queryPacket = encodeQueryPacket(
      sql,
      attributes,
      this.characterSet,
      hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
    );
    this.channel.resetSequenceId();
    await this.channel.writePacket(queryPacket);
    try {
      const first = await this.channel.readPacket();
      this.throwOnError(first);
      return await this.readResults(false, first, undefined, resultCharacterSets);
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    }
  }

  async prepare(sql: string): Promise<MySqlPreparedStatement> {
    if (typeof sql !== 'string' || sql.includes('\0')) {
      throw new TypeError('Statement text must be a string without zero bytes');
    }
    return this.enqueue(() => this.prepareOnQueue(sql));
  }

  async queryStream(
    sql: string,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    options: MySqlQueryStreamOptions = {},
  ): Promise<readonly MySqlQuerySummary[]> {
    if (typeof onRow !== 'function') {
      throw new TypeError('Query row streaming requires an onRow callback');
    }
    if (typeof sql !== 'string' || sql.includes('\0')) {
      throw new TypeError('Query text must be a string without zero bytes');
    }
    const queryOptions = normalizeQueryOptions(options);
    return this.enqueue(async () => {
      this.assertCommandReady();
      const resultCharacterSets = parseSetNamesCharacterSets(
        sql,
        this.characterSet,
        this.serverHandshake?.characterSet,
        this.serverHandshake?.serverVersion ?? '',
      );
      const queryPacket = encodeQueryPacket(
        sql,
        queryOptions.attributes,
        this.characterSet,
        hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
      );
      this.channel.resetSequenceId();
      await this.channel.writePacket(queryPacket);
      const summaries: MySqlQuerySummary[] = [];
      let resultIndex = 0;
      let localInfileError: Error | undefined;
      try {
        let moreResults: boolean;
        do {
          const response = await this.handleLocalInfileRequests(await this.channel.readPacket());
          const first = response.packet;
          localInfileError ??= response.error;
          this.throwOnError(first);
          const resultCharacterSet = resultCharacterSets[resultIndex];
          if (resultCharacterSet !== undefined) this.characterSet = resultCharacterSet;
          const summary = await this.readResultStream(first, resultIndex, onRow);
          summaries.push(summary);
          moreResults = (summary.statusFlags & MySqlServerStatus.MoreResultsExists) !== 0;
          resultIndex += 1;
        } while (moreResults);
        if (localInfileError !== undefined) {
          this.markDrainedLocalInfileError(localInfileError);
          throw localInfileError;
        }
        return Object.freeze(summaries);
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async ping(): Promise<void> {
    await this.enqueue(async () => {
      this.assertCommandReady();
      this.channel.resetSequenceId();
      await this.channel.writePacket(Buffer.from([MySqlCommand.Ping]));
      try {
        const response = await this.channel.readPacket();
        this.throwOnError(response);
        const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
        this.updateStatus(ok.statusFlags, ok.sessionState);
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async statistics(): Promise<string> {
    return this.enqueue(async () => {
      this.assertCommandReady();
      this.channel.resetSequenceId();
      await this.channel.writePacket(Buffer.from([MySqlCommand.Statistics]));
      try {
        const response = await this.channel.readPacket();
        this.throwOnError(response);
        return decodeMySqlString(response, this.characterSet);
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async debug(): Promise<void> {
    await this.enqueue(async () => {
      this.assertCommandReady();
      this.channel.resetSequenceId();
      await this.channel.writePacket(Buffer.from([MySqlCommand.Debug]));
      try {
        const response = await this.channel.readPacket();
        this.throwOnError(response);
        if (response[0] === 0xfe && response.length > 5 && hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
          const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
          this.updateStatus(ok.statusFlags, ok.sessionState);
        } else if (isEofPacket(response)) {
          const eof = decodeEofPacket(response);
          this.updateStatus(eof.statusFlags);
        } else {
          const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
          this.updateStatus(ok.statusFlags, ok.sessionState);
        }
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async listFields(table: string, wildcard = ''): Promise<readonly MySqlFieldListColumn[]> {
    if (typeof table !== 'string' || table.length === 0 || table.includes('\0')) {
      throw new TypeError('Table name must be non-empty and contain no zero byte');
    }
    if (typeof wildcard !== 'string' || wildcard.includes('\0')) {
      throw new TypeError('Field wildcard must be a string without zero bytes');
    }
    return this.enqueue(async () => {
      this.assertCommandReady();
      this.channel.resetSequenceId();
      await this.channel.writePacket(new BufferWriter()
        .writeUInt8(MySqlCommand.FieldList)
        .writeBytes(encodeMySqlString(table, this.characterSet))
        .writeUInt8(0)
        .writeBytes(encodeMySqlString(wildcard, this.characterSet))
        .toBuffer());
      try {
        const columns: MySqlFieldListColumn[] = [];
        for (;;) {
          const packet = await this.channel.readPacket();
          this.throwOnError(packet);
          if (packet[0] === 0xfe && packet.length > 5 && hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
            const ok = decodeOkPacket(packet, this.capabilities, this.characterSet);
            this.updateStatus(ok.statusFlags, ok.sessionState);
            break;
          }
          if (isEofPacket(packet)) {
            const eof = decodeEofPacket(packet);
            this.updateStatus(eof.statusFlags);
            break;
          }
          const definition = decodeFieldListColumnDefinition(packet, this.characterSet);
          const column = Object.freeze({ ...definition, index: columns.length });
          columns.push(Object.freeze({
            ...column,
            defaultValue: this.decodeCell(definition.defaultValue, column),
          }));
        }
        return Object.freeze(columns);
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async selectDatabase(database: string): Promise<void> {
    if (typeof database !== 'string') {
      throw new TypeError('Database name must be a string');
    }
    if (database.includes('\0')) {
      throw new TypeError('Database name cannot contain a zero byte');
    }
    await this.enqueue(async () => {
      this.assertCommandReady();
      this.channel.resetSequenceId();
      await this.channel.writePacket(new BufferWriter().writeUInt8(MySqlCommand.InitDb).writeBytes(encodeMySqlString(database, this.characterSet)).toBuffer());
      try {
        const response = await this.channel.readPacket();
        this.throwOnError(response);
        const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
        this.updateStatus(ok.statusFlags, ok.sessionState);
        this.currentDatabase = database;
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async changeUser(options: MySqlChangeUserOptions): Promise<void> {
    validateChangeUserOptions(options);
    const requestedOptions: MySqlChangeUserOptions = {
      ...options,
      ...(options.additionalFactorPasswords === undefined
        ? {}
        : { additionalFactorPasswords: [...options.additionalFactorPasswords] }),
    };
    await this.enqueue(async () => {
      this.assertCommandReady();
      const database = requestedOptions.database ?? this.currentDatabase;
      const characterSet = requestedOptions.characterSet ?? this.characterSet;
      const password = requestedOptions.password ?? this.currentPassword;
      const additionalFactorPasswords = requestedOptions.additionalFactorPasswords ?? this.currentAdditionalFactorPasswords;
      const authPluginName = requestedOptions.authPluginName ?? this.currentAuthPluginName;
      const challenge = this.serverHandshake?.authPluginData;
      if (challenge === undefined) {
        throw new MySqlProtocolError('MySQL server handshake is unavailable');
      }
      const authResponse = this.createAuthenticationResponse(authPluginName, password, challenge, 0xff);
      const attributes = this.options.connectAttributes ?? { _client_name: 'mysql-protocol', _client_version: '0.1.0' };
      const commandPacket = encodeChangeUserCommand({
        capabilities: this.capabilities,
        user: requestedOptions.user,
        authResponse,
        database,
        characterSet,
        authPluginName,
        attributes,
      });
      this.channel.resetSequenceId();
      try {
        await this.channel.writePacket(commandPacket);
        await this.completeAuthentication(authPluginName, challenge, {
          password,
          additionalFactorPasswords,
        }, characterSet);
        this.invalidatePreparedStatements();
        this.currentDatabase = database;
        this.characterSet = characterSet;
        this.resetCharacterSetSql = undefined;
        this.currentPassword = password;
        this.currentAdditionalFactorPasswords = [...additionalFactorPasswords];
        this.currentAuthPluginName = authPluginName;
      } catch (cause) {
        this.destroy(cause instanceof Error ? cause : new Error(String(cause)));
        throw cause;
      }
    });
  }

  async resetConnection(): Promise<void> {
    await this.enqueue(async () => {
      this.assertCommandReady();
      this.channel.resetSequenceId();
      await this.channel.writePacket(Buffer.from([MySqlCommand.ResetConnection]));
      try {
        const response = await this.channel.readPacket();
        this.throwOnError(response);
        const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
        this.updateStatus(ok.statusFlags, ok.sessionState);
        this.invalidatePreparedStatements();
        this.characterSet = this.configuredCharacterSet;
        this.resetCharacterSetSql = undefined;
        try {
          await this.restoreCharacterSetOnQueue();
        } catch (cause) {
          throw new MySqlError('Unable to restore the configured MySQL collation after connection reset', {
            fatal: true,
            cause,
          });
        }
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async setCharacterSet(characterSet: number): Promise<void> {
    getMySqlCharacterEncoding(characterSet);
    await this.enqueue(async () => {
      this.assertCommandReady();
      if (this.characterSet === characterSet) {
        return;
      }
      const { collationName, characterSetName } = getMySqlCharacterSetCollation(characterSet);
      const sql = `SET NAMES ${characterSetName} COLLATE ${collationName}`;
      await this.queryTextOnQueue(sql, [characterSet]);
    });
  }

  async setMultiStatements(enabled: boolean): Promise<void> {
    if (typeof enabled !== 'boolean') {
      throw new TypeError('multi-statements state must be a boolean');
    }
    await this.enqueue(async () => {
      this.assertCommandReady();
      if (this.multiStatementsEnabled === enabled) {
        return;
      }
      if (!hasCapability(this.serverHandshake?.capabilities ?? 0, MySqlCapability.MultiStatements)) {
        throw new MySqlError('MySQL server does not support multi-statement queries', { code: 1235, sqlState: '42000' });
      }
      this.channel.resetSequenceId();
      await this.channel.writePacket(new BufferWriter()
        .writeUInt8(MySqlCommand.SetOption)
        .writeUInt16LE(enabled ? MySqlSetOption.MultiStatementsOn : MySqlSetOption.MultiStatementsOff)
        .toBuffer());
      try {
        const response = await this.channel.readPacket();
        this.throwOnError(response);
        if (response[0] === 0xfe && response.length > 5 && hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
          const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
          this.updateStatus(ok.statusFlags, ok.sessionState);
          this.multiStatementsEnabled = enabled;
          return;
        }
        if (isEofPacket(response)) {
          const eof = decodeEofPacket(response);
          this.updateStatus(eof.statusFlags);
          this.multiStatementsEnabled = enabled;
          return;
        }
        const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
        this.updateStatus(ok.statusFlags, ok.sessionState);
        this.multiStatementsEnabled = enabled;
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  async startBinlogReplication(options: MySqlBinlogReplicationOptions): Promise<MySqlBinlogReplicationStream> {
    return this.enqueue(async () => {
      this.assertCommandReady();
      this.channel.resetSequenceId();
      let commandOptions = options;
      const maximumGtidTagLength = getSupportedGtidTagLength(this.serverVersion);
      if (options.gtidSet !== undefined && maximumGtidTagLength === undefined) {
        const entries = parseGtidSet(options.gtidSet);
        if (entries.some((entry) => entry.tag !== undefined)) {
          commandOptions = {
            ...options,
            gtidSet: formatGtidSet(entries.filter((entry) => entry.tag === undefined)),
          };
        }
      } else if (options.gtidSet !== undefined && maximumGtidTagLength !== undefined) {
        const entries = parseGtidSet(options.gtidSet);
        if (entries.some((entry) => entry.tag !== undefined && entry.tag.length > maximumGtidTagLength)) {
          throw new RangeError(`This MySQL version supports GTID tags up to ${maximumGtidTagLength} characters`);
        }
      }
      const command = commandOptions.gtidSet === undefined
        ? encodeBinlogDumpCommand(commandOptions, this.characterSet)
        : encodeBinlogDumpGtidCommand(commandOptions, this.characterSet);
      await this.channel.writePacket(command);
      this.invalidatePreparedStatements();

      const decoder = new MySqlBinlogDecoder({
        ...(options.fileName === undefined ? {} : { initialFileName: options.fileName }),
        ...(options.verifyChecksums === undefined ? {} : { verifyChecksums: options.verifyChecksums }),
        ...(options.maxTransactionPayloadBytes === undefined
          ? {}
          : { maxTransactionPayloadBytes: options.maxTransactionPayloadBytes }),
        ...(options.maxTransactionPayloadEvents === undefined
          ? {}
          : { maxTransactionPayloadEvents: options.maxTransactionPayloadEvents }),
      });
      const replication = new MySqlBinlogReplicationStream(this.channel, decoder, (error) => {
        if (this.binlogReplication === replication) {
          this.binlogReplication = undefined;
          this.destroy(error);
        }
      }, this.characterSet, this.capabilities, options.serverId === 0 && options.nonBlocking !== true);
      this.binlogReplication = replication;
      return replication;
    });
  }

  private async executeStatement(
    statementId: number,
    parameters: readonly MySqlParameter[],
    attributes?: MySqlQueryOptions['attributes'],
  ): Promise<readonly MySqlQueryResult[]> {
    return this.enqueue(() => this.executeStatementOnQueue(statementId, parameters, attributes));
  }

  private async executeStatementStream(
    statementId: number,
    parameters: readonly MySqlParameter[],
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    fetchSize: number,
    attributes?: MySqlQueryOptions['attributes'],
  ): Promise<readonly MySqlQuerySummary[]> {
    return this.enqueue(() => this.executeStatementStreamOnQueue(statementId, parameters, onRow, fetchSize, attributes));
  }

  private async closeStatement(statementId: number): Promise<void> {
    await this.enqueue(() => this.closeStatementOnQueue(statementId));
  }

  private async resetStatement(statementId: number): Promise<void> {
    await this.enqueue(() => this.resetStatementOnQueue(statementId));
  }

  private async prepareOnQueue(sql: string): Promise<MySqlPreparedStatement> {
    this.assertCommandReady();
    this.channel.resetSequenceId();
    await this.channel.writePacket(new BufferWriter().writeUInt8(MySqlCommand.StmtPrepare).writeBytes(encodeMySqlString(sql, this.characterSet)).toBuffer());
    try {
      const response = await this.channel.readPacket();
      this.throwOnError(response);
      const reader = new BufferReader(response);
      if (reader.readUInt8() !== 0x00) {
        throw new MySqlProtocolError('COM_STMT_PREPARE returned an invalid response');
      }
      const statementId = reader.readUInt32LE();
      const columnCount = reader.readUInt16LE();
      const parameterCount = reader.readUInt16LE();
      reader.readUInt8();
      if (reader.remaining >= 2) reader.readUInt16LE();
      const metadataAvailable = hasCapability(this.capabilities, MySqlCapability.OptionalResultsetMetadata) &&
        reader.remaining > 0
        ? readMetadataFollows(reader)
        : true;
      reader.assertDone();

      let columns: readonly MySqlResultColumn[] = Object.freeze([]);
      if (metadataAvailable && parameterCount > 0) {
        await this.readColumns(parameterCount);
        if (!hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
          const terminator = await this.channel.readPacket();
          this.throwOnError(terminator);
          if (!isEofPacket(terminator)) {
            throw new MySqlProtocolError('Prepared statement parameter metadata is missing its EOF packet');
          }
        }
      }
      if (metadataAvailable && columnCount > 0) {
        columns = await this.readColumns(columnCount);
        if (!hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
          const terminator = await this.channel.readPacket();
          this.throwOnError(terminator);
          if (!isEofPacket(terminator)) {
            throw new MySqlProtocolError('Prepared statement result metadata is missing its EOF packet');
          }
        }
      }
      const statement = new MySqlPreparedStatement(
        statementId,
        parameterCount,
        (id, values, attributes) => this.executeStatement(id, values, attributes),
        async (id) => this.closeStatement(id),
        () => this.isConnected,
        (id, values, onRow, fetchSize, attributes) => this.executeStatementStream(id, values, onRow, fetchSize, attributes),
        async (id) => this.resetStatement(id),
      );
      this.preparedStatements.set(statementId, statement);
      this.preparedStatementSql.set(statementId, sql);
      this.preparedStatementColumns.set(statementId, columns);
      return statement;
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    }
  }

  private async executeStatementOnQueue(
    statementId: number,
    parameters: readonly MySqlParameter[],
    attributes?: MySqlQueryOptions['attributes'],
  ): Promise<readonly MySqlQueryResult[]> {
    this.assertCommandReady();
    if (!this.preparedStatements.has(statementId)) {
      throw new MySqlError('Prepared statement is closed or no longer available', { code: 1243, sqlState: 'HY000' });
    }
    const resultCharacterSets = parseSetNamesCharacterSets(
      this.preparedStatementSql.get(statementId) ?? '',
      this.characterSet,
      this.serverHandshake?.characterSet,
      this.serverHandshake?.serverVersion ?? '',
    );
    const executePacket = encodeStatementExecute(
      statementId,
      parameters,
      this.characterSet,
      MySqlCursorType.NoCursor,
      attributes,
      hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
    );
    await this.sendStatementLongDataOnQueue(statementId, parameters);
    this.channel.resetSequenceId();
    try {
      await this.channel.writePacket(executePacket);
      const first = await this.channel.readPacket();
      this.throwOnError(first);
      const results = await this.readResults(
        true,
        first,
        this.preparedStatementColumns.get(statementId),
        resultCharacterSets,
      );
      const firstResultset = results.find((result) => result.metadataAvailable === false || result.columns.length > 0);
      if (firstResultset !== undefined && firstResultset.metadataAvailable !== false && firstResultset.columns.length > 0) {
        this.preparedStatementColumns.set(statementId, firstResultset.columns);
      }
      return results;
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    }
  }

  private async executeStatementStreamOnQueue(
    statementId: number,
    parameters: readonly MySqlParameter[],
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    fetchSize: number,
    attributes?: MySqlQueryOptions['attributes'],
  ): Promise<readonly MySqlQuerySummary[]> {
    this.assertCommandReady();
    if (!this.preparedStatements.has(statementId)) {
      throw new MySqlError('Prepared statement is closed or no longer available', { code: 1243, sqlState: 'HY000' });
    }
    const resultCharacterSets = parseSetNamesCharacterSets(
      this.preparedStatementSql.get(statementId) ?? '',
      this.characterSet,
      this.serverHandshake?.characterSet,
      this.serverHandshake?.serverVersion ?? '',
    );
    const executePacket = encodeStatementExecute(
      statementId,
      parameters,
      this.characterSet,
      MySqlCursorType.ReadOnly,
      attributes,
      hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
    );
    await this.sendStatementLongDataOnQueue(statementId, parameters);
    this.channel.resetSequenceId();
    try {
      await this.channel.writePacket(executePacket);
      const first = await this.channel.readPacket();
      this.throwOnError(first);
      const summaries: MySqlQuerySummary[] = [];
      let firstPacket: Buffer | undefined = first;
      let localInfileError: Error | undefined;
      let moreResults: boolean;
      let fallbackColumns = this.preparedStatementColumns.get(statementId);
      let firstResultset = true;
      do {
        const response = await this.handleLocalInfileRequests(firstPacket ?? await this.channel.readPacket());
        const packet = response.packet;
        localInfileError ??= response.error;
        firstPacket = undefined;
        this.throwOnError(packet);
        const resultIndex = summaries.length;
        const resultCharacterSet = resultCharacterSets[resultIndex];
        if (resultCharacterSet !== undefined) this.characterSet = resultCharacterSet;
        const resultsetStart = isResultsetStart(packet, this.capabilities);
        const summary = await this.readResultStream(
          packet,
          resultIndex,
          onRow,
          true,
          resultIndex === 0 ? { statementId, fetchSize } : undefined,
          resultsetStart ? fallbackColumns : undefined,
        );
        if (resultsetStart) {
          if (firstResultset && summary.metadataAvailable !== false && summary.columns.length > 0) {
            this.preparedStatementColumns.set(statementId, summary.columns);
          }
          firstResultset = false;
          fallbackColumns = undefined;
        }
        summaries.push(summary);
        moreResults = (summary.statusFlags & MySqlServerStatus.MoreResultsExists) !== 0;
      } while (moreResults);
      if (localInfileError !== undefined) {
        this.markDrainedLocalInfileError(localInfileError);
        throw localInfileError;
      }
      return Object.freeze(summaries);
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    }
  }

  private async closeStatementOnQueue(statementId: number): Promise<void> {
    try {
      if (this.hasLiveTransport && this.binlogReplication === undefined) {
        this.channel.resetSequenceId();
        await this.channel.writePacket(new BufferWriter().writeUInt8(MySqlCommand.StmtClose).writeUInt32LE(statementId).toBuffer());
      }
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    } finally {
      this.preparedStatements.delete(statementId);
      this.preparedStatementSql.delete(statementId);
      this.preparedStatementColumns.delete(statementId);
    }
  }

  private async sendStatementLongDataOnQueue(statementId: number, parameters: readonly MySqlParameter[]): Promise<void> {
    const longDataIndexes = parameters.flatMap((parameter, index) => parameter instanceof MySqlLongData ? [index] : []);
    if (longDataIndexes.length === 0) {
      return;
    }
    const maximumDataBytes = Math.min(
      (this.options.maxMessageBytes ?? 64 * 1024 * 1024) - 7,
      MYSQL_MAX_PACKET_PAYLOAD - 7,
    );
    if (maximumDataBytes < 0) {
      throw new RangeError('maxMessageBytes must be at least 7 to send prepared long data');
    }

    let sentLongData = false;
    try {
      for (const parameterIndex of longDataIndexes) {
        const parameter = parameters[parameterIndex];
        if (!(parameter instanceof MySqlLongData)) {
          throw new MySqlProtocolError('Prepared long data parameter changed while sending');
        }
        let sentParameterData = false;
        for await (const chunk of toLongDataIterable(parameter.source)) {
          if (typeof chunk === 'string' && parameter.type !== 'text') {
            throw new TypeError('Binary prepared long data sources must yield Uint8Array chunks');
          }
          const bytes = typeof chunk === 'string' ? encodeMySqlString(chunk, this.characterSet) : chunk;
          if (!(bytes instanceof Uint8Array)) {
            throw new TypeError('Prepared long data sources must yield text or Uint8Array chunks');
          }
          if (bytes.byteLength > 0 && maximumDataBytes === 0) {
            throw new RangeError('maxMessageBytes must exceed 7 to send prepared long data');
          }
          for (let offset = 0; offset < bytes.byteLength; offset += maximumDataBytes) {
            const end = Math.min(offset + maximumDataBytes, bytes.byteLength);
            const packet = new BufferWriter()
              .writeUInt8(MySqlCommand.StmtSendLongData)
              .writeUInt32LE(statementId)
              .writeUInt16LE(parameterIndex)
              .writeBytes(bytes.subarray(offset, end))
              .toBuffer();
            this.channel.resetSequenceId();
            sentLongData = true;
            sentParameterData = true;
            await this.channel.writePacket(packet);
          }
        }
        if (!sentParameterData) {
          this.channel.resetSequenceId();
          sentLongData = true;
          await this.channel.writePacket(new BufferWriter()
            .writeUInt8(MySqlCommand.StmtSendLongData)
            .writeUInt32LE(statementId)
            .writeUInt16LE(parameterIndex)
            .toBuffer());
        }
      }
    } catch (cause) {
      if (sentLongData) {
        try {
          await this.resetStatementOnQueue(statementId);
        } catch (resetCause) {
          this.destroy(resetCause instanceof Error ? resetCause : new Error(String(resetCause)));
          throw resetCause;
        }
      }
      throw cause;
    }
  }

  private async resetStatementOnQueue(statementId: number): Promise<void> {
    this.assertCommandReady();
    if (!this.preparedStatements.has(statementId)) {
      throw new MySqlError('Prepared statement is closed or no longer available', { code: 1243, sqlState: 'HY000' });
    }
    this.channel.resetSequenceId();
    try {
      await this.channel.writePacket(new BufferWriter().writeUInt8(MySqlCommand.StmtReset).writeUInt32LE(statementId).toBuffer());
      const response = await this.channel.readPacket();
      this.throwOnError(response);
      const ok = decodeOkPacket(response, this.capabilities, this.characterSet);
      this.updateStatus(ok.statusFlags, ok.sessionState);
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    }
  }

  close(): Promise<void> {
    if (this.queryStreamCallbackContext.getStore()?.active === true) {
      return Promise.reject(new QueryStreamBusyError());
    }
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closing = true;
    if (this.binlogReplication !== undefined) {
      const queuedCommands = this.queryQueue;
      this.closePromise = queuedCommands.then(async () => {
        const stream = this.stream;
        this.invalidatePreparedStatements();
        const streamClosed = waitForClose(stream);
        this.binlogReplication?.close();
        await streamClosed;
      });
      return this.closePromise;
    }
    const queuedCommands = this.queryQueue;
    this.closePromise = queuedCommands.then(async () => {
      if (this.binlogReplication !== undefined) {
        this.binlogReplication.close();
        return;
      }
      this.invalidatePreparedStatements();
      if (this.hasLiveTransport) {
        this.channel.resetSequenceId();
        try {
          await this.channel.writePacket(Buffer.from([MySqlCommand.Quit]));
        } catch {
          this.stream.destroy();
        }
      }
      this.connected = false;
      if (!this.stream.destroyed) {
        try {
          await endDuplex(this.stream);
        } catch {
          this.stream.destroy();
        }
      }
    });
    return this.closePromise;
  }

  destroy(error?: Error): void {
    this.destroyed = true;
    this.connected = false;
    this.closing = true;
    this.binlogReplication?.markClosed();
    this.binlogReplication = undefined;
    this.invalidatePreparedStatements();
    this.stream.destroy(error);
  }

  private async initialize(): Promise<void> {
    const initial = await this.channel.readPacket();
    this.throwOnError(initial);
    const handshake = decodeHandshake(initial);
    this.serverHandshake = handshake;

    const sslMode = this.options.ssl ?? false;
    const wantsTls = sslMode !== false;
    const canUseTls = hasCapability(handshake.capabilities, MySqlCapability.Ssl);
    const tlsRequired = sslMode === true || (typeof sslMode === 'object' && sslMode !== null);
    const useTls = wantsTls && canUseTls && !(this.options.socketPath !== undefined && sslMode === 'prefer');
    if (wantsTls && !canUseTls && tlsRequired) {
      throw new MySqlError('MySQL server does not support TLS', { code: 2026, sqlState: 'HY000', fatal: true });
    }

    let requestedCapabilities = buildClientCapabilities(this.options, useTls);
    requestedCapabilities = (requestedCapabilities & handshake.capabilities) >>> 0;
    if (!hasCapability(requestedCapabilities, MySqlCapability.Protocol41)) {
      throw new MySqlProtocolError('MySQL server does not support the 4.1 protocol');
    }
    if (useTls) {
      requestedCapabilities = (requestedCapabilities | MySqlCapability.Ssl) >>> 0;
    }
    this.capabilities = requestedCapabilities;
    this.multiStatementsEnabled = hasCapability(this.capabilities, MySqlCapability.MultiStatements);
    if (getNegotiatedCompression(this.capabilities) !== undefined) {
      this.channel.ensureCompressionBufferCapacity();
    }
    if (useTls) {
      await this.upgradeToTls(sslMode);
      if (getNegotiatedCompression(this.capabilities) !== undefined) {
        this.channel.ensureCompressionBufferCapacity();
      }
    }

    const authPluginName = this.options.authPluginName ?? handshake.authPluginName as MySqlAuthPlugin;
    this.currentAuthPluginName = authPluginName;
    const password = this.options.password ?? '';
    const authResponse = this.createAuthenticationResponse(
      authPluginName,
      password,
      handshake.authPluginData,
      hasCapability(this.capabilities, MySqlCapability.PluginAuthLenencClientData) ? undefined : 0xff,
    );
    const response = encodeHandshakeResponse({
      capabilities: this.capabilities,
      user: this.options.user,
      ...(this.options.database === undefined ? {} : { database: this.options.database }),
      authPluginName,
      authResponse,
      characterSet: this.characterSet,
      maxPacketSize: getMaximumReceiveMessageBytes(this.options),
      zstdCompressionLevel: this.options.zstdCompressionLevel ?? 3,
      attributes: this.options.connectAttributes ?? { _client_name: 'mysql-protocol', _client_version: '0.1.0' },
    });
    await this.channel.writePacket(response);
    await this.completeAuthentication(authPluginName, handshake.authPluginData);
    const compression = getNegotiatedCompression(this.capabilities);
    if (compression !== undefined) {
      this.channel.enableCompression(compression, this.options.zstdCompressionLevel ?? 3);
    }
    if (this.options.database !== undefined && !hasCapability(this.capabilities, MySqlCapability.ConnectWithDb)) {
      await this.selectDatabase(this.options.database);
    }
  }

  private async upgradeToTls(sslMode: MySqlProtocolSslMode): Promise<void> {
    await this.channel.writePacket(encodeSslRequest(
      this.capabilities,
      getMaximumReceiveMessageBytes(this.options),
      this.characterSet,
    ));
    const buffered = this.channel.detachBuffered();
    if (buffered.length > 0) {
      this.socket.unshift(buffered);
    }
    const tlsSettings: ConnectionOptions = sslMode === true || sslMode === false || sslMode === 'prefer' ? {} : sslMode;
    const host = tlsSettings.host ?? (this.options.socketPath === undefined ? this.options.host ?? '127.0.0.1' : undefined);
    const servername = tlsSettings.servername ?? (host !== undefined && isIP(host) === 0 ? host : undefined);
    const tlsOptions: ConnectionOptions = {
      ...tlsSettings,
      ...(sslMode === true || sslMode === 'prefer' ? { rejectUnauthorized: false } : {}),
      socket: this.socket,
      ...(host === undefined ? {} : { host }),
      ...(servername === undefined ? {} : { servername }),
    };
    const tlsSocket = connectTls(tlsOptions) as TLSSocket;
    try {
      await once(tlsSocket, 'secureConnect');
    } catch (cause) {
      tlsSocket.destroy();
      this.tlsHandshakeFailed = true;
      throw new MySqlError('TLS handshake with MySQL server failed', { code: 2026, sqlState: 'HY000', fatal: true, cause });
    }
    this.stream = tlsSocket;
    this.channel.replaceStream(tlsSocket);
    this.secure = true;
  }

  private async completeAuthentication(
    initialPlugin: string,
    initialChallenge: Buffer,
    credentials: { readonly password: string; readonly additionalFactorPasswords: readonly string[] } = {
      password: this.currentPassword,
      additionalFactorPasswords: this.currentAdditionalFactorPasswords,
    },
    successCharacterSet = this.characterSet,
  ): Promise<void> {
    let plugin = initialPlugin;
    let challenge = initialChallenge;
    let factorIndex = 0;
    for (;;) {
      const packet = await this.channel.readPacket();
      if (packet[0] === 0x00) {
        const ok = decodeOkPacket(packet, this.capabilities, successCharacterSet);
        this.updateStatus(ok.statusFlags, ok.sessionState);
        this.connected = true;
        return;
      }
      if (packet[0] === 0xff) {
        throw decodeErrorPacket(packet, this.characterSet, this.capabilities);
      }
      if (packet[0] === 0xfe) {
        const reader = new BufferReader(packet.subarray(1));
        plugin = reader.readNullTerminatedString();
        challenge = stripTrailingZero(reader.readRemaining());
        const password = this.getAuthenticationFactorPassword(factorIndex, credentials);
        const authResponse = this.createAuthenticationResponse(plugin, password, challenge);
        await this.channel.writePacket(authResponse);
        continue;
      }
      if (packet[0] === 0x02) {
        if (!hasCapability(this.capabilities, MySqlCapability.MultiFactorAuthentication)) {
          throw new MySqlProtocolError('Server requested another authentication factor without negotiation');
        }
        const reader = new BufferReader(packet.subarray(1));
        plugin = reader.readNullTerminatedString();
        challenge = stripTrailingZero(reader.readRemaining());
        factorIndex += 1;
        if (factorIndex > 2) {
          throw new MySqlProtocolError('Server requested more than three authentication factors');
        }
        const password = this.getAuthenticationFactorPassword(factorIndex, credentials);
        const authResponse = this.createAuthenticationResponse(plugin, password, challenge);
        await this.channel.writePacket(authResponse);
        continue;
      }
      if (packet[0] !== 0x01 || packet.length < 2) {
        throw new MySqlProtocolError('Unexpected packet during MySQL authentication');
      }
      const password = this.getAuthenticationFactorPassword(factorIndex, credentials);
      if (plugin === 'sha256_password') {
        if (this.secure || this.options.socketPath !== undefined) {
          throw new MySqlProtocolError('sha256_password requested an RSA key over a secure connection');
        }
        const publicKey = packet.subarray(1);
        if (publicKey.length === 0) {
          throw new MySqlProtocolError('sha256_password server public key is empty');
        }
        await this.channel.writePacket(encryptSha256Password(
          password,
          challenge,
          this.options.serverPublicKey ?? publicKey,
        ));
        continue;
      }
      const authCode = packet[1];
      if (plugin !== 'caching_sha2_password') {
        throw new MySqlProtocolError(`Unexpected authentication continuation for '${plugin}'`);
      }
      if (authCode === 0x03) {
        continue;
      }
      if (authCode !== 0x04) {
        throw new MySqlProtocolError(`Unsupported caching_sha2_password exchange code ${authCode}`);
      }
      if (this.secure) {
        await this.channel.writePacket(Buffer.concat([Buffer.from(password, 'utf8'), Buffer.from([0])]));
        continue;
      }
      if (this.options.socketPath !== undefined) {
        await this.channel.writePacket(Buffer.concat([Buffer.from(password, 'utf8'), Buffer.from([0])]));
        continue;
      }
      if (this.options.serverPublicKey !== undefined) {
        await this.channel.writePacket(encryptCachingSha2Password(password, challenge, this.options.serverPublicKey));
        continue;
      }
      if (!this.options.allowPublicKeyRetrieval) {
        throw new MySqlError('caching_sha2_password requires TLS or a configured server RSA public key', {
          code: 2061,
          sqlState: 'HY000',
          fatal: true,
        });
      }
      await this.channel.writePacket(Buffer.from([0x02]));
      const keyPacket = await this.channel.readPacket();
      if (keyPacket[0] === 0xff) {
        throw decodeErrorPacket(keyPacket, this.characterSet, this.capabilities);
      }
      const keyData = keyPacket[0] === 0x01 ? keyPacket.subarray(1) : keyPacket;
      await this.channel.writePacket(encryptCachingSha2Password(password, challenge, keyData));
    }
  }

  private getAuthenticationFactorPassword(
    factorIndex: number,
    credentials: { readonly password: string; readonly additionalFactorPasswords: readonly string[] },
  ): string {
    if (factorIndex === 0) {
      return credentials.password;
    }
    const password = credentials.additionalFactorPasswords[factorIndex - 1];
    if (password === undefined) {
      throw new MySqlError(`MySQL authentication factor ${factorIndex + 1} requires a password`, { code: 1045, sqlState: '28000' });
    }
    return password;
  }

  private createAuthenticationResponse(
    plugin: string,
    password: string,
    challenge: Buffer,
    maximumResponseBytes?: number,
  ): Buffer {
    if (plugin !== 'sha256_password') {
      return getAuthenticationResponse(plugin, password, challenge);
    }
    if (password.length === 0 || this.secure || this.options.socketPath !== undefined) {
      return createSha256PasswordResponse(password);
    }
    if (this.options.serverPublicKey !== undefined) {
      const response = encryptSha256Password(password, challenge, this.options.serverPublicKey);
      return maximumResponseBytes !== undefined && response.length > maximumResponseBytes
        ? Buffer.from([0x01])
        : response;
    }
    if (this.options.allowPublicKeyRetrieval === true) {
      return Buffer.from([0x01]);
    }
    throw new MySqlError('sha256_password requires TLS or a configured server RSA public key', {
      code: 2061,
      sqlState: 'HY000',
      fatal: true,
    });
  }

  private async readResults(
    binary = false,
    initialPacket?: Buffer,
    fallbackColumns?: readonly MySqlResultColumn[],
    resultCharacterSets?: readonly number[],
  ): Promise<readonly MySqlQueryResult[]> {
    const results: MySqlQueryResult[] = [];
    let localInfileError: Error | undefined;
    let moreResults: boolean;
    let firstPacket = initialPacket;
    let columnsFallback = fallbackColumns;
    do {
      const response = await this.handleLocalInfileRequests(firstPacket ?? await this.channel.readPacket());
      const first = response.packet;
      localInfileError ??= response.error;
      firstPacket = undefined;
      this.throwOnError(first);
      const resultCharacterSet = resultCharacterSets?.[results.length];
      if (resultCharacterSet !== undefined) this.characterSet = resultCharacterSet;
      const resultsetStart = isResultsetStart(first, this.capabilities);
      const result = await this.readResult(first, binary, resultsetStart ? columnsFallback : undefined);
      if (resultsetStart) columnsFallback = undefined;
      results.push(result);
      moreResults = (result.statusFlags & MySqlServerStatus.MoreResultsExists) !== 0;
    } while (moreResults);
    if (localInfileError !== undefined) {
      this.markDrainedLocalInfileError(localInfileError);
      throw localInfileError;
    }
    return Object.freeze(results);
  }

  private async handleLocalInfileRequests(
    initialPacket: Buffer,
  ): Promise<{ readonly packet: Buffer; readonly error?: Error }> {
    let packet = initialPacket;
    let localInfileError: Error | undefined;
    while (packet[0] === 0xfb) {
      if (!hasCapability(this.capabilities, MySqlCapability.LocalFiles) || this.options.localInfile === undefined) {
        throw new MySqlProtocolError('Server requested LOCAL INFILE without a configured handler');
      }
      const error = await this.sendLocalInfileData(packet.subarray(1));
      localInfileError ??= error;
      packet = await this.channel.readPacket();
    }
    return { packet, ...(localInfileError === undefined ? {} : { error: localInfileError }) };
  }

  private async sendLocalInfileData(filenameBytes: Buffer): Promise<Error | undefined> {
    let localInfileError: Error | undefined;
    try {
      const filename = decodeMySqlString(filenameBytes, this.characterSet);
      if (filename.includes('\0')) {
        throw new TypeError('LOCAL INFILE filename contains a zero byte');
      }
      const source = await this.options.localInfile?.(filename);
      if (source === undefined) {
        throw new TypeError('LOCAL INFILE handler did not return a data source');
      }
      const chunkSize = Math.min(this.options.maxMessageBytes ?? 64 * 1024 * 1024, MYSQL_MAX_PACKET_PAYLOAD);
      for await (const chunk of toAsyncIterable(source)) {
        if (!(chunk instanceof Uint8Array)) {
          throw new TypeError('LOCAL INFILE data sources must yield Uint8Array chunks');
        }
        for (let offset = 0; offset < chunk.byteLength; offset += chunkSize) {
          const end = Math.min(offset + chunkSize, chunk.byteLength);
          await this.channel.writePacket(Buffer.from(chunk.subarray(offset, end)));
        }
      }
    } catch (cause) {
      localInfileError = cause instanceof Error ? cause : new Error(String(cause));
    }
    await this.channel.writePacket(Buffer.alloc(0));
    return localInfileError;
  }

  private async restoreCharacterSetOnQueue(): Promise<void> {
    if (this.resetCharacterSetSql === undefined) {
      const { collationName, characterSetName } = getMySqlCharacterSetCollation(this.configuredCharacterSet);
      this.resetCharacterSetSql = `SET NAMES ${characterSetName} COLLATE ${collationName}`;
    }
    await this.queryOnQueue(this.resetCharacterSetSql);
  }

  private async queryOnQueue(sql: string): Promise<readonly MySqlQueryResult[]> {
    const queryPacket = encodeQueryPacket(
      sql,
      undefined,
      this.characterSet,
      hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
    );
    this.channel.resetSequenceId();
    await this.channel.writePacket(queryPacket);
    return this.readResults();
  }

  private async readResult(
    first: Buffer,
    binary: boolean,
    fallbackColumns?: readonly MySqlResultColumn[],
  ): Promise<MySqlQueryResult> {
    this.throwOnError(first);
    if (first[0] === 0x00 && !isOptionalMetadataResultsetHeader(first, this.capabilities)) {
      const ok = decodeOkPacket(first, this.capabilities, this.characterSet);
      this.updateStatus(ok.statusFlags, ok.sessionState);
      return Object.freeze({
        columns: Object.freeze([]),
        rows: Object.freeze([]),
        affectedRows: ok.affectedRows,
        insertId: ok.lastInsertId,
        warningCount: ok.warningCount,
        statusFlags: ok.statusFlags,
        info: ok.info,
        ...(ok.sessionState === undefined ? {} : { sessionState: ok.sessionState }),
      });
    }
    if (first[0] === 0xfb) {
      throw new MySqlProtocolError('Server requested LOCAL INFILE although the capability was not negotiated');
    }
    const columnCountReader = new BufferReader(first);
    const metadataAvailable = hasCapability(this.capabilities, MySqlCapability.OptionalResultsetMetadata)
      ? readMetadataFollows(columnCountReader)
      : true;
    const columnCount = columnCountReader.readLengthEncodedNumber(0xffff);
    if (columnCount === null || columnCount === 0) {
      throw new MySqlProtocolError('Result set has an invalid column count');
    }
    columnCountReader.assertDone();
    if (binary && !metadataAvailable && fallbackColumns?.length !== columnCount) {
      throw new MySqlProtocolError('Prepared result set omitted column metadata and no matching prepared metadata is available');
    }
    const columns = metadataAvailable
      ? await this.readColumns(columnCount)
      : binary ? fallbackColumns ?? Object.freeze([]) : Object.freeze([]);
    if (!hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
      const metadataTerminator = await this.channel.readPacket();
      this.throwOnError(metadataTerminator);
      if (!isEofPacket(metadataTerminator)) {
        throw new MySqlProtocolError('Result set metadata is missing its EOF packet');
      }
    }

    const rows: MySqlFieldValue[][] = [];
    let terminator: Buffer;
    for (;;) {
      const packet = await this.channel.readPacket();
      this.throwOnError(packet);
      if (this.isResultTerminator(packet)) {
        terminator = packet;
        break;
      }
      const rawValues = binary
        ? decodeBinaryRow(packet, columns, this.options.maxMessageBytes ?? 64 * 1024 * 1024, this.characterSet)
        : decodeTextRow(packet, columnCount, this.options.maxMessageBytes ?? 64 * 1024 * 1024);
      rows.push(rawValues.map((value, index) => this.decodeCell(value, columns[index])));
    }
    const eof = this.decodeResultTerminator(terminator);
    if (binary && !metadataAvailable && (eof.statusFlags & MySqlServerStatus.MetadataChanged) !== 0) {
      throw new MySqlProtocolError('Prepared result metadata changed while the response omitted column definitions');
    }
    this.updateStatus(eof.statusFlags, eof.sessionState);
    return Object.freeze({
      columns,
      rows: Object.freeze(rows.map((row) => Object.freeze(row))),
      ...(metadataAvailable ? {} : { metadataAvailable: false }),
      affectedRows: 0n,
      insertId: 0n,
      warningCount: eof.warningCount,
      statusFlags: eof.statusFlags,
      info: eof.info,
      ...(eof.sessionState === undefined ? {} : { sessionState: eof.sessionState }),
    });
  }

  private async readResultStream(
    first: Buffer,
    resultIndex: number,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    binary = false,
    cursor?: { readonly statementId: number; readonly fetchSize: number },
    fallbackColumns?: readonly MySqlResultColumn[],
  ): Promise<MySqlQuerySummary> {
    this.throwOnError(first);
    if (first[0] === 0x00 && !isOptionalMetadataResultsetHeader(first, this.capabilities)) {
      const ok = decodeOkPacket(first, this.capabilities, this.characterSet);
      this.updateStatus(ok.statusFlags, ok.sessionState);
      return toSummary([], ok.affectedRows, ok.lastInsertId, ok.warningCount, ok.statusFlags, ok.info, ok.sessionState);
    }
    if (first[0] === 0xfb) {
      throw new MySqlProtocolError('Server requested LOCAL INFILE although the capability was not negotiated');
    }
    const countReader = new BufferReader(first);
    const metadataAvailable = hasCapability(this.capabilities, MySqlCapability.OptionalResultsetMetadata)
      ? readMetadataFollows(countReader)
      : true;
    const columnCount = countReader.readLengthEncodedNumber(0xffff);
    if (columnCount === null || columnCount === 0) {
      throw new MySqlProtocolError('Result set has an invalid column count');
    }
    countReader.assertDone();
    if (binary && !metadataAvailable && fallbackColumns?.length !== columnCount) {
      throw new MySqlProtocolError('Prepared result set omitted column metadata and no matching prepared metadata is available');
    }
    const columns = metadataAvailable
      ? await this.readColumns(columnCount)
      : binary ? fallbackColumns ?? Object.freeze([]) : Object.freeze([]);
    if (!hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
      const metadataTerminator = await this.channel.readPacket();
      this.throwOnError(metadataTerminator);
      if (!isEofPacket(metadataTerminator)) {
        throw new MySqlProtocolError('Result set metadata is missing its EOF packet');
      }
    }

    let terminator: Buffer;
    for (;;) {
      const packet = await this.channel.readPacket();
      this.throwOnError(packet);
      if (this.isResultTerminator(packet)) {
        terminator = packet;
        break;
      }
      const values = binary
        ? decodeBinaryRow(packet, columns, this.options.maxMessageBytes ?? 64 * 1024 * 1024, this.characterSet)
        : decodeTextRow(packet, columnCount, this.options.maxMessageBytes ?? 64 * 1024 * 1024);
      const row = values
        .map((value, index) => this.decodeCell(value, columns[index]));
      await this.deliverStreamRow(resultIndex, columns, row, onRow, metadataAvailable);
    }
    let eof = this.decodeResultTerminator(terminator);
    if (binary && !metadataAvailable && (eof.statusFlags & MySqlServerStatus.MetadataChanged) !== 0) {
      throw new MySqlProtocolError('Prepared result metadata changed while the response omitted column definitions');
    }
    let sessionState = eof.sessionState;
    while (cursor !== undefined && (eof.statusFlags & MySqlServerStatus.CursorExists) !== 0) {
      eof = await this.fetchStatementCursor(
        cursor.statementId,
        cursor.fetchSize,
        columns,
        resultIndex,
        onRow,
        !metadataAvailable,
      );
      sessionState = eof.sessionState ?? sessionState;
    }
    this.updateStatus(eof.statusFlags, sessionState);
    return toSummary(columns, 0n, 0n, eof.warningCount, eof.statusFlags, eof.info, sessionState, metadataAvailable);
  }

  private async fetchStatementCursor(
    statementId: number,
    fetchSize: number,
    columns: readonly MySqlResultColumn[],
    resultIndex: number,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    metadataAvailable = true,
  ): Promise<{ readonly statusFlags: number; readonly warningCount: number; readonly info: string; readonly sessionState?: Buffer }> {
    this.channel.resetSequenceId();
    await this.channel.writePacket(new BufferWriter()
      .writeUInt8(MySqlCommand.StmtFetch)
      .writeUInt32LE(statementId)
      .writeUInt32LE(fetchSize)
      .toBuffer());
    let rowCount = 0;
    for (;;) {
      const packet = await this.channel.readPacket();
      this.throwOnError(packet);
      if (this.isResultTerminator(packet)) {
        return this.decodeResultTerminator(packet);
      }
      if (rowCount >= fetchSize) {
        throw new MySqlProtocolError('COM_STMT_FETCH returned more rows than requested');
      }
      const row = decodeBinaryRow(packet, columns, this.options.maxMessageBytes ?? 64 * 1024 * 1024, this.characterSet)
        .map((value, index) => this.decodeCell(value, columns[index]));
      await this.deliverStreamRow(resultIndex, columns, row, onRow, metadataAvailable);
      rowCount += 1;
    }
  }

  private async deliverStreamRow(
    resultIndex: number,
    columns: readonly MySqlResultColumn[],
    row: readonly MySqlFieldValue[],
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    metadataAvailable = true,
  ): Promise<void> {
    try {
      const scope: QueryStreamCallbackScope = { active: true };
      try {
        await this.queryStreamCallbackContext.run(
          scope,
          () => onRow(Object.freeze({
            resultIndex,
            columns,
            ...(metadataAvailable ? {} : { metadataAvailable: false }),
            row: Object.freeze([...row]),
          })),
        );
      } finally {
        scope.active = false;
      }
    } catch (cause) {
      this.destroyed = true;
      this.connected = false;
      this.stream.destroy(cause instanceof Error ? cause : new Error(String(cause)));
      throw cause;
    }
  }

  private async readColumns(columnCount: number): Promise<readonly MySqlResultColumn[]> {
    const columns: MySqlResultColumn[] = [];
    for (let index = 0; index < columnCount; index += 1) {
      const packet = await this.channel.readPacket();
      this.throwOnError(packet);
      columns.push(Object.freeze({ ...decodeColumnDefinition(packet, this.characterSet), index }));
    }
    return Object.freeze(columns);
  }

  private decodeCell(value: string | Buffer | null, column: MySqlResultColumn | undefined): MySqlFieldValue {
    if (value === null) {
      return value;
    }
    const binaryColumn = column !== undefined && isBinaryColumn(column);
    const valueCharacterSet = column?.characterSet === undefined || column.characterSet === MYSQL_BINARY_COLLATION_ID
      ? column?.type === MySqlColumnType.Json ? MYSQL_UTF8MB4_BINARY_COLLATION_ID : this.characterSet
      : column.characterSet;
    if (Buffer.isBuffer(value)) {
      return this.options.decodeValuesAs === 'buffer' || binaryColumn ? value : decodeMySqlString(value, valueCharacterSet);
    }
    return this.options.decodeValuesAs === 'buffer' ? encodeMySqlString(value, valueCharacterSet) : value;
  }

  private decodeResultTerminator(packet: Buffer): {
    readonly statusFlags: number;
    readonly warningCount: number;
    readonly info: string;
    readonly sessionState?: Buffer;
  } {
    if (hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
      const ok = decodeOkPacket(packet, this.capabilities, this.characterSet);
      return {
        statusFlags: ok.statusFlags,
        warningCount: ok.warningCount,
        info: ok.info,
        ...(ok.sessionState === undefined ? {} : { sessionState: ok.sessionState }),
      };
    }
    return { ...decodeEofPacket(packet), info: '' };
  }

  private isResultTerminator(packet: Buffer): boolean {
    if (hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
      if (packet[0] !== 0xfe) {
        return false;
      }
      if (packet.length < 9) {
        return true;
      }
      if (packet.length > MYSQL_MAX_PACKET_PAYLOAD) {
        return false;
      }
      try {
        const ok = decodeOkPacket(packet, this.capabilities, this.characterSet);
        return ok.affectedRows === 0n && ok.lastInsertId === 0n;
      } catch {
        return false;
      }
    }
    return isEofPacket(packet);
  }

  private throwOnError(packet: Buffer): void {
    if (packet[0] === 0xff) {
      throw decodeErrorPacket(packet, this.characterSet, this.capabilities);
    }
  }

  private updateStatus(status: number, sessionState?: Buffer): void {
    this.status = status;
    this.latestSessionState = sessionState === undefined ? undefined : Buffer.from(sessionState);
  }

  private markClosed(): void {
    this.destroyed = true;
    this.connected = false;
    this.closing = true;
    this.invalidatePreparedStatements();
    this.channel.detach();
  }

  private assertConnected(): void {
    if (!this.hasLiveTransport) {
      throw new MySqlError('MySQL client is not connected', { code: 2006, sqlState: 'HY000', fatal: true });
    }
  }

  private get hasLiveTransport(): boolean {
    return this.connected && !this.destroyed && !this.socket.destroyed && !this.stream.destroyed;
  }

  private assertCommandReady(): void {
    this.assertConnected();
    if (this.binlogReplication !== undefined) {
      throw new MySqlError('The MySQL connection is streaming binlog events', { code: 2014, sqlState: 'HY000' });
    }
  }

  private destroyAfterConnectionFailure(cause: unknown): void {
    if (cause instanceof Error && this.drainedLocalInfileErrors.delete(cause)) {
      return;
    }
    if (!(cause instanceof MySqlError) || cause.fatal) {
      this.destroy(cause instanceof Error ? cause : new Error(String(cause)));
    }
  }

  private markDrainedLocalInfileError(error: Error): void {
    if (!(error instanceof MySqlError)) {
      this.drainedLocalInfileErrors.add(error);
    }
  }

  private invalidatePreparedStatements(): void {
    for (const statement of this.preparedStatements.values()) {
      statement.invalidate();
    }
    this.preparedStatements.clear();
    this.preparedStatementSql.clear();
    this.preparedStatementColumns.clear();
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    if (this.queryStreamCallbackContext.getStore()?.active === true) {
      return Promise.reject(new QueryStreamBusyError());
    }
    if (this.closing) {
      return Promise.reject(new MySqlError('MySQL client is closing', { code: 2006, sqlState: 'HY000', fatal: true }));
    }
    const result = this.queryQueue.then(operation, operation);
    this.queryQueue = result.then(() => undefined, () => undefined);
    return result;
  }
}

function buildClientCapabilities(options: MySqlProtocolClientOptions, requestTls: boolean): number {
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

function normalizeQueryOptions(
  input?: readonly MySqlParameter[] | MySqlQueryOptions,
): { readonly parameters: readonly MySqlParameter[]; readonly attributes?: MySqlQueryOptions['attributes'] } {
  if (input === undefined) {
    return { parameters: [] };
  }
  if (Array.isArray(input)) {
    return { parameters: input };
  }
  if (input === null || typeof input !== 'object' ||
    (Object.getPrototypeOf(input) !== Object.prototype && Object.getPrototypeOf(input) !== null)) {
    throw new TypeError('Query options must be an object or an array of parameters');
  }
  const options = input as MySqlQueryOptions;
  const parameters = options.parameters ?? [];
  if (!Array.isArray(parameters)) {
    throw new TypeError('Query parameters must be an array');
  }
  const attributes = options.attributes;
  if (attributes !== undefined) {
    const entries = Array.isArray(attributes)
      ? attributes.map((attribute) => {
          if (attribute === null || typeof attribute !== 'object') {
            throw new TypeError('Query attributes must contain named values');
          }
          return [attribute.name, attribute.value] as const;
        })
      : attributes !== null && typeof attributes === 'object' &&
        (Object.getPrototypeOf(attributes) === Object.prototype || Object.getPrototypeOf(attributes) === null)
        ? Object.entries(attributes)
        : undefined;
    if (entries === undefined) {
      throw new TypeError('Query attributes must be a record or an array of named values');
    }
    for (const [name, value] of entries) {
      if (typeof name !== 'string') {
        throw new TypeError('Query attribute names must be strings');
      }
      validateParameterValue(value, 'Query attribute values');
    }
  }
  return { parameters, ...(attributes === undefined ? {} : { attributes }) };
}

function validateParameterValue(value: unknown, label: string): asserts value is MySqlParameter {
  if (value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'bigint' ||
    typeof value === 'boolean' || value instanceof Date || Buffer.isBuffer(value) || value instanceof MySqlLongData) {
    return;
  }
  throw new TypeError(`${label} must use supported MySQL parameter values`);
}

function getNegotiatedCompression(capabilities: number): 'zlib' | 'zstd' | undefined {
  if (hasCapability(capabilities, MySqlCapability.Compress)) {
    return 'zlib';
  }
  if (hasCapability(capabilities, MySqlCapability.ZstdCompressionAlgorithm)) {
    return 'zstd';
  }
  return undefined;
}

function getMaximumReceiveMessageBytes(options: Pick<MySqlProtocolClientOptions, 'maxMessageBytes' | 'maxPacketBytes'>): number {
  return Math.min(options.maxMessageBytes ?? 64 * 1024 * 1024, options.maxPacketBytes ?? 0x0100_0000);
}

function getSupportedGtidTagLength(serverVersion: string | undefined): number | undefined {
  if (serverVersion === undefined || /MariaDB|-maria-/i.test(serverVersion)) {
    return undefined;
  }
  const match = /^(\d+)\.(\d+)(?:\.(\d+))?/.exec(serverVersion);
  if (match === null) {
    return undefined;
  }
  const major = Number(match[1]);
  const minor = Number(match[2]);
  const patch = Number(match[3] ?? 0);
  if ([major, minor, patch].some((part) => !Number.isSafeInteger(part) || part < 0)) {
    return undefined;
  }
  if (major > 8 || (major === 8 && minor >= 4)) {
    return 32;
  }
  if (major === 8 && minor === 3) {
    return 8;
  }
  return undefined;
}

function getConnectionOptions(options: MySqlProtocolClientOptions): { path: string } | { host: string; port: number } {
  if (options.socketPath !== undefined) {
    return { path: options.socketPath };
  }
  return { host: options.host ?? '127.0.0.1', port: options.port ?? 3306 };
}

function getConnectionAbortError(reason: unknown): Error {
  if (reason instanceof Error) return reason;
  const error = new Error(reason === undefined ? 'MySQL connection was aborted' : String(reason), { cause: reason });
  error.name = 'AbortError';
  return error;
}

function validateChangeUserOptions(options: MySqlChangeUserOptions): void {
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

function validateOptions(options: MySqlProtocolClientOptions): void {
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
  const maxMessageBytes = options.maxMessageBytes ?? 64 * 1024 * 1024;
  const maxReadMessageBytes = Math.min(maxMessageBytes, options.maxPacketBytes ?? 0x0100_0000);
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

function stripTrailingZero(buffer: Buffer): Buffer {
  return buffer.length > 0 && buffer[buffer.length - 1] === 0 ? buffer.subarray(0, buffer.length - 1) : buffer;
}

function endDuplex(stream: Duplex): Promise<void> {
  if (stream.destroyed || stream.writableFinished) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    const cleanup = (): void => {
      stream.off('finish', onFinish);
      stream.off('close', onClose);
      stream.off('error', onError);
    };
    const complete = (): void => {
      cleanup();
      resolve();
    };
    const onFinish = (): void => complete();
    const onClose = (): void => complete();
    const onError = (cause: Error): void => {
      cleanup();
      reject(cause);
    };
    stream.once('finish', onFinish);
    stream.once('close', onClose);
    stream.once('error', onError);
    try {
      if (!stream.writableEnded) stream.end();
    } catch (cause) {
      cleanup();
      reject(cause instanceof Error ? cause : new Error(String(cause)));
    }
  });
}

function waitForClose(stream: Duplex): Promise<void> {
  if (stream.destroyed) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const onClose = (): void => {
      stream.off('close', onClose);
      resolve();
    };
    stream.once('close', onClose);
    if (stream.destroyed) onClose();
  });
}

function toSummary(
  columns: readonly MySqlResultColumn[],
  affectedRows: bigint,
  insertId: bigint,
  warningCount: number,
  statusFlags: number,
  info: string,
  sessionState?: Buffer,
  metadataAvailable = true,
): MySqlQuerySummary {
  return Object.freeze({
    columns,
    ...(metadataAvailable ? {} : { metadataAvailable: false }),
    affectedRows,
    insertId,
    warningCount,
    statusFlags,
    info,
    ...(sessionState === undefined ? {} : { sessionState }),
  });
}

function readMetadataFollows(reader: BufferReader): boolean {
  const value = reader.readUInt8();
  if (value === MySqlResultsetMetadata.Full) return true;
  if (value === MySqlResultsetMetadata.None) return false;
  throw new MySqlProtocolError(`Result set metadata flag ${value} is invalid`);
}

function isOptionalMetadataResultsetHeader(payload: Buffer, capabilities: number): boolean {
  if (!hasCapability(capabilities, MySqlCapability.OptionalResultsetMetadata) || payload.length < 2) {
    return false;
  }
  if (payload[0] !== MySqlResultsetMetadata.Full && payload[0] !== MySqlResultsetMetadata.None) {
    return false;
  }
  try {
    const reader = new BufferReader(payload);
    readMetadataFollows(reader);
    const columnCount = reader.readLengthEncodedNumber(0xffff);
    if (columnCount === null || columnCount === 0) return false;
    reader.assertDone();
    return true;
  } catch {
    return false;
  }
}

function isResultsetStart(payload: Buffer, capabilities: number): boolean {
  return isOptionalMetadataResultsetHeader(payload, capabilities) ||
    (payload[0] !== 0x00 && payload[0] !== 0xfb && payload[0] !== 0xff);
}

async function* toAsyncIterable(source: MySqlLocalInfileSource): AsyncGenerator<Uint8Array> {
  if (source instanceof Uint8Array) {
    yield source;
    return;
  }
  if (source !== null && typeof source === 'object' && Symbol.asyncIterator in source) {
    yield* source as AsyncIterable<Uint8Array>;
    return;
  }
  if (source !== null && typeof source === 'object' && Symbol.iterator in source) {
    yield* source as Iterable<Uint8Array>;
    return;
  }
  throw new TypeError('LOCAL INFILE handlers must return bytes or an iterable of byte chunks');
}

async function* toLongDataIterable(source: MySqlLongDataSource): AsyncGenerator<string | Uint8Array> {
  if (typeof source === 'string' || source instanceof Uint8Array) {
    yield source;
    return;
  }
  if (source !== null && typeof source === 'object' && Symbol.asyncIterator in source) {
    yield* source as AsyncIterable<string | Uint8Array>;
    return;
  }
  if (source !== null && typeof source === 'object' && Symbol.iterator in source) {
    yield* source as Iterable<string | Uint8Array>;
    return;
  }
  throw new TypeError('Prepared long data sources must be text, bytes, or an iterable of chunks');
}

export class MySqlPreparedStatement {
  private closed = false;
  private closePromise: Promise<void> | undefined;

  constructor(
    readonly id: number,
    readonly parameterCount: number,
    private readonly executeStatement: (
      id: number,
      parameters: readonly MySqlParameter[],
      attributes?: MySqlQueryOptions['attributes'],
    ) => Promise<readonly MySqlQueryResult[]>,
    private readonly closeStatement: (id: number) => Promise<void>,
    private readonly isAvailable: () => boolean = () => true,
    private readonly executeStatementStream?: (
      id: number,
      parameters: readonly MySqlParameter[],
      onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
      fetchSize: number,
      attributes?: MySqlQueryOptions['attributes'],
    ) => Promise<readonly MySqlQuerySummary[]>,
    private readonly resetPreparedStatement?: (id: number) => Promise<void>,
  ) {}

  get isClosed(): boolean {
    return this.closed || !this.isAvailable();
  }

  invalidate(): void {
    this.closed = true;
    this.closePromise ??= Promise.resolve();
  }

  async execute(parameters: readonly MySqlParameter[] | MySqlQueryOptions = []): Promise<readonly MySqlQueryResult[]> {
    if (this.isClosed) {
      throw new MySqlError('Prepared statement has been closed', { code: 1243, sqlState: 'HY000' });
    }
    const options = normalizeQueryOptions(parameters);
    if (options.parameters.length !== this.parameterCount) {
      throw new RangeError(`Prepared statement expects ${this.parameterCount} parameters but received ${options.parameters.length}`);
    }
    return this.executeStatement(this.id, options.parameters, options.attributes);
  }

  async reset(): Promise<void> {
    if (this.isClosed) {
      throw new MySqlError('Prepared statement has been closed', { code: 1243, sqlState: 'HY000' });
    }
    if (this.resetPreparedStatement === undefined) {
      throw new MySqlError('Prepared statement reset is unavailable', { code: 1235, sqlState: '42000' });
    }
    await this.resetPreparedStatement(this.id);
  }

  async executeStream(
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    parameters: readonly MySqlParameter[] | MySqlPreparedStatementStreamOptions = [],
    fetchSize = 128,
  ): Promise<readonly MySqlQuerySummary[]> {
    if (this.isClosed) {
      throw new MySqlError('Prepared statement has been closed', { code: 1243, sqlState: 'HY000' });
    }
    if (typeof onRow !== 'function') {
      throw new TypeError('Prepared statement streaming requires an onRow callback');
    }
    const options = normalizeQueryOptions(parameters);
    const resolvedFetchSize = Array.isArray(parameters)
      ? fetchSize
      : (parameters as MySqlPreparedStatementStreamOptions).fetchSize ?? fetchSize;
    if (options.parameters.length !== this.parameterCount) {
      throw new RangeError(`Prepared statement expects ${this.parameterCount} parameters but received ${options.parameters.length}`);
    }
    if (!Number.isSafeInteger(resolvedFetchSize) || resolvedFetchSize < 1 || resolvedFetchSize > 0xffff_ffff) {
      throw new RangeError('fetchSize must be between 1 and 4294967295');
    }
    if (this.executeStatementStream === undefined) {
      throw new MySqlError('Prepared statement streaming is unavailable', { code: 1235, sqlState: '42000' });
    }
    return this.executeStatementStream(this.id, options.parameters, onRow, resolvedFetchSize, options.attributes);
  }

  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closed = true;
    this.closePromise = this.closeStatement(this.id).catch((cause: unknown) => {
      if (cause instanceof QueryStreamBusyError) {
        this.closed = false;
        this.closePromise = undefined;
      }
      throw cause;
    });
    return this.closePromise;
  }
}
