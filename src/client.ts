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
import {
  getCollationIdOfCharacterSet,
  getMySqlCharacterSetCollation,
  MYSQL_ASCII_COLLATION_ID,
} from './protocol/charset.js';
import { createCellReader, createTextRowReader, isUnreadableValueError } from './protocol/cells.js';
import { readSessionChanges, type SessionChanges } from './protocol/session-state.js';
import { mayChangeSession, maySelectDatabase, parseSetNamesCharacterSets } from './protocol/set-names.js';
import { isConnectionClosedError } from './protocol/socket-reader.js';
import {
  MYSQL_COMPRESSED_PACKET_HEADER_LENGTH,
  MYSQL_MAX_PACKET_PAYLOAD,
  MYSQL_PACKET_HEADER_LENGTH,
  MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES,
  PacketChannel,
} from './protocol/packet.js';
import { createBinaryRowReader, encodeQueryPacket, encodeStatementExecute } from './protocol/prepared.js';
import {
  encodeBinlogDumpCommand,
  encodeBinlogDumpGtidCommand,
  MySqlBinlogDecoder,
  MySqlBinlogReplicationStream,
} from './replication/index.js';
import type { MySqlBinlogReplicationOptions } from './replication/index.js';
import { formatGtidSet, parseGtidSet } from './replication/gtid.js';
import {
  decodeColumnDefinition,
  decodeEofPacket,
  decodeErrorPacket,
  decodeFieldListColumnDefinition,
  decodeHandshake,
  decodeMySqlString,
  decodeOkPacket,
  encodeHandshakeResponse,
  encodeChangeUserCommand,
  encodeMySqlString,
  encodeSslRequest,
  getMySqlCharacterEncoding,
  isEofPacket,
  isSupportedMySqlCharacterSet,
  MySqlCommand,
  MySqlCapability,
  MySqlCursorType,
  MySqlSetOption,
  MySqlServerStatus,
  MySqlResultsetMetadata,
  hasCapability,
} from './protocol/index.js';
import type { OkPacket } from './protocol/index.js';
import { MySqlLongData } from './types.js';
import { decodeRowArrays, decodeRows, rowDecoder, type MySqlRow, type MySqlValueDecoders } from './values.js';
import { iterate } from './iterate.js';
import { packageVersion } from './version.js';
import type {
  MySqlFieldValue,
  MySqlFieldListColumn,
  MySqlCallOptions,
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

/** A statement on the server, with what running it needs. */
interface ServerStatement {
  readonly statement: MySqlPreparedStatement;
  readonly sql: string;
  /** Whether running it could change session settings. */
  readonly mayChangeSession: boolean;
  /** Columns the server described last. It can leave them out of a result. */
  columns: readonly MySqlResultColumn[];
}

/** The start of a server response: an OK packet, or the columns of the rows that follow. */
type ResponseHead =
  | { readonly ok: OkPacket }
  | {
      readonly ok?: undefined;
      readonly columns: readonly MySqlResultColumn[];
      readonly metadataAvailable: boolean;
      readonly readRow: (packet: Buffer) => MySqlFieldValue[];
    };

interface ResultEnd {
  readonly statusFlags: number;
  readonly warningCount: number;
  readonly info: string;
  readonly sessionState?: Buffer;
}

type RowCallback = (row: MySqlQueryStreamRow) => void | Promise<void>;

const defaultMaximumMessageBytes = 64 * 1024 * 1024;

/** Callbacks of row iterators in this file. They run no code of the caller, so they cannot call the client again. */
const iteratorCallbacks = new WeakSet<RowCallback>();

interface QueryStreamCallbackScope {
  active: boolean;
}

class QueryStreamBusyError extends MySqlError {
  constructor() {
    super('Cannot run MySQL commands from a queryStream callback on the same client', { code: 'CR_COMMANDS_OUT_OF_SYNC' });
    this.name = 'QueryStreamBusyError';
  }
}

/**
 * One connection to a MySQL or MariaDB server. Open it with `MySqlProtocolClient.connect()`; calls run one after another.
 *
 * @example
 * const client = await MySqlProtocolClient.connect({ user: 'app', password, database: 'app' });
 * const users = await client.queryRows<{ id: number; name: string }>('SELECT id, name FROM users WHERE id = ?', [42]);
 * await client.close();
 */
export class MySqlProtocolClient {
  private stream: Duplex;
  private readonly socket: Socket;
  private channel: PacketChannel;
  private readonly options: MySqlProtocolClientOptions;
  private readonly configuredCharacterSet: number;
  /** Collation the client encodes SQL and text parameters with. */
  private characterSet: number;
  /** Collation of column names and messages, which differs after `SET character_set_results`. */
  private resultCharacterSet: number;
  private currentUser: string;
  /** False after a `USE` that the server did not report. */
  private isDatabaseKnown = true;
  private currentDatabase: string;
  private currentPassword: string;
  private currentAdditionalFactorPasswords: readonly string[];
  private currentAuthPluginName: MySqlAuthPlugin;
  private capabilities = 0;
  private secure = false;
  private multiStatementsEnabled = false;
  private setNamesCommand: Buffer | undefined;
  private connected = false;
  private destroyed = false;
  private closing = false;
  private queryQueue: Promise<void> = Promise.resolve();
  /** Signal of the operation that is running. */
  private activeSignal: AbortSignal | undefined;
  private cancelling: Promise<void> | undefined;
  private closePromise: Promise<void> | undefined;
  private binlogReplication: MySqlBinlogReplicationStream | undefined;
  private readonly preparedStatements = new Map<number, ServerStatement>();
  /** IDs of statements that `query()` keeps for the next call with the same SQL, least recently used first. */
  private readonly cachedStatements = new Map<string, number>();
  private readonly maximumCachedStatements: number;
  /** Whether the kept statements belong to an earlier default database. */
  private cachedStatementsStale = false;
  private readonly queryStreamCallbackContext = new AsyncLocalStorage<QueryStreamCallbackScope>();
  private readonly drainedLocalInfileErrors = new WeakSet<Error>();

  private constructor(socket: Socket, options: MySqlProtocolClientOptions) {
    this.socket = socket;
    this.stream = socket;
    this.options = options;
    this.configuredCharacterSet = options.characterSet ?? 45;
    this.characterSet = this.configuredCharacterSet;
    this.resultCharacterSet = this.configuredCharacterSet;
    this.maximumCachedStatements = options.statementCacheSize ?? 32;
    this.currentUser = options.user;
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

  /** Opens the connection, negotiates TLS, and logs in. Rejects with a `MySqlError` when the server refuses. */
  static async connect(options: MySqlProtocolClientOptions): Promise<MySqlProtocolClient> {
    validateOptions(options);
    const signal = options.signal;
    if (signal?.aborted) throw getConnectionAbortError(signal.reason);
    const socket = createConnection(getConnectionOptions(options));
    socket.setNoDelay(true);
    const timeoutMs = options.connectionTimeoutMs ?? 10_000;
    let timeout: NodeJS.Timeout | undefined;
    if (timeoutMs > 0) {
      timeout = setTimeout(() => socket.destroy(new MySqlError(`Connecting to MySQL took longer than ${timeoutMs} ms`, { code: 'CR_CONN_HOST_ERROR', fatal: true })), timeoutMs);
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
      throw toConnectionError(cause);
    } finally {
      if (timeout !== undefined) {
        clearTimeout(timeout);
      }
      signal?.removeEventListener('abort', abortConnection);
    }
  }

  /** Whether the connection can take another query. */
  get isConnected(): boolean {
    return this.hasLiveTransport && !this.closing;
  }

  /** Whether the connection is encrypted with TLS. */
  get isSecure(): boolean {
    return this.secure;
  }

  /** Whether one query may hold several statements separated by `;`. */
  get isMultiStatementsEnabled(): boolean {
    return this.multiStatementsEnabled;
  }

  /** Version the server reported when connecting. */
  get serverVersion(): string | undefined {
    return this.serverHandshake?.serverVersion;
  }

  /** Number of this session on the server, as used by `KILL QUERY`. */
  get connectionId(): number | undefined {
    return this.serverHandshake?.connectionId;
  }

  /** Server status after the last command, a combination of `MySqlServerStatus` values. */
  get statusFlags(): number {
    return this.status;
  }

  get lastSessionState(): Buffer | undefined {
    return this.latestSessionState === undefined ? undefined : Buffer.from(this.latestSessionState);
  }

  /**
   * Default database of the session, or an empty string when none is selected. It is `undefined` after a `USE` statement
   * on a server that does not report such changes, until `selectDatabase()` or `changeUser()`.
   */
  get database(): string | undefined {
    return this.isDatabaseKnown ? this.currentDatabase : undefined;
  }

  /** Whether the session is inside a transaction. */
  get inTransaction(): boolean {
    return (this.status & MySqlServerStatus.InTransaction) !== 0;
  }

  private serverHandshake: ReturnType<typeof decodeHandshake> | undefined;
  private status = MySqlServerStatus.AutoCommit;
  private latestSessionState: Buffer | undefined;

  /**
   * Runs SQL and returns one result per statement, with rows as text by position. Use `queryRows()` for typed objects.
   * With `parameters` the statement is prepared first, and `?` marks each value.
   */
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
      return this.runPrepared(sql, queryOptions, (id) => this.executeStatementOnQueue(id, parameterValues, queryOptions.attributes));
    }
    return this.enqueue(async () => {
      this.assertCommandReady();
      return this.queryTextOnQueue(sql, this.expectCharacterSets(sql), queryOptions.attributes);
    }, queryOptions.signal);
  }

  /**
   * Runs SQL and returns the rows of its first result set as objects, with values converted by column type
   * (see `decodeRows`).
   *
   * @example
   * const users = await client.queryRows<{ id: number; name: string | null }>('SELECT id, name FROM users WHERE id = ?', [42]);
   */
  async queryRows<Row extends object = MySqlRow>(sql: string, parameters?: readonly MySqlParameter[] | MySqlQueryOptions): Promise<Row[]> {
    return firstRows(await this.query(sql, parameters), decodeRows<Row>, this.options.decoders);
  }

  /** Reads the first result set as typed arrays, retaining columns with the same name. */
  async queryArrays<Row extends readonly unknown[] = unknown[]>(sql: string, parameters?: readonly MySqlParameter[] | MySqlQueryOptions): Promise<Row[]> {
    return firstRows(await this.query(sql, parameters), decodeRowArrays<Row>, this.options.decoders);
  }

  /** Prepares `sql` unless an earlier call left the statement on the server, and runs it, as one operation. */
  private runPrepared<T>(sql: string, options: NormalizedQueryOptions, execute: (statementId: number) => Promise<T>): Promise<T> {
    return this.enqueue(async () => {
      this.assertCommandReady();
      if (this.cachedStatementsStale) await this.closeCachedStatements();
      const cachedId = this.cachedStatements.get(sql);
      const cached = cachedId === undefined ? undefined : this.preparedStatements.get(cachedId)?.statement;
      const statement = cached ?? await this.prepareForQuery(sql);
      // Deleted and added again below, which makes it the most recently used one.
      this.cachedStatements.delete(sql);
      try {
        if (options.parameters.length !== statement.parameterCount) {
          throw new RangeError(`Prepared statement expects ${statement.parameterCount} parameters but received ${options.parameters.length}`);
        }
        this.activeSignal?.throwIfAborted();
        return await execute(statement.id);
      } finally {
        await this.keepStatement(sql, statement.id);
      }
    }, options.signal);
  }

  private async prepareForQuery(sql: string): Promise<MySqlPreparedStatement> {
    try {
      return await this.prepareOnQueue(sql);
    } catch (cause) {
      // The limit counts the statements of all sessions, so give back those this one only keeps for speed.
      if (!(cause instanceof MySqlError) || cause.code !== 'ER_MAX_PREPARED_STMT_COUNT_REACHED' || this.cachedStatements.size === 0) throw cause;
      await this.closeCachedStatements();
      return this.prepareOnQueue(sql);
    }
  }

  /** Keeps a statement for the next call, and removes the least recently used one when there are too many. */
  private async keepStatement(sql: string, statementId: number): Promise<void> {
    const entry = this.preparedStatements.get(statementId);
    if (entry === undefined) return;
    if (this.maximumCachedStatements === 0 || entry.mayChangeSession) {
      await this.closeStatementOnQueue(statementId);
      return;
    }
    this.cachedStatements.set(sql, statementId);
    if (this.cachedStatements.size > this.maximumCachedStatements) {
      const [oldestSql, oldestId] = this.cachedStatements.entries().next().value ?? [sql, statementId];
      this.cachedStatements.delete(oldestSql);
      await this.closeStatementOnQueue(oldestId);
    }
  }

  /** A statement keeps the database and SQL mode it was prepared with, so a change of either makes it wrong for `query()`. */
  private async closeCachedStatements(): Promise<void> {
    const ids = [...this.cachedStatements.values()];
    this.cachedStatements.clear();
    this.cachedStatementsStale = false;
    for (const id of ids) await this.closeStatementOnQueue(id);
  }

  /** Prepares for a text query, and returns the character set after each of its statements if it can change it. */
  private expectCharacterSets(sql: string): readonly number[] {
    return mayChangeSession(sql, this.multiStatementsEnabled) ? this.parseCharacterSets(sql) : [];
  }

  private parseCharacterSets(sql: string): readonly number[] {
    return parseSetNamesCharacterSets(
      sql,
      this.characterSet,
      this.serverHandshake?.characterSet,
      this.serverHandshake?.serverVersion ?? '',
    );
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
    if (this.cachedStatements.size > 0 && mayChangeSession(sql, this.multiStatementsEnabled)) await this.closeCachedStatements();
    return this.watchDatabase(sql, this.multiStatementsEnabled, () =>
      this.exchange(queryPacket, () => this.readResults(false, resultCharacterSets)));
  }

  /** Runs a statement. If it may select a database and the server does not report which, the database is unknown afterwards. */
  private async watchDatabase<T>(sql: string, multiStatements: boolean, run: () => Promise<T>): Promise<T> {
    if (!maySelectDatabase(sql, multiStatements)) return run();
    const wasKnown = this.isDatabaseKnown;
    this.isDatabaseKnown = false;
    try {
      return await run();
    } catch (cause) {
      // A single statement that failed has selected nothing.
      if (!multiStatements) this.isDatabaseKnown ||= wasKnown;
      throw cause;
    }
  }

  /** Sends a command and reads its response. A failure that leaves the connection in an unknown state closes it. */
  private async exchange<T>(command: Uint8Array, read: () => Promise<T>): Promise<T> {
    this.assertMessageSize(command);
    this.channel.resetSequenceId();
    try {
      await this.channel.writePacket(command);
      return await read();
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    }
  }

  private assertMessageSize(command: Uint8Array): void {
    const maximum = this.options.maxMessageBytes ?? defaultMaximumMessageBytes;
    if (command.byteLength > maximum) {
      throw new MySqlError(`The statement and its parameters take ${command.byteLength} bytes, more than maxMessageBytes (${maximum})`, { code: 'ER_NET_PACKET_TOO_LARGE' });
    }
  }

  /** Sends a command that the server answers with an OK or, in some versions, an EOF packet. */
  private exchangeForOk(command: Uint8Array): Promise<void> {
    return this.exchange(command, async () => {
      const response = await this.nextPacket();
      this.throwOnError(response);
      this.applyOkOrEof(response);
    });
  }

  private applyOkOrEof(response: Buffer): void {
    if (response[0] === 0xfe && isEofPacket(response) && !(response.length > 5 && hasCapability(this.capabilities, MySqlCapability.DeprecateEof))) {
      this.updateStatus(decodeEofPacket(response).statusFlags);
    } else {
      this.applyOk(decodeOkPacket(response, this.capabilities, this.resultCharacterSet));
    }
  }

  private nextPacket(): Buffer | Promise<Buffer> {
    return this.channel.tryReadPacket() ?? this.channel.readPacket();
  }

  /** Prepares a statement on the server. Close it when you no longer need it. */
  async prepare(sql: string, options: MySqlCallOptions = {}): Promise<MySqlPreparedStatement> {
    if (typeof sql !== 'string' || sql.includes('\0')) {
      throw new TypeError('Statement text must be a string without zero bytes');
    }
    return this.enqueue(async () => {
      const statement = await this.prepareOnQueue(sql);
      if (options.signal?.aborted === true) {
        // The caller gets no statement to close.
        await this.closeStatementOnQueue(statement.id);
        throw options.signal.reason;
      }
      return statement;
    }, options.signal);
  }

  /**
   * Reads the rows of the first result set as they arrive, as objects like `queryRows()` returns.
   * Leaving the loop early stops the query and keeps the connection. Use another
   * connection for queries inside the loop, because this one is busy until the loop ends.
   *
   * @example
   * for await (const event of client.queryStream<{ id: number }>('SELECT id FROM events WHERE day = ?', ['2030-05-01'])) {
   *   console.log(event.id);
   * }
   */
  queryStream<Row extends object = MySqlRow>(
    sql: string,
    parameters?: readonly MySqlParameter[] | MySqlQueryOptions,
  ): AsyncGenerator<Row, void, undefined>;
  /** Calls `onRow` for each row of every result set, with the text by position, and returns a summary of each. */
  queryStream(
    sql: string,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    options?: MySqlQueryStreamOptions,
  ): Promise<readonly MySqlQuerySummary[]>;
  queryStream<Row extends object>(
    sql: string,
    second?: readonly MySqlParameter[] | MySqlQueryOptions | ((row: MySqlQueryStreamRow) => void | Promise<void>),
    options?: MySqlQueryStreamOptions,
  ): AsyncGenerator<Row, void, undefined> | Promise<readonly MySqlQuerySummary[]> {
    if (typeof second === 'function') return this.streamRows(sql, second, options);
    const queryOptions = normalizeQueryOptions(second);
    return iterateRows((onRow, signal) => this.streamRows(sql, onRow, { ...queryOptions, signal }), queryOptions.signal, this.options.decoders);
  }

  private async streamRows(
    sql: string,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    options?: MySqlQueryStreamOptions,
  ): Promise<readonly MySqlQuerySummary[]> {
    if (typeof sql !== 'string' || sql.includes('\0')) {
      throw new TypeError('Query text must be a string without zero bytes');
    }
    const queryOptions = normalizeQueryOptions(options);
    if (queryOptions.parameters.length > 0) {
      return this.runPrepared(sql, queryOptions, (id) =>
        this.executeStatementStreamOnQueue(id, queryOptions.parameters, onRow, undefined, queryOptions.attributes));
    }
    return this.enqueue(async () => {
      this.assertCommandReady();
      const resultCharacterSets = this.expectCharacterSets(sql);
      const queryPacket = encodeQueryPacket(
        sql,
        queryOptions.attributes,
        this.characterSet,
        hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
      );
      if (this.cachedStatements.size > 0 && mayChangeSession(sql, this.multiStatementsEnabled)) await this.closeCachedStatements();
      return this.watchDatabase(sql, this.multiStatementsEnabled, () =>
        this.exchange(queryPacket, () => this.readResultStreams(false, onRow, resultCharacterSets)));
    }, queryOptions.signal);
  }

  /** Checks that the server answers. */
  async ping(): Promise<void> {
    await this.enqueue(async () => {
      this.assertCommandReady();
      await this.exchangeForOk(Buffer.from([MySqlCommand.Ping]));
    });
  }

  /** Returns the server's one-line status text. */
  async statistics(): Promise<string> {
    return this.enqueue(async () => {
      this.assertCommandReady();
      return this.exchange(Buffer.from([MySqlCommand.Statistics]), async () => {
        const response = await this.nextPacket();
        this.throwOnError(response);
        return decodeMySqlString(response, this.characterSet);
      });
    });
  }

  /** Asks the server to write debug information to its log. */
  async debug(): Promise<void> {
    await this.enqueue(async () => {
      this.assertCommandReady();
      await this.exchangeForOk(Buffer.from([MySqlCommand.Debug]));
    });
  }

  /** Returns the columns of a table. `wildcard` filters names like `LIKE`. */
  async listFields(table: string, wildcard = ''): Promise<readonly MySqlFieldListColumn[]> {
    if (typeof table !== 'string' || table.length === 0 || table.includes('\0')) {
      throw new TypeError('Table name must be non-empty and contain no zero byte');
    }
    if (typeof wildcard !== 'string' || wildcard.includes('\0')) {
      throw new TypeError('Field wildcard must be a string without zero bytes');
    }
    return this.enqueue(async () => {
      this.assertCommandReady();
      const command = new BufferWriter()
        .writeUInt8(MySqlCommand.FieldList)
        .writeBytes(encodeMySqlString(table, this.characterSet))
        .writeUInt8(0)
        .writeBytes(encodeMySqlString(wildcard, this.characterSet))
        .toBuffer();
      return this.exchange(command, async () => {
        const columns: MySqlFieldListColumn[] = [];
        for (;;) {
          const packet = await this.nextPacket();
          this.throwOnError(packet);
          if (packet[0] === 0xfe && packet.length > 5 && hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) {
            this.applyOk(decodeOkPacket(packet, this.capabilities, this.resultCharacterSet));
            break;
          }
          if (isEofPacket(packet)) {
            this.updateStatus(decodeEofPacket(packet).statusFlags);
            break;
          }
          const { defaultValue, ...definition } = decodeFieldListColumnDefinition(packet, this.resultCharacterSet);
          const column = { ...definition, index: columns.length };
          columns.push(Object.freeze({
            ...column,
            defaultValue: defaultValue === null
              ? null
              : createCellReader(column, this.resultCharacterSet, this.options.decodeValuesAs === 'buffer')(defaultValue, 0, defaultValue.length),
          }));
        }
        return Object.freeze(columns);
      });
    });
  }

  /** Makes `database` the default for later queries, like `USE`. */
  async selectDatabase(database: string): Promise<void> {
    if (typeof database !== 'string') {
      throw new TypeError('Database name must be a string');
    }
    if (database.includes('\0')) {
      throw new TypeError('Database name cannot contain a zero byte');
    }
    await this.enqueue(async () => {
      this.assertCommandReady();
      await this.closeCachedStatements();
      await this.exchangeForOk(new BufferWriter().writeUInt8(MySqlCommand.InitDb).writeBytes(encodeMySqlString(database, this.characterSet)).toBuffer());
      this.changeDatabase(database);
    });
  }

  /** Logs in as another user on the same connection and clears the session. */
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
      const attributes = this.options.connectAttributes ?? { _client_name: 'mysql-protocol', _client_version: packageVersion };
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
        this.currentUser = requestedOptions.user;
        this.currentDatabase = database;
        this.isDatabaseKnown = true;
        this.characterSet = characterSet;
        this.resultCharacterSet = characterSet;
        this.setNamesCommand = undefined;
        this.currentPassword = password;
        this.currentAdditionalFactorPasswords = [...additionalFactorPasswords];
        this.currentAuthPluginName = authPluginName;
      } catch (cause) {
        this.destroy(cause instanceof Error ? cause : new Error(String(cause)));
        throw cause;
      }
    });
  }

  /** Clears the session: transaction, variables, temporary tables, and prepared statements. The default database stays. */
  async resetConnection(): Promise<void> {
    await this.enqueue(async () => {
      this.assertCommandReady();
      const reset = Buffer.from([MySqlCommand.ResetConnection]);
      const setCharacterSet = this.getSetNamesCommand();
      if (!this.channel.canPipeline) {
        await this.exchangeForOk(reset);
        this.afterReset();
        await this.restoreCharacterSet(() => this.exchange(setCharacterSet, () => this.readResults(false)));
        return;
      }
      // Both commands leave together, which saves the pool a round trip each time it takes a connection back.
      try {
        await this.channel.writeCommands([reset, setCharacterSet]);
        this.channel.expectResponse();
        const response = await this.nextPacket();
        const refused = response[0] === 0xff ? decodeErrorPacket(response, this.resultCharacterSet, this.capabilities) : undefined;
        if (refused === undefined) {
          this.applyOkOrEof(response);
          this.afterReset();
        }
        await this.restoreCharacterSet(async () => {
          this.channel.expectResponse();
          await this.readResults(false);
        });
        if (refused !== undefined) throw refused;
      } catch (cause) {
        this.destroyAfterConnectionFailure(cause);
        throw cause;
      }
    });
  }

  private afterReset(): void {
    this.invalidatePreparedStatements();
    this.characterSet = this.configuredCharacterSet;
    this.resultCharacterSet = this.configuredCharacterSet;
  }

  private async restoreCharacterSet(restore: () => Promise<unknown>): Promise<void> {
    try {
      await restore();
      // Also when the server refused the reset before, so that statements of the old character set are prepared again.
      this.characterSet = this.configuredCharacterSet;
      this.resultCharacterSet = this.configuredCharacterSet;
      this.cachedStatementsStale = this.cachedStatements.size > 0;
    } catch (cause) {
      if (toConnectionError(cause) !== cause) throw cause;
      const error = new MySqlError('Unable to restore the configured MySQL collation after connection reset', { fatal: true, cause });
      this.destroy(error);
      throw error;
    }
  }

  private getSetNamesCommand(): Buffer {
    if (this.setNamesCommand === undefined) {
      const { collationName, characterSetName } = getMySqlCharacterSetCollation(this.configuredCharacterSet);
      this.setNamesCommand = encodeQueryPacket(
        `SET NAMES ${characterSetName} COLLATE ${collationName}`,
        undefined,
        // Only ASCII, which has the same bytes in every character set the session can have here.
        MYSQL_ASCII_COLLATION_ID,
        hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
      );
    }
    return this.setNamesCommand;
  }

  /** Changes the character set of the session, given one of its collation IDs. */
  async setCharacterSet(characterSet: number): Promise<void> {
    getMySqlCharacterEncoding(characterSet);
    await this.enqueue(async () => {
      this.assertCommandReady();
      if (this.characterSet === characterSet && this.resultCharacterSet === characterSet) {
        return;
      }
      const { collationName, characterSetName } = getMySqlCharacterSetCollation(characterSet);
      const sql = `SET NAMES ${characterSetName} COLLATE ${collationName}`;
      await this.queryTextOnQueue(sql, [characterSet]);
    });
  }

  /** Allows or forbids several statements in one query for the rest of the session. */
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
        throw new MySqlError('MySQL server does not support multi-statement queries', { code: 'ER_NOT_SUPPORTED_YET' });
      }
      await this.exchangeForOk(new BufferWriter()
        .writeUInt8(MySqlCommand.SetOption)
        .writeUInt16LE(enabled ? MySqlSetOption.MultiStatementsOn : MySqlSetOption.MultiStatementsOff)
        .toBuffer());
      this.multiStatementsEnabled = enabled;
    });
  }

  /** Streams decoded binary log events from a file position or GTID set. The connection does nothing else until the stream ends. */
  async startBinlogReplication(options: MySqlBinlogReplicationOptions): Promise<MySqlBinlogReplicationStream> {
    return this.enqueue(async () => {
      this.assertCommandReady();
      const isMariaDb = /mariadb/i.test(this.serverHandshake?.serverVersion ?? '');
      const checksumSetup = isMariaDb
        ? 'SET @master_binlog_checksum = @@global.binlog_checksum'
        : "SET @source_binlog_checksum = 'ALL'";
      await this.queryTextOnQueue(checksumSetup);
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
      options.signal?.throwIfAborted();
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
      }, this.characterSet, this.capabilities, options.serverId === 0 && options.nonBlocking !== true, options.signal);
      this.binlogReplication = replication;
      if (options.signal?.aborted === true) {
        replication.close();
        throw options.signal.reason;
      }
      return replication;
    }, options.signal);
  }

  private async prepareOnQueue(sql: string): Promise<MySqlPreparedStatement> {
    this.assertCommandReady();
    const command = new BufferWriter().writeUInt8(MySqlCommand.StmtPrepare).writeBytes(encodeMySqlString(sql, this.characterSet)).toBuffer();
    return this.exchange(command, async () => {
      const response = await this.nextPacket();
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
        await this.readMetadataEnd();
      }
      if (metadataAvailable && columnCount > 0) {
        columns = await this.readColumns(columnCount);
        await this.readMetadataEnd();
      }
      const statement = new MySqlPreparedStatement(statementId, parameterCount, {
        decoders: this.options.decoders,
        isAvailable: () => this.isConnected,
        execute: (options) => this.enqueue(
          () => this.executeStatementOnQueue(statementId, options.parameters, options.attributes),
          options.signal,
        ),
        executeStream: (onRow, options) => this.enqueue(
          () => this.executeStatementStreamOnQueue(statementId, options.parameters, onRow, options.fetchSize, options.attributes),
          options.signal,
        ),
        reset: () => this.enqueue(() => this.resetStatementOnQueue(statementId)),
        close: () => this.enqueue(() => this.closeStatementOnQueue(statementId)),
      });
      this.preparedStatements.set(statementId, {
        statement,
        sql,
        mayChangeSession: mayChangeSession(sql, false),
        columns,
      });
      return statement;
    });
  }

  /** Sends long parameters ahead, and returns the packet that runs the statement. */
  private async startStatementOnQueue(
    entry: ServerStatement,
    parameters: readonly MySqlParameter[],
    cursorType: MySqlCursorType,
    attributes: MySqlQueryOptions['attributes'],
  ): Promise<Buffer> {
    const statementId = entry.statement.id;
    const executePacket = encodeStatementExecute(
      statementId,
      parameters,
      this.characterSet,
      cursorType,
      attributes,
      hasCapability(this.capabilities, MySqlCapability.QueryAttributes),
    );
    // Checked first, because the server would keep the long data for the next run of the statement.
    this.assertMessageSize(executePacket);
    if (entry.mayChangeSession) await this.closeCachedStatements();
    await this.sendStatementLongDataOnQueue(statementId, parameters);
    return executePacket;
  }

  private getStatement(statementId: number): ServerStatement {
    this.assertCommandReady();
    const entry = this.preparedStatements.get(statementId);
    if (entry === undefined) {
      throw new MySqlError('Prepared statement is closed or no longer available', { code: 'ER_UNKNOWN_STMT_HANDLER' });
    }
    return entry;
  }

  private async executeStatementOnQueue(
    statementId: number,
    parameters: readonly MySqlParameter[],
    attributes?: MySqlQueryOptions['attributes'],
  ): Promise<readonly MySqlQueryResult[]> {
    const entry = this.getStatement(statementId);
    const resultCharacterSets = entry.mayChangeSession ? this.parseCharacterSets(entry.sql) : [];
    const executePacket = await this.startStatementOnQueue(entry, parameters, MySqlCursorType.NoCursor, attributes);
    return this.watchDatabase(entry.sql, false, () =>
      this.exchange(executePacket, () => this.readResults(true, resultCharacterSets, entry)));
  }

  private async executeStatementStreamOnQueue(
    statementId: number,
    parameters: readonly MySqlParameter[],
    onRow: RowCallback,
    /** Rows per fetch from a cursor. Without it, the server sends all rows at once and the socket sets the pace. */
    fetchSize: number | undefined,
    attributes?: MySqlQueryOptions['attributes'],
  ): Promise<readonly MySqlQuerySummary[]> {
    const entry = this.getStatement(statementId);
    const resultCharacterSets = entry.mayChangeSession ? this.parseCharacterSets(entry.sql) : [];
    const cursorType = fetchSize === undefined ? MySqlCursorType.NoCursor : MySqlCursorType.ReadOnly;
    const executePacket = await this.startStatementOnQueue(entry, parameters, cursorType, attributes);
    return this.watchDatabase(entry.sql, false, () =>
      this.exchange(executePacket, () => this.readResultStreams(true, onRow, resultCharacterSets, entry, fetchSize)));
  }

  private async closeStatementOnQueue(statementId: number): Promise<void> {
    const entry = this.preparedStatements.get(statementId);
    this.preparedStatements.delete(statementId);
    entry?.statement.invalidate();
    if (entry === undefined || !this.hasLiveTransport || this.binlogReplication !== undefined) return;
    this.channel.resetSequenceId();
    try {
      await this.channel.writePacket(new BufferWriter().writeUInt8(MySqlCommand.StmtClose).writeUInt32LE(statementId).toBuffer());
    } catch (cause) {
      this.destroyAfterConnectionFailure(cause);
      throw cause;
    }
  }

  private async sendStatementLongDataOnQueue(statementId: number, parameters: readonly MySqlParameter[]): Promise<void> {
    const longDataIndexes = parameters.flatMap((parameter, index) => parameter instanceof MySqlLongData ? [index] : []);
    if (longDataIndexes.length === 0) {
      return;
    }
    const maximumDataBytes = Math.min(
      (this.options.maxMessageBytes ?? defaultMaximumMessageBytes) - 7,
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
        for await (const chunk of abortable(toLongDataIterable(parameter.source), this.activeSignal)) {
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
    this.getStatement(statementId);
    await this.exchangeForOk(new BufferWriter().writeUInt8(MySqlCommand.StmtReset).writeUInt32LE(statementId).toBuffer());
  }

  /** Finishes the queries already accepted, then closes the connection. Later calls are rejected. */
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

  /** Same as `close()`, for `await using`. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  /** Closes the connection at once. Running queries fail. */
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
    // A refusal such as "Too many connections" comes before the two sides agreed on anything.
    if (initial[0] === 0xff) throw decodeErrorPacket(initial, this.characterSet);
    const handshake = decodeHandshake(initial);
    this.serverHandshake = handshake;

    const sslMode = this.options.ssl ?? false;
    const wantsTls = sslMode !== false;
    const canUseTls = hasCapability(handshake.capabilities, MySqlCapability.Ssl);
    const tlsRequired = sslMode === true || (typeof sslMode === 'object' && sslMode !== null);
    const useTls = wantsTls && canUseTls && !(this.options.socketPath !== undefined && sslMode === 'prefer');
    if (wantsTls && !canUseTls && tlsRequired) {
      throw new MySqlError('MySQL server does not support TLS', { code: 'CR_SSL_CONNECTION_ERROR', fatal: true });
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
      attributes: this.options.connectAttributes ?? { _client_name: 'mysql-protocol', _client_version: packageVersion },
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
      socket: this.socket,
      ...(host === undefined ? {} : { host }),
      ...(servername === undefined ? {} : { servername }),
    };
    const tlsSocket = connectTls(tlsOptions) as TLSSocket;
    try {
      await once(tlsSocket, 'secureConnect');
    } catch (cause) {
      tlsSocket.destroy();
      throw new MySqlError('TLS handshake with MySQL server failed', { code: 'CR_SSL_CONNECTION_ERROR', fatal: true, cause });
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
        this.applyOk(decodeOkPacket(packet, this.capabilities, successCharacterSet));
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
          code: 'CR_AUTH_PLUGIN_ERR',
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
      throw new MySqlError(`MySQL authentication factor ${factorIndex + 1} requires a password`, { code: 'ER_ACCESS_DENIED_ERROR' });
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
      code: 'CR_AUTH_PLUGIN_ERR',
      fatal: true,
    });
  }

  /** Reads every result of a command. An error of one value or file is reported after the last one, so the connection stays usable. */
  private async readResults(
    binary: boolean,
    resultCharacterSets: readonly number[] = [],
    entry?: ServerStatement,
  ): Promise<readonly MySqlQueryResult[]> {
    const results: MySqlQueryResult[] = [];
    let unreadable: unknown;
    const { error } = await this.readResponses(resultCharacterSets, async (first, index) => {
      const head = await this.readResponseHead(first, binary, entry);
      if (head.ok !== undefined) {
        const { ok } = head;
        this.applyOk(ok);
        results.push(Object.freeze({
          columns: noColumns,
          rows: noRows,
          affectedRows: ok.affectedRows,
          insertId: ok.lastInsertId,
          warningCount: ok.warningCount,
          statusFlags: ok.statusFlags,
          info: ok.info,
          ...(ok.sessionState === undefined ? {} : { sessionState: ok.sessionState }),
        }));
        return ok.statusFlags;
      }
      const rows: (readonly MySqlFieldValue[])[] = [];
      const { end, error: valueError } = await this.readRows(head.readRow, (row) => {
        rows.push(Object.freeze(row));
      });
      unreadable ??= valueError;
      this.checkMetadata(binary, head.metadataAvailable, end);
      this.updateStatus(end.statusFlags, end.sessionState);
      results.push(Object.freeze({
        columns: head.columns,
        rows: Object.freeze(rows),
        ...(head.metadataAvailable ? {} : { metadataAvailable: false }),
        affectedRows: 0n,
        insertId: 0n,
        warningCount: end.warningCount,
        statusFlags: end.statusFlags,
        info: end.info,
        ...(end.sessionState === undefined ? {} : { sessionState: end.sessionState }),
      }));
      if (entry !== undefined && index === 0 && head.metadataAvailable) entry.columns = head.columns;
      return end.statusFlags;
    });
    this.throwDeferred(error, unreadable);
    return Object.freeze(results);
  }

  private async readResultStreams(
    binary: boolean,
    onRow: RowCallback,
    resultCharacterSets: readonly number[],
    entry?: ServerStatement,
    fetchSize?: number,
  ): Promise<readonly MySqlQuerySummary[]> {
    const summaries: MySqlQuerySummary[] = [];
    let unreadable: unknown;
    const { error } = await this.readResponses(resultCharacterSets, async (first, resultIndex) => {
      const head = await this.readResponseHead(first, binary, entry);
      if (head.ok !== undefined) {
        const { ok } = head;
        this.applyOk(ok);
        summaries.push(toSummary(noColumns, ok.affectedRows, ok.lastInsertId, ok));
        return ok.statusFlags;
      }
      const { columns, metadataAvailable } = head;
      const deliver = this.createRowDelivery(resultIndex, columns, metadataAvailable, onRow);
      let { end, error: valueError } = await this.readRows(head.readRow, deliver);
      this.checkMetadata(binary, metadataAvailable, end);
      let sessionState = end.sessionState;
      while (entry !== undefined && fetchSize !== undefined && resultIndex === 0 && (end.statusFlags & MySqlServerStatus.CursorExists) !== 0) {
        if (this.activeSignal?.aborted === true || valueError !== undefined) {
          await this.resetStatementOnQueue(entry.statement.id);
          throw valueError ?? new MySqlError('Query execution was interrupted', { code: 'ER_QUERY_INTERRUPTED' });
        }
        this.channel.resetSequenceId();
        await this.channel.writePacket(new BufferWriter()
          .writeUInt8(MySqlCommand.StmtFetch)
          .writeUInt32LE(entry.statement.id)
          .writeUInt32LE(fetchSize)
          .toBuffer());
        ({ end, error: valueError } = await this.readRows(head.readRow, deliver, fetchSize));
        sessionState = end.sessionState ?? sessionState;
      }
      unreadable ??= valueError;
      this.updateStatus(end.statusFlags, sessionState);
      summaries.push(toSummary(columns, 0n, 0n, { ...end, ...(sessionState === undefined ? {} : { sessionState }) }, metadataAvailable));
      if (entry !== undefined && resultIndex === 0 && metadataAvailable) entry.columns = columns;
      return end.statusFlags;
    });
    this.throwDeferred(error, unreadable);
    return Object.freeze(summaries);
  }

  /** Calls `read` for each result of a command, and serves the files that LOAD DATA LOCAL asks for in between. */
  private async readResponses(
    resultCharacterSets: readonly number[],
    read: (first: Buffer, index: number) => Promise<number>,
  ): Promise<{ readonly error: Error | undefined }> {
    let error: Error | undefined;
    for (let index = 0; ; index += 1) {
      const response = await this.handleLocalInfileRequests(await this.nextPacket());
      error ??= response.error;
      this.throwOnError(response.packet);
      const characterSet = resultCharacterSets[index];
      // The parsed value is the character set after the statement, also when it did not change. The session state that newer servers
      // report is more exact, because it tells the character set of results apart.
      if (characterSet !== undefined && (characterSet !== this.characterSet || !hasCapability(this.capabilities, MySqlCapability.SessionTrack))) {
        this.characterSet = characterSet;
        this.resultCharacterSet = characterSet;
      }
      const statusFlags = await read(response.packet, index);
      if ((statusFlags & MySqlServerStatus.MoreResultsExists) === 0) return { error };
    }
  }

  private throwDeferred(fileError: Error | undefined, valueError: unknown): void {
    if (fileError !== undefined) {
      this.markDrainedLocalInfileError(fileError);
      throw fileError;
    }
    if (valueError !== undefined) throw valueError;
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
      packet = await this.nextPacket();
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
      const chunkSize = Math.min(this.options.maxMessageBytes ?? defaultMaximumMessageBytes, MYSQL_MAX_PACKET_PAYLOAD);
      for await (const chunk of abortable(toAsyncIterable(source), this.activeSignal)) {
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
    // An empty packet ends the file. Wait until the server has stopped the statement, so it does not keep half a file.
    await this.cancelling;
    await this.channel.writePacket(Buffer.alloc(0));
    return localInfileError;
  }

  private async readResponseHead(first: Buffer, binary: boolean, entry: ServerStatement | undefined): Promise<ResponseHead> {
    if (first[0] === 0x00 && !isOptionalMetadataResultsetHeader(first, this.capabilities)) {
      return { ok: decodeOkPacket(first, this.capabilities, this.resultCharacterSet) };
    }
    const countReader = new BufferReader(first);
    const columnCount = countReader.readLengthEncodedNumber(0xffff);
    if (columnCount === null || columnCount === 0) {
      throw new MySqlProtocolError('Result set has an invalid column count');
    }
    const metadataAvailable = hasCapability(this.capabilities, MySqlCapability.OptionalResultsetMetadata)
      ? readMetadataFollows(countReader)
      : true;
    countReader.assertDone();
    if (binary && !metadataAvailable && entry?.columns.length !== columnCount) {
      throw new MySqlProtocolError('Prepared result set omitted column metadata and no matching prepared metadata is available');
    }
    const columns = metadataAvailable
      ? await this.readColumns(columnCount)
      : binary ? entry?.columns ?? noColumns : noColumns;
    await this.readMetadataEnd();
    const asBytes = this.options.decodeValuesAs === 'buffer';
    const readRow = binary
      ? createBinaryRowReader(columns, this.resultCharacterSet, asBytes)
      : createTextRowReader(columns, columnCount, this.resultCharacterSet, asBytes);
    return { columns, metadataAvailable, readRow };
  }

  /** Reads rows up to the packet that ends them. After an unreadable value, the other rows are skipped. */
  private async readRows(
    readRow: (packet: Buffer) => MySqlFieldValue[],
    deliver: (row: MySqlFieldValue[]) => void | Promise<void>,
    maximumRows = Number.MAX_SAFE_INTEGER,
  ): Promise<{ end: ResultEnd; error: unknown }> {
    let error: unknown;
    for (let count = 0; ; count += 1) {
      const packet = this.channel.tryReadPacket() ?? await this.channel.readPacket();
      this.throwOnError(packet);
      if (packet[0] === 0xfe && this.isResultTerminator(packet)) {
        return { end: this.decodeResultTerminator(packet), error };
      }
      if (count >= maximumRows) {
        throw new MySqlProtocolError('COM_STMT_FETCH returned more rows than requested');
      }
      if (error !== undefined) continue;
      let row: MySqlFieldValue[];
      try {
        row = readRow(packet);
      } catch (cause) {
        if (!isUnreadableValueError(cause)) throw cause;
        error = cause;
        continue;
      }
      const delivered = deliver(row);
      if (delivered !== undefined) await delivered;
    }
  }

  private checkMetadata(binary: boolean, metadataAvailable: boolean, end: ResultEnd): void {
    if (binary && !metadataAvailable && (end.statusFlags & MySqlServerStatus.MetadataChanged) !== 0) {
      throw new MySqlProtocolError('Prepared result metadata changed while the response omitted column definitions');
    }
  }

  /** Returns a function that passes rows to `onRow`. An error of the callback closes the connection. */
  private createRowDelivery(
    resultIndex: number,
    columns: readonly MySqlResultColumn[],
    metadataAvailable: boolean,
    onRow: RowCallback,
  ): (row: MySqlFieldValue[]) => void | Promise<void> {
    const toStreamRow = (row: MySqlFieldValue[]): MySqlQueryStreamRow => metadataAvailable
      ? { resultIndex, columns, row: Object.freeze(row) }
      : { resultIndex, columns, metadataAvailable: false, row: Object.freeze(row) };
    if (iteratorCallbacks.has(onRow)) {
      return (row) => this.activeSignal?.aborted === true ? undefined : onRow(toStreamRow(row));
    }
    return async (row) => {
      if (this.activeSignal?.aborted === true) return;
      const scope: QueryStreamCallbackScope = { active: true };
      try {
        await this.queryStreamCallbackContext.run(scope, () => onRow(Object.freeze(toStreamRow(row))));
      } catch (cause) {
        this.destroyed = true;
        this.connected = false;
        this.stream.destroy(cause instanceof Error ? cause : new Error(String(cause)));
        throw cause;
      } finally {
        scope.active = false;
      }
    };
  }

  private async readColumns(columnCount: number): Promise<readonly MySqlResultColumn[]> {
    const columns: MySqlResultColumn[] = [];
    for (let index = 0; index < columnCount; index += 1) {
      const packet = this.channel.tryReadPacket() ?? await this.channel.readPacket();
      this.throwOnError(packet);
      columns.push(Object.freeze({ ...decodeColumnDefinition(packet, this.resultCharacterSet), index }));
    }
    return Object.freeze(columns);
  }

  /** Reads the EOF packet after column definitions, which only older servers send. */
  private async readMetadataEnd(): Promise<void> {
    if (hasCapability(this.capabilities, MySqlCapability.DeprecateEof)) return;
    const packet = await this.nextPacket();
    this.throwOnError(packet);
    if (!isEofPacket(packet)) {
      throw new MySqlProtocolError('Column definitions are missing their EOF packet');
    }
  }

  private decodeResultTerminator(packet: Buffer): ResultEnd {
    return hasCapability(this.capabilities, MySqlCapability.DeprecateEof)
      ? decodeOkPacket(packet, this.capabilities, this.resultCharacterSet)
      : { ...decodeEofPacket(packet), info: '' };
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
        const ok = decodeOkPacket(packet, this.capabilities, this.resultCharacterSet);
        return ok.affectedRows === 0n && ok.lastInsertId === 0n;
      } catch {
        return false;
      }
    }
    return isEofPacket(packet);
  }

  private throwOnError(packet: Buffer): void {
    if (packet[0] === 0xff) {
      throw decodeErrorPacket(packet, this.resultCharacterSet, this.capabilities);
    }
  }

  private applyOk(ok: OkPacket): void {
    this.updateStatus(ok.statusFlags, ok.sessionState);
  }

  private updateStatus(status: number, sessionState?: Buffer): void {
    this.status = status;
    this.latestSessionState = sessionState === undefined ? undefined : Buffer.from(sessionState);
    if (sessionState === undefined || sessionState.length === 0) return;
    let changes: SessionChanges;
    try {
      changes = readSessionChanges(sessionState);
    } catch {
      return;
    }
    if (changes.database !== undefined) this.changeDatabase(changes.database);
    this.followCharacterSets(changes.variables);
  }

  /**
   * Follows a statement that changed character sets, also one that the client cannot recognize, such as a procedure call. In a
   * character set this package cannot encode, only ASCII text can be sent, because its bytes are the same in all of them.
   */
  private followCharacterSets(variables: ReadonlyMap<string, string>): void {
    const client = variables.get('character_set_client');
    if (client !== undefined) {
      this.characterSet = withCharacterSet(this.characterSet, client) ?? MYSQL_ASCII_COLLATION_ID;
    }
    const results = variables.get('character_set_results');
    // Without a character set for results, the server sends names and messages in UTF-8.
    if (results !== undefined) this.resultCharacterSet = withCharacterSet(this.resultCharacterSet, results) ?? 45;
  }

  private changeDatabase(database: string): void {
    if (this.isDatabaseKnown && database === this.currentDatabase) return;
    this.isDatabaseKnown = true;
    this.currentDatabase = database;
    this.cachedStatementsStale = this.cachedStatements.size > 0;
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
      throw new MySqlError('MySQL client is not connected', { code: 'CR_SERVER_GONE_ERROR', fatal: true });
    }
  }

  private get hasLiveTransport(): boolean {
    return this.connected && !this.destroyed && !this.socket.destroyed && !this.stream.destroyed;
  }

  private assertCommandReady(): void {
    this.assertConnected();
    if (this.binlogReplication !== undefined) {
      throw new MySqlError('The MySQL connection is streaming binlog events', { code: 'CR_COMMANDS_OUT_OF_SYNC' });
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
    for (const { statement } of this.preparedStatements.values()) {
      statement.invalidate();
    }
    this.preparedStatements.clear();
    this.cachedStatements.clear();
    this.cachedStatementsStale = false;
  }

  /** Runs one operation at a time. Aborting skips an operation that is still waiting and stops one that is running. */
  private enqueue<T>(operation: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    if (this.queryStreamCallbackContext.getStore()?.active === true) {
      return Promise.reject(new QueryStreamBusyError());
    }
    if (signal?.aborted === true) return Promise.reject(signal.reason);
    if (this.closing) {
      return Promise.reject(new MySqlError('MySQL client is closing', { code: 'CR_SERVER_GONE_ERROR', fatal: true }));
    }
    const run = signal === undefined ? operation : () => this.runCancellable(operation, signal);
    const result = this.queryQueue.then(run).catch((cause: unknown) => {
      throw toConnectionError(cause);
    });
    this.queryQueue = result.then(() => undefined, () => undefined);
    return signal === undefined ? result : rejectOnAbort(result, signal);
  }

  private async runCancellable<T>(operation: () => Promise<T>, signal: AbortSignal): Promise<T> {
    signal.throwIfAborted();
    let answered = false;
    const onAbort = (): void => {
      this.cancelling = this.killRunningStatement(() => answered).catch(() => this.destroy());
    };
    signal.addEventListener('abort', onAbort, { once: true });
    this.activeSignal = signal;
    try {
      return await operation();
    } finally {
      answered = !this.destroyed;
      signal.removeEventListener('abort', onAbort);
      await this.cancelling;
      this.activeSignal = undefined;
      this.cancelling = undefined;
    }
  }

  /**
   * Stops the running statement with KILL QUERY over a second connection. The next operation starts only after the
   * server has confirmed it, so a late KILL cannot hit another statement.
   */
  private async killRunningStatement(isAnswered: () => boolean): Promise<void> {
    const { signal: _signal, database: _database, compression: _compression, ...options } = this.options;
    const connection = await MySqlProtocolClient.connect({
      ...options,
      user: this.currentUser,
      password: this.currentPassword,
      additionalFactorPasswords: this.currentAdditionalFactorPasswords,
      authPluginName: this.currentAuthPluginName,
    });
    try {
      if (!isAnswered()) await connection.query(`KILL QUERY ${this.connectionId}`);
    } finally {
      await connection.close();
    }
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

type NormalizedQueryOptions = MySqlQueryOptions & { readonly parameters: readonly MySqlParameter[] };

function normalizeQueryOptions(
  input?: readonly MySqlParameter[] | MySqlQueryOptions,
): NormalizedQueryOptions {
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
  if (options.signal !== undefined && !(options.signal instanceof AbortSignal)) {
    throw new TypeError('signal must be an AbortSignal');
  }
  return {
    parameters,
    ...(attributes === undefined ? {} : { attributes }),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  };
}

function firstRows<Row>(
  results: readonly MySqlQueryResult[],
  decode: (result: MySqlQueryResult, decoders?: MySqlValueDecoders) => Row[],
  decoders?: MySqlValueDecoders,
): Row[] {
  const result = results.find((candidate) => candidate.columns.length > 0 || candidate.metadataAvailable === false);
  return result === undefined ? [] : decode(result, decoders);
}

function validateParameterValue(value: unknown, label: string): asserts value is MySqlParameter {
  if (value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'bigint' ||
    typeof value === 'boolean' || value instanceof Date || value instanceof Uint8Array || value instanceof MySqlLongData) {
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
  const maxMessageBytes = options.maxMessageBytes ?? defaultMaximumMessageBytes;
  return Math.min(maxMessageBytes, options.maxPacketBytes ?? maxMessageBytes);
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

const noColumns: readonly MySqlResultColumn[] = Object.freeze([]);
const noRows: readonly (readonly MySqlFieldValue[])[] = Object.freeze([]);

function toSummary(
  columns: readonly MySqlResultColumn[],
  affectedRows: bigint,
  insertId: bigint,
  { warningCount, statusFlags, info, sessionState }: ResultEnd,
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

/** Returns `current` if it is a collation of the named character set, or else another one that is. */
function withCharacterSet(current: number, characterSetName: string): number | undefined {
  if (characterSetName === '') return undefined;
  const collationId = getCollationIdOfCharacterSet(characterSetName);
  return collationId !== undefined && getMySqlCharacterEncoding(collationId) === getMySqlCharacterEncoding(current) ? current : collationId;
}

/** Gives a lost connection the name and number that MySQL clients use for it. Other errors stay as they are. */
function toConnectionError(cause: unknown): unknown {
  const { syscall } = cause as { readonly syscall?: unknown };
  const lost = isConnectionClosedError(cause) || (cause instanceof Error && (syscall === 'read' || syscall === 'write'));
  return lost ? new MySqlError('Lost connection to MySQL server', { code: 'CR_SERVER_LOST', fatal: true, cause }) : cause;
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
  try {
    const reader = new BufferReader(payload);
    const columnCount = reader.readLengthEncodedNumber(0xffff);
    if (columnCount === null || columnCount === 0) return false;
    readMetadataFollows(reader);
    reader.assertDone();
    return true;
  } catch {
    return false;
  }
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

/** Turns a call that pushes rows into an async generator of objects. Rows of later result sets are skipped. */
function iterateRows<Row extends object>(
  start: (onRow: (row: MySqlQueryStreamRow) => void | Promise<void>, signal: AbortSignal) => Promise<unknown>,
  signal: AbortSignal | undefined,
  decoders: MySqlValueDecoders | undefined,
): AsyncGenerator<Row, void, undefined> {
  let resultIndex: number | undefined;
  let decode: ((row: readonly MySqlFieldValue[]) => Row) | undefined;
  return iterate(
    (push: RowCallback, stop) => {
      const onRow: RowCallback = (row) => row.resultIndex === (resultIndex ??= row.resultIndex) ? push(row) : undefined;
      iteratorCallbacks.add(onRow);
      return start(onRow, stop);
    },
    (item) => (decode ??= rowDecoder<Row>(item, decoders))(item.row),
    signal,
  );
}

function isParameterList(input: readonly MySqlParameter[] | MySqlQueryOptions): input is readonly MySqlParameter[] {
  return Array.isArray(input);
}

/** Settles with `result`, or rejects with the signal's reason as soon as it aborts. */
function rejectOnAbort<T>(result: Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => reject(signal.reason);
    signal.addEventListener('abort', onAbort, { once: true });
    void result.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
  });
}

/** Stops reading a source as soon as the signal aborts, even while the source is waiting for data. */
async function* abortable<T>(source: AsyncIterable<T>, signal: AbortSignal | undefined): AsyncGenerator<T> {
  if (signal === undefined) {
    yield* source;
    return;
  }
  const iterator = source[Symbol.asyncIterator]();
  let done = false;
  try {
    for (;;) {
      signal.throwIfAborted();
      const next = await rejectOnAbort(iterator.next(), signal);
      if (next.done === true) {
        done = true;
        return;
      }
      yield next.value;
    }
  } finally {
    if (!done) void Promise.resolve(iterator.return?.()).catch(() => undefined);
  }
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

/** What a prepared statement needs from the connection that prepared it. */
export interface MySqlStatementOperations {
  readonly decoders: MySqlValueDecoders | undefined;
  readonly isAvailable: () => boolean;
  readonly execute: (options: NormalizedQueryOptions) => Promise<readonly MySqlQueryResult[]>;
  readonly executeStream: (
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    options: NormalizedQueryOptions & { readonly fetchSize: number },
  ) => Promise<readonly MySqlQuerySummary[]>;
  readonly reset: () => Promise<void>;
  readonly close: () => Promise<void>;
}

/** A statement kept on the server for one connection. Create it with `client.prepare()`. */
export class MySqlPreparedStatement {
  private closed = false;
  private closePromise: Promise<void> | undefined;

  constructor(
    readonly id: number,
    readonly parameterCount: number,
    private readonly operations: MySqlStatementOperations,
  ) {}

  get isClosed(): boolean {
    return this.closed || !this.operations.isAvailable();
  }

  invalidate(): void {
    this.closed = true;
    this.closePromise ??= Promise.resolve();
  }

  /** Runs the statement and returns its results, with rows as text by position. Use `executeRows()` for typed objects. */
  async execute(parameters: readonly MySqlParameter[] | MySqlQueryOptions = []): Promise<readonly MySqlQueryResult[]> {
    if (this.isClosed) {
      throw new MySqlError('Prepared statement has been closed', { code: 'ER_UNKNOWN_STMT_HANDLER' });
    }
    const options = normalizeQueryOptions(parameters);
    if (options.parameters.length !== this.parameterCount) {
      throw new RangeError(`Prepared statement expects ${this.parameterCount} parameters but received ${options.parameters.length}`);
    }
    return this.operations.execute(options);
  }

  /** Runs the statement and returns the rows of its first result set as objects, like `client.queryRows()`. */
  async executeRows<Row extends object = MySqlRow>(parameters: readonly MySqlParameter[] | MySqlQueryOptions = []): Promise<Row[]> {
    return firstRows(await this.execute(parameters), decodeRows<Row>, this.operations.decoders);
  }

  /** Reads the first result set by position, like `client.queryArrays()`. */
  async executeArrays<Row extends readonly unknown[] = unknown[]>(parameters: readonly MySqlParameter[] | MySqlQueryOptions = []): Promise<Row[]> {
    return firstRows(await this.execute(parameters), decodeRowArrays<Row>, this.operations.decoders);
  }

  /** Closes the open cursor and drops data already sent for long parameters. */
  async reset(): Promise<void> {
    if (this.isClosed) {
      throw new MySqlError('Prepared statement has been closed', { code: 'ER_UNKNOWN_STMT_HANDLER' });
    }
    await this.operations.reset();
  }

  /** Reads rows through a cursor, as objects like `executeRows()` returns. Leaving the loop early closes the cursor. */
  executeStream<Row extends object = MySqlRow>(
    parameters?: readonly MySqlParameter[] | MySqlPreparedStatementStreamOptions,
  ): AsyncGenerator<Row, void, undefined>;
  /** Calls `onRow` for each row, with the text by position, and returns a summary of each result set. */
  executeStream(
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    parameters?: readonly MySqlParameter[] | MySqlPreparedStatementStreamOptions,
    fetchSize?: number,
  ): Promise<readonly MySqlQuerySummary[]>;
  executeStream<Row extends object>(
    first?: readonly MySqlParameter[] | MySqlPreparedStatementStreamOptions | ((row: MySqlQueryStreamRow) => void | Promise<void>),
    parameters?: readonly MySqlParameter[] | MySqlPreparedStatementStreamOptions,
    fetchSize?: number,
  ): AsyncGenerator<Row, void, undefined> | Promise<readonly MySqlQuerySummary[]> {
    if (typeof first === 'function') return this.streamRows(first, parameters, fetchSize);
    const options: MySqlPreparedStatementStreamOptions = first === undefined ? {} : isParameterList(first) ? { parameters: first } : first;
    return iterateRows((onRow, signal) => this.streamRows(onRow, { ...options, signal }), options.signal, this.operations.decoders);
  }

  private async streamRows(
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    parameters: readonly MySqlParameter[] | MySqlPreparedStatementStreamOptions = [],
    fetchSize = 128,
  ): Promise<readonly MySqlQuerySummary[]> {
    if (this.isClosed) {
      throw new MySqlError('Prepared statement has been closed', { code: 'ER_UNKNOWN_STMT_HANDLER' });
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
    return this.operations.executeStream(onRow, { ...options, fetchSize: resolvedFetchSize });
  }

  /** Same as `close()`, for `await using`. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  /** Removes the statement from the server. */
  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closed = true;
    this.closePromise = this.operations.close().catch((cause: unknown) => {
      if (cause instanceof QueryStreamBusyError) {
        this.closed = false;
        this.closePromise = undefined;
      }
      throw cause;
    });
    return this.closePromise;
  }
}
