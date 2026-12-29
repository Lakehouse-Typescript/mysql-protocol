import type { ConnectionOptions, SecureContextOptions } from 'node:tls';
import type { ColumnDefinition, ColumnDefinitionOptions, MySqlColumnType } from './protocol/messages.js';
import type { MySqlValueDecoders } from './values.js';

export type MySqlProtocolSslMode = false | true | 'prefer' | ConnectionOptions;
export type MySqlAuthPlugin = 'caching_sha2_password' | 'mysql_native_password' | 'sha256_password';
export type MySqlProtocolCompression = false | 'zlib' | 'zstd' | 'auto';
export type MySqlLongDataType = 'binary' | 'text';
export type MySqlLongDataChunk = Uint8Array | string;
export type MySqlLongDataSource = MySqlLongDataChunk | Iterable<MySqlLongDataChunk> | AsyncIterable<MySqlLongDataChunk>;

/**
 * A large parameter that is sent in pieces, from text, bytes, or an iterable of either.
 *
 * @example
 * await statement.execute([new MySqlLongData(createReadStream('photo.jpg'))]);
 */
export class MySqlLongData {
  constructor(
    readonly source: MySqlLongDataSource,
    readonly type: MySqlLongDataType = typeof source === 'string' ? 'text' : 'binary',
  ) {
    if (type !== 'binary' && type !== 'text') {
      throw new TypeError("Long data type must be 'binary' or 'text'");
    }
    if (type === 'binary' && typeof source === 'string') {
      throw new TypeError('Binary long data sources must yield Uint8Array chunks');
    }
    if (typeof source !== 'string' && !(source instanceof Uint8Array) && (source === null || typeof source !== 'object' ||
      (!(Symbol.iterator in source) && !(Symbol.asyncIterator in source)))) {
      throw new TypeError('Long data sources must be bytes, text, or an iterable of chunks');
    }
    Object.freeze(this);
  }
}

export type MySqlParameterValue = string | number | bigint | boolean | Date | Buffer | null;
/** A value for a `?` in a query. */
export type MySqlParameter = MySqlParameterValue | Uint8Array | MySqlLongData;
export type MySqlLocalInfileSource = Uint8Array | Iterable<Uint8Array> | AsyncIterable<Uint8Array>;
export type MySqlLocalInfileHandler = (
  filename: string,
) => MySqlLocalInfileSource | Promise<MySqlLocalInfileSource>;
export type MySqlLocalInfileChunkHandler = (chunk: Buffer) => void | Promise<void>;
export type MySqlFieldValue = string | Buffer | null;
/** One row returned by a server handler, by column position. `true` and `false` are sent as 1 and 0. */
export type MySqlQueryRow = readonly (string | number | bigint | boolean | Date | Uint8Array | null)[];
export type MySqlQueryRows = readonly MySqlQueryRow[] | AsyncIterable<MySqlQueryRow>;

export interface MySqlQueryAttribute {
  readonly name: string;
  readonly value: MySqlQueryAttributeValue;
}

export type MySqlQueryAttributeValue = MySqlParameterValue;
export type MySqlQueryAttributes = Readonly<Record<string, MySqlQueryAttributeValue>> | readonly MySqlQueryAttribute[];

/** Options of a call that waits for the server. */
export interface MySqlCallOptions {
  /** Aborting rejects the call with the signal's reason and stops the statement on the server. The connection stays open. */
  readonly signal?: AbortSignal | undefined;
}

export interface MySqlQueryOptions extends MySqlCallOptions {
  /** Values for each `?`, in order. */
  readonly parameters?: readonly MySqlParameter[] | undefined;
  /** Names and values the server can read with `mysql_query_attribute_string()`. */
  readonly attributes?: MySqlQueryAttributes | undefined;
}

export interface MySqlQueryStreamOptions extends MySqlQueryOptions {}

export interface MySqlPreparedStatementStreamOptions extends MySqlQueryOptions {
  /** Rows to read from the server at a time. Default: 128. */
  readonly fetchSize?: number | undefined;
}

export interface MySqlAuthenticationFactor {
  readonly plugin: MySqlAuthPlugin;
  readonly password: string;
}

export interface MySqlChangeUserOptions {
  readonly user: string;
  readonly password?: string | undefined;
  readonly additionalFactorPasswords?: readonly string[] | undefined;
  readonly database?: string | undefined;
  readonly characterSet?: number | undefined;
  readonly authPluginName?: MySqlAuthPlugin | undefined;
}

export interface MySqlProtocolClientOptions {
  /** Server name or address. Default: `127.0.0.1`. */
  readonly host?: string | undefined;
  /** Default: 3306. */
  readonly port?: number | undefined;
  /** Path of a Unix socket, instead of `host` and `port`. */
  readonly socketPath?: string | undefined;
  /** Account to log in as. */
  readonly user: string;
  /** Default: no password. */
  readonly password?: string | undefined;
  /** Passwords of the second and third factor, for accounts that need them. */
  readonly additionalFactorPasswords?: readonly string[] | undefined;
  /** Default database of the session. A pool needs it to reuse connections. */
  readonly database?: string | undefined;
  /**
   * `true` requires TLS and checks the certificate, `'prefer'` continues without TLS when the server has none, and an object sets
   * Node.js TLS options such as `ca`. Default: `false`.
   */
  readonly ssl?: MySqlProtocolSslMode | undefined;
  /** Time to connect and log in, in milliseconds. 0 waits forever. Default: 10000. */
  readonly connectionTimeoutMs?: number | undefined;
  /** Stops connecting. It has no effect once the connection is open. */
  readonly signal?: AbortSignal | undefined;
  /** Largest message sent, such as one statement with its parameters, and an upper limit for `maxPacketBytes`. Default: 64 MiB. */
  readonly maxMessageBytes?: number | undefined;
  /** How much unread server data to keep in memory. Default: a little more than `maxMessageBytes`. */
  readonly maxBufferedBytes?: number | undefined;
  /** Largest message accepted from the server, such as one row. Default: `maxMessageBytes`. */
  readonly maxPacketBytes?: number | undefined;
  /**
   * Statements kept on the server, per connection, for the next `query()` with the same SQL and parameters. Each one saves a
   * round trip. 0 turns this off. Default: 32.
   */
  readonly statementCacheSize?: number | undefined;
  /** Collation ID of the session. Default: 45, which is `utf8mb4_general_ci`. */
  readonly characterSet?: number | undefined;
  /** Login method to start with. Default: the one the server proposes. */
  readonly authPluginName?: MySqlAuthPlugin | undefined;
  /** RSA key of the server in PEM format, to send the password safely without TLS. */
  readonly serverPublicKey?: string | Buffer | undefined;
  /**
   * Asks the server for its RSA key when there is no TLS. Someone between you and the server could then read the password.
   * Default: `false`.
   */
  readonly allowPublicKeyRetrieval?: boolean | undefined;
  /** Names and values shown in `performance_schema.session_connect_attrs`. */
  readonly connectAttributes?: Readonly<Record<string, string>> | undefined;
  /** Supplies the bytes for `LOAD DATA LOCAL INFILE`. Without it, such statements are refused. */
  readonly localInfile?: MySqlLocalInfileHandler | undefined;
  /** `buffer` returns the values of `query()` as bytes instead of text. Default: `string`. */
  readonly decodeValuesAs?: 'string' | 'buffer' | undefined;
  /** Changes how `queryRows()` converts a column type, for example `{ [MySqlColumnType.NewDecimal]: Number }`. */
  readonly decoders?: MySqlValueDecoders | undefined;
  /** Counts the rows an `UPDATE` matched instead of those it changed. Default: `false`. */
  readonly foundRows?: boolean | undefined;
  /** Allows several statements separated by `;` in one query. Default: `false`. */
  readonly multiStatements?: boolean | undefined;
  /** Compresses traffic when the server supports it. Default: `false`. */
  readonly compression?: MySqlProtocolCompression | undefined;
  /** 1 (fastest) to 22 (smallest). Default: 3. */
  readonly zstdCompressionLevel?: number | undefined;
}

export interface MySqlResultColumn extends ColumnDefinition {
  readonly index: number;
  /** Session collation of buffered JSON bytes when the wire column reports the binary collation. */
  readonly jsonCharacterSet?: number;
}

export interface MySqlQueryResult {
  /** Name, type, and flags of each column. Empty for statements that return no rows. */
  readonly columns: readonly MySqlResultColumn[];
  /** `false` when the server left out the column names. */
  readonly metadataAvailable?: boolean;
  /** Values by column position, as text, or as bytes for binary columns. */
  readonly rows: readonly (readonly MySqlFieldValue[])[];
  /** Rows inserted, updated, or deleted. */
  readonly affectedRows: bigint;
  /** First `AUTO_INCREMENT` value this statement created, otherwise 0. */
  readonly insertId: bigint;
  /** Read the warnings with `SHOW WARNINGS`. */
  readonly warningCount: number;
  /** Server status after the statement, a combination of `MySqlServerStatus` values. */
  readonly statusFlags: number;
  /** Extra text, such as `Rows matched: 1  Changed: 1  Warnings: 0`. */
  readonly info: string;
  readonly sessionState?: Buffer;
}

export interface MySqlQuerySummary {
  readonly columns: readonly MySqlResultColumn[];
  readonly metadataAvailable?: boolean;
  readonly affectedRows: bigint;
  readonly insertId: bigint;
  readonly warningCount: number;
  readonly statusFlags: number;
  readonly info: string;
  readonly sessionState?: Buffer;
}

export interface MySqlQueryStreamRow {
  readonly resultIndex: number;
  readonly columns: readonly MySqlResultColumn[];
  readonly metadataAvailable?: boolean;
  readonly row: readonly MySqlFieldValue[];
}

export interface MySqlProtocolPoolOptions extends MySqlProtocolClientOptions {
  /** Most connections open at once. Default: 10. */
  readonly max?: number | undefined;
  /** Closes a connection unused for this long, in milliseconds. 0 keeps it. Default: 30000. */
  readonly idleTimeoutMs?: number | undefined;
  /** Longest wait for a free connection, in milliseconds. 0 waits forever. Default: 30000. */
  readonly acquireTimeoutMs?: number | undefined;
  /** Replaces a connection after this many leases. Default: 0, which means never. */
  readonly maxUses?: number | undefined;
}

export interface MySqlAuthenticationRequest {
  readonly user: string;
  readonly database: string;
  readonly authPluginName: string;
  readonly secure: boolean;
  readonly connectionAttributes: ReadonlyMap<string, string>;
  readonly remoteAddress?: string;
}

export type MySqlAuthenticationConfig =
  | { readonly mode: 'trust' }
  | {
      readonly mode: 'password';
      readonly plugin?: MySqlAuthPlugin | undefined;
      readonly getPassword: (request: MySqlAuthenticationRequest) => string | null | Promise<string | null>;
      readonly getAdditionalFactors?: ((request: MySqlAuthenticationRequest) =>
        readonly MySqlAuthenticationFactor[] | Promise<readonly MySqlAuthenticationFactor[]>) | undefined;
    };

/** The session a server handler is working for. */
export interface MySqlSessionContext {
  /** Account the client logged in with. */
  readonly user: string;
  /** Default database. It changes when the client selects another one. */
  database: string;
  /** Number of this session, as used by `KILL QUERY`. */
  readonly connectionId: number;
  characterSet: number;
  /** Names and values the client sent when connecting. */
  readonly connectionAttributes: ReadonlyMap<string, string>;
  /** Whether the client uses TLS or a Unix socket. */
  readonly secure: boolean;
  /** Set `MySqlServerStatus.InTransaction` here when your engine starts a transaction, and clear it when it ends. */
  statusFlags: number;
}

export interface MySqlResultColumnDefinition extends ColumnDefinitionOptions {
  readonly name: string;
  readonly type?: MySqlColumnType | undefined;
}

export interface MySqlFieldListColumnDefinition extends MySqlResultColumnDefinition {
  readonly defaultValue?: MySqlFieldValue | undefined;
}

export interface MySqlFieldListColumn extends MySqlResultColumn {
  readonly defaultValue: MySqlFieldValue;
}

export interface MySqlFieldListRequest {
  readonly table: string;
  readonly wildcard: string;
  readonly context: MySqlSessionContext;
}

export interface MySqlQueryResultSet {
  /** Leave it out for a statement that returns no rows. */
  readonly columns?: readonly MySqlResultColumnDefinition[] | undefined;
  readonly metadataAvailable?: boolean | undefined;
  /** An array, or an async iterable to stream. */
  readonly rows?: MySqlQueryRows | undefined;
  /** Default: 0. */
  readonly affectedRows?: bigint | number | undefined;
  /** Default: 0. */
  readonly insertId?: bigint | number | undefined;
  readonly warningCount?: number | undefined;
  readonly statusFlags?: number | undefined;
  readonly info?: string | undefined;
  readonly sessionState?: Buffer | undefined;
}

export type MySqlQueryInput =
  | {
      readonly mode: 'query';
      readonly sql: string;
      readonly parameters: readonly [];
      readonly attributes?: readonly MySqlQueryAttribute[];
    }
  | {
      readonly mode: 'prepared';
      readonly sql: string;
      readonly parameters: readonly MySqlParameterValue[];
      readonly attributes?: readonly MySqlQueryAttribute[];
    };

export interface MySqlQueryExecution {
  /** The SQL with its parameters, and whether it came as text or as a prepared statement. */
  readonly input: MySqlQueryInput;
  readonly context: MySqlSessionContext;
  /** Aborts when the client stops the query with `KILL QUERY` or disconnects. */
  readonly signal: AbortSignal;
  /** Whether the client wants `affectedRows` to count matched rows instead of changed ones. */
  readonly foundRowsRequested: boolean;
  readonly multiStatementsEnabled: boolean;
  /** Asks the client for a file, for `LOAD DATA LOCAL INFILE`. Present when both sides allow it. */
  readonly requestLocalInfile?: (
    filename: string,
    onChunk: MySqlLocalInfileChunkHandler,
  ) => Promise<void>;
}

export interface MySqlStatementDescription {
  readonly parameterTypes?: readonly MySqlColumnType[] | undefined;
  readonly columns?: readonly MySqlResultColumnDefinition[] | undefined;
}

export interface MySqlBinlogDumpRequest {
  readonly mode: 'position' | 'gtid';
  readonly fileName: string;
  readonly position: bigint;
  readonly serverId: number;
  readonly flags: number;
  readonly nonBlocking: boolean;
  readonly gtidSet?: string;
  readonly signal: AbortSignal;
}

export interface MySqlDescribeInput {
  readonly sql: string;
  readonly context: MySqlSessionContext;
}

export interface MySqlProtocolServerOptions {
  /** Address to listen on. Default: `127.0.0.1`. */
  readonly host?: string | undefined;
  /** Default: 3306. Use 0 for a free port, then read it from `listen()`. */
  readonly port?: number | undefined;
  /** Path of a Unix socket, instead of `host` and `port`. */
  readonly socketPath?: string | undefined;
  /** How clients prove who they are. `trust` accepts everyone. */
  readonly authentication: MySqlAuthenticationConfig;
  /** Version reported to clients. Default: `8.4.0-mysql-protocol`. */
  readonly serverVersion?: string | undefined;
  /** Collation ID offered to clients. Default: 45, which is `utf8mb4_general_ci`. */
  readonly characterSet?: number | undefined;
  /** Login method offered to clients. Default: `caching_sha2_password`. */
  readonly authPluginName?: MySqlAuthPlugin | undefined;
  /** Certificate and key. Enables TLS. */
  readonly tls?: SecureContextOptions | undefined;
  /** Rejects clients that do not use TLS. Default: `false`. */
  readonly requireTls?: boolean | undefined;
  /** Time a client has to log in, in milliseconds. 0 waits forever. Default: 10000. */
  readonly connectionTimeoutMs?: number | undefined;
  /** Clients connected at the same time. Others are refused with `ER_CON_COUNT_ERROR`. Default: 0, which sets no limit. */
  readonly maxConnections?: number | undefined;
  /** Largest message accepted from a client, once it has logged in. Default: 64 MiB. */
  readonly maxMessageBytes?: number | undefined;
  /** Largest total of long parameters a client may send ahead. Default: `maxMessageBytes`. */
  readonly maxLongDataBytes?: number | undefined;
  /** How much unread client data to keep in memory per connection. */
  readonly maxBufferedBytes?: number | undefined;
  /** Lets clients send several statements in one query. Default: `false`. */
  readonly multiStatements?: boolean | undefined;
  /** Compression offered to clients. Default: `false`. */
  readonly compression?: MySqlProtocolCompression | undefined;
  /** Lets `execute` ask clients for files. Default: `false`. */
  readonly allowLocalInfile?: boolean | undefined;
  /**
   * Runs SQL and returns one result set, or several for a multi-statement query. Throw a `MySqlError` to fail the query with
   * its code; any other error reaches the client as `Internal server error` and `onError` in full.
   */
  readonly execute: (execution: MySqlQueryExecution) => MySqlQueryResultSet | readonly MySqlQueryResultSet[] | Promise<MySqlQueryResultSet | readonly MySqlQueryResultSet[]>;
  /** Returns parameter types and columns of a statement before it runs. Without it, the `?` marks are counted and columns arrive with the result. */
  readonly describe?: ((input: MySqlDescribeInput) => MySqlStatementDescription | Promise<MySqlStatementDescription>) | undefined;
  /** Returns the columns of a table for the client's `listFields()`. */
  readonly listFields?: ((request: MySqlFieldListRequest) =>
    readonly MySqlFieldListColumnDefinition[] | Promise<readonly MySqlFieldListColumnDefinition[]>) | undefined;
  /** Handles the client's `debug()`. */
  readonly onDebug?: ((context: MySqlSessionContext) => void | Promise<void>) | undefined;
  /** Returns raw binary log events for replication clients. */
  readonly replicateBinlog?: ((request: MySqlBinlogDumpRequest) => Iterable<Uint8Array> | AsyncIterable<Uint8Array> | Promise<Iterable<Uint8Array> | AsyncIterable<Uint8Array>>) | undefined;
  /** Runs after a client has logged in. */
  readonly onConnect?: ((context: MySqlSessionContext) => void | Promise<void>) | undefined;
  /** Runs when a client resets its session. */
  readonly onResetConnection?: ((context: Readonly<MySqlSessionContext>) => void | Promise<void>) | undefined;
  /** Runs when a session ends. */
  readonly onClose?: ((context: MySqlSessionContext) => void | Promise<void>) | undefined;
  /** Receives every server-side error, with the session when there is one. */
  readonly onError?: ((error: Error, context?: MySqlSessionContext) => void) | undefined;
}
