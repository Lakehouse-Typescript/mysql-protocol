import type { ConnectionOptions, SecureContextOptions } from 'node:tls';
import type { ColumnDefinition, MySqlColumnType } from './protocol/messages.js';

export type MySqlProtocolSslMode = false | true | 'prefer' | ConnectionOptions;
export type MySqlAuthPlugin = 'caching_sha2_password' | 'mysql_native_password' | 'sha256_password';
export type MySqlProtocolCompression = false | 'zlib' | 'zstd' | 'auto';
export type MySqlLongDataType = 'binary' | 'text';
export type MySqlLongDataChunk = Uint8Array | string;
export type MySqlLongDataSource = MySqlLongDataChunk | Iterable<MySqlLongDataChunk> | AsyncIterable<MySqlLongDataChunk>;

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
export type MySqlParameter = MySqlParameterValue | MySqlLongData;
export type MySqlLocalInfileSource = Uint8Array | Iterable<Uint8Array> | AsyncIterable<Uint8Array>;
export type MySqlLocalInfileHandler = (
  filename: string,
) => MySqlLocalInfileSource | Promise<MySqlLocalInfileSource>;
export type MySqlLocalInfileChunkHandler = (chunk: Buffer) => void | Promise<void>;
export type MySqlFieldValue = string | Buffer | null;
export type MySqlQueryRow = readonly (string | number | bigint | Date | Buffer | null)[];
export type MySqlQueryRows = readonly MySqlQueryRow[] | AsyncIterable<MySqlQueryRow>;

export interface MySqlQueryAttribute {
  readonly name: string;
  readonly value: MySqlQueryAttributeValue;
}

export type MySqlQueryAttributeValue = MySqlParameterValue;
export type MySqlQueryAttributes = Readonly<Record<string, MySqlQueryAttributeValue>> | readonly MySqlQueryAttribute[];

export interface MySqlQueryOptions {
  readonly parameters?: readonly MySqlParameter[];
  readonly attributes?: MySqlQueryAttributes;
}

export interface MySqlQueryStreamOptions {
  readonly attributes?: MySqlQueryAttributes;
}

export interface MySqlPreparedStatementStreamOptions extends MySqlQueryOptions {
  readonly fetchSize?: number;
}

export interface MySqlAuthenticationFactor {
  readonly plugin: MySqlAuthPlugin;
  readonly password: string;
}

export interface MySqlChangeUserOptions {
  readonly user: string;
  readonly password?: string;
  readonly additionalFactorPasswords?: readonly string[];
  readonly database?: string;
  readonly characterSet?: number;
  readonly authPluginName?: MySqlAuthPlugin;
}

export interface MySqlProtocolClientOptions {
  readonly host?: string;
  readonly port?: number;
  readonly socketPath?: string;
  readonly user: string;
  readonly password?: string;
  readonly additionalFactorPasswords?: readonly string[];
  readonly database?: string;
  readonly ssl?: MySqlProtocolSslMode;
  readonly connectionTimeoutMs?: number;
  readonly signal?: AbortSignal;
  readonly maxMessageBytes?: number;
  readonly maxBufferedBytes?: number;
  readonly maxPacketBytes?: number;
  readonly characterSet?: number;
  readonly authPluginName?: MySqlAuthPlugin;
  readonly serverPublicKey?: string | Buffer;
  readonly allowPublicKeyRetrieval?: boolean;
  readonly connectAttributes?: Readonly<Record<string, string>>;
  readonly localInfile?: MySqlLocalInfileHandler;
  readonly decodeValuesAs?: 'string' | 'buffer';
  readonly foundRows?: boolean;
  readonly multiStatements?: boolean;
  readonly compression?: MySqlProtocolCompression;
  readonly zstdCompressionLevel?: number;
}

export interface MySqlResultColumn extends ColumnDefinition {
  readonly index: number;
}

export interface MySqlQueryResult {
  readonly columns: readonly MySqlResultColumn[];
  readonly metadataAvailable?: boolean;
  readonly rows: readonly (readonly MySqlFieldValue[])[];
  readonly affectedRows: bigint;
  readonly insertId: bigint;
  readonly warningCount: number;
  readonly statusFlags: number;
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
  readonly max?: number;
  readonly idleTimeoutMs?: number;
  readonly acquireTimeoutMs?: number;
  readonly maxUses?: number;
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
      readonly plugin?: MySqlAuthPlugin;
      readonly getPassword: (request: MySqlAuthenticationRequest) => string | null | Promise<string | null>;
      readonly getAdditionalFactors?: (request: MySqlAuthenticationRequest) =>
        readonly MySqlAuthenticationFactor[] | Promise<readonly MySqlAuthenticationFactor[]>;
    };

export interface MySqlSessionContext {
  readonly user: string;
  database: string;
  readonly connectionId: number;
  characterSet: number;
  readonly connectionAttributes: ReadonlyMap<string, string>;
  readonly secure: boolean;
  statusFlags: number;
}

export interface MySqlResultColumnDefinition extends Partial<ColumnDefinition> {
  readonly name: string;
  readonly type?: MySqlColumnType;
}

export interface MySqlFieldListColumnDefinition extends MySqlResultColumnDefinition {
  readonly defaultValue?: MySqlFieldValue;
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
  readonly columns?: readonly MySqlResultColumnDefinition[];
  readonly metadataAvailable?: boolean;
  readonly rows?: MySqlQueryRows;
  readonly affectedRows?: bigint | number;
  readonly insertId?: bigint | number;
  readonly warningCount?: number;
  readonly statusFlags?: number;
  readonly info?: string;
  readonly sessionState?: Buffer;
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
  readonly input: MySqlQueryInput;
  readonly context: MySqlSessionContext;
  readonly signal: AbortSignal;
  readonly foundRowsRequested: boolean;
  readonly multiStatementsEnabled: boolean;
  readonly requestLocalInfile?: (
    filename: string,
    onChunk: MySqlLocalInfileChunkHandler,
  ) => Promise<void>;
}

export interface MySqlStatementDescription {
  readonly parameterTypes?: readonly MySqlColumnType[];
  readonly columns?: readonly MySqlResultColumnDefinition[];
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
  readonly host?: string;
  readonly port?: number;
  readonly socketPath?: string;
  readonly authentication: MySqlAuthenticationConfig;
  readonly serverVersion?: string;
  readonly characterSet?: number;
  readonly authPluginName?: MySqlAuthPlugin;
  readonly tls?: SecureContextOptions;
  readonly requireTls?: boolean;
  readonly maxMessageBytes?: number;
  readonly maxLongDataBytes?: number;
  readonly maxBufferedBytes?: number;
  readonly multiStatements?: boolean;
  readonly compression?: MySqlProtocolCompression;
  readonly allowLocalInfile?: boolean;
  readonly execute: (execution: MySqlQueryExecution) => MySqlQueryResultSet | readonly MySqlQueryResultSet[] | Promise<MySqlQueryResultSet | readonly MySqlQueryResultSet[]>;
  readonly describe?: (input: MySqlDescribeInput) => MySqlStatementDescription | Promise<MySqlStatementDescription>;
  readonly listFields?: (request: MySqlFieldListRequest) =>
    readonly MySqlFieldListColumnDefinition[] | Promise<readonly MySqlFieldListColumnDefinition[]>;
  readonly onDebug?: (context: MySqlSessionContext) => void | Promise<void>;
  readonly replicateBinlog?: (request: MySqlBinlogDumpRequest) => Iterable<Uint8Array> | AsyncIterable<Uint8Array> | Promise<Iterable<Uint8Array> | AsyncIterable<Uint8Array>>;
  readonly onConnect?: (context: MySqlSessionContext) => void | Promise<void>;
  readonly onResetConnection?: (context: Readonly<MySqlSessionContext>) => void | Promise<void>;
  readonly onClose?: (context: MySqlSessionContext) => void | Promise<void>;
  readonly onError?: (error: Error, context?: MySqlSessionContext) => void;
}
