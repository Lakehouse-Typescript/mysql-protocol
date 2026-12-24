import { errorNamed, errorNumbered, type MySqlErrorCode } from './error-codes.js';

export type { MySqlErrorCode } from './error-codes.js';

export interface MySqlErrorOptions {
  /**
   * MySQL's name for the error, such as `ER_DUP_ENTRY`. It sets `errno` and `sqlState`. Default: `ER_UNKNOWN_ERROR`.
   * A number is read as `errno`, as in earlier versions.
   */
  readonly code?: MySqlErrorCode | number | undefined;
  /** The number, for an error without a name in `MySqlErrorCode`. */
  readonly errno?: number | undefined;
  /** Five-character SQLSTATE. Default: the one that belongs to `code`. */
  readonly sqlState?: string | undefined;
  /** Whether the connection can no longer be used. Default: `false`. */
  readonly fatal?: boolean | undefined;
  readonly cause?: unknown;
}

/** An error reported by the server, raised by the client, or thrown by a server handler to fail a query. */
export class MySqlError extends Error {
  /** MySQL's name of the error, such as `ER_DUP_ENTRY`. */
  readonly code: MySqlErrorCode;
  /** MySQL's number of the error, such as 1062. */
  readonly errno: number;
  /** Five-character SQLSTATE, such as `23000`. */
  readonly sqlState: string;
  /** Whether the connection can no longer be used. */
  readonly fatal: boolean;

  constructor(message: string, options: MySqlErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'MySqlError';
    this.code = typeof options.code === 'string' ? options.code : errorNumbered(options.errno ?? options.code ?? 1105);
    const { errno, sqlState } = errorNamed(this.code);
    this.errno = options.errno ?? errno;
    this.sqlState = options.sqlState ?? sqlState;
    this.fatal = options.fatal ?? false;
  }
}

/** The other side sent data that does not follow the MySQL protocol. The connection is closed. */
export class MySqlProtocolError extends MySqlError {
  constructor(message: string, options: Omit<MySqlErrorOptions, 'sqlState'> = {}) {
    super(message, { code: 'ER_MALFORMED_PACKET', ...options, sqlState: '08S01', fatal: options.fatal ?? true });
    this.name = 'MySqlProtocolError';
  }
}
