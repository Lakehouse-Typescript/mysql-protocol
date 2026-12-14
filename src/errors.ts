export interface MySqlErrorOptions {
  readonly code?: number;
  readonly sqlState?: string;
  readonly fatal?: boolean;
  readonly cause?: unknown;
}

export class MySqlError extends Error {
  readonly code: number;
  readonly sqlState: string;
  readonly fatal: boolean;

  constructor(message: string, options: MySqlErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = 'MySqlError';
    this.code = options.code ?? 1105;
    this.sqlState = options.sqlState ?? 'HY000';
    this.fatal = options.fatal ?? false;
  }
}

export class MySqlProtocolError extends MySqlError {
  constructor(message: string, options: Omit<MySqlErrorOptions, 'sqlState'> = {}) {
    super(message, { ...options, sqlState: '08S01', fatal: options.fatal ?? true });
    this.name = 'MySqlProtocolError';
  }
}
