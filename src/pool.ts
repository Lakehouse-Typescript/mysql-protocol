import { MySqlError } from './errors.js';
import { MySqlPreparedStatement, MySqlProtocolClient } from './client.js';
import { normalizeQueryOptions } from './query-options.js';
import type { MySqlRow, MySqlValueDecoders } from './values.js';
import type {
  MySqlCallOptions,
  MySqlParameter,
  MySqlProtocolClientOptions,
  MySqlProtocolPoolOptions,
  MySqlQueryOptions,
  MySqlQueryResult,
  MySqlQueryStreamRow,
  MySqlQueryStreamOptions,
  MySqlQuerySummary,
  MySqlChangeUserOptions,
  MySqlFieldListColumn,
} from './types.js';

interface PoolWaiter {
  active: boolean;
  connecting: boolean;
  readonly resolve: (connection: MySqlProtocolPoolConnection) => void;
  readonly reject: (error: Error) => void;
  timeout?: ReturnType<typeof setTimeout>;
  ignoreSignal?: () => void;
}

interface IdleClient {
  readonly client: MySqlProtocolClient;
  timeout?: ReturnType<typeof setTimeout>;
}

/** A connection leased from a pool. Return it with `release()`, or use `pool.withConnection()`, which does that for you. */
export class MySqlProtocolPoolConnection {
  private released = false;
  private activeOperations = 0;
  private identityChanged = false;
  private readonly openStatements = new Map<object, MySqlPreparedStatement>();

  constructor(
    private readonly client: MySqlProtocolClient,
    private readonly releaseClient: (discard: boolean, identityChanged: boolean) => void,
    private readonly decoders?: MySqlValueDecoders,
  ) {}

  get isConnected(): boolean {
    return this.client.isConnected;
  }

  get isSecure(): boolean {
    return this.client.isSecure;
  }

  get isMultiStatementsEnabled(): boolean {
    return this.client.isMultiStatementsEnabled;
  }

  get isReleased(): boolean {
    return this.released;
  }

  /** Whether a call on this connection is still running. */
  get isBusy(): boolean {
    return this.activeOperations !== 0;
  }

  get connectionId(): number | undefined {
    return this.client.connectionId;
  }

  async query(
    sql: string,
    parameters?: readonly MySqlParameter[] | MySqlQueryOptions,
  ): Promise<readonly MySqlQueryResult[]> {
    return this.track(() => this.client.query(sql, parameters));
  }

  /** Runs SQL and returns its rows as objects, like `client.queryRows()`. */
  async queryRows<Row extends object = MySqlRow>(sql: string, parameters?: readonly MySqlParameter[] | MySqlQueryOptions): Promise<Row[]> {
    return this.track(() => this.client.queryRows<Row>(sql, parameters));
  }

  async queryArrays<Row extends readonly unknown[] = unknown[]>(sql: string, parameters?: readonly MySqlParameter[] | MySqlQueryOptions): Promise<Row[]> {
    return this.track(() => this.client.queryArrays<Row>(sql, parameters));
  }

  /**
   * Reads the rows of the first result set as they arrive, as objects like `queryRows()` returns.
   * Leaving the loop early stops the query and keeps the connection. Use another
   * connection for queries inside the loop, because this one is busy until the loop ends.
   *
   * @example
   * for await (const event of connection.queryStream<{ id: number }>('SELECT id FROM events WHERE day = ?', ['2030-05-01'])) {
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
    if (typeof second === 'function') return this.track(() => this.client.queryStream(sql, second, options));
    const query = normalizeQueryOptions(second);
    return this.trackLoop(() => this.client.queryStream<Row>(sql, query));
  }

  async prepare(sql: string, options?: MySqlCallOptions): Promise<MySqlPreparedStatement> {
    const statement = await this.track(() => this.client.prepare(sql, options));
    const lease = {};
    const pooledStatement = new MySqlPreparedStatement(statement.id, statement.parameterCount, {
      decoders: this.decoders,
      isAvailable: () => !this.released && this.client.isConnected && this.openStatements.has(lease),
      execute: (callOptions) => this.track(() => statement.execute(callOptions), lease),
      executeStream: (onRow, callOptions) => this.track(() => statement.executeStream(onRow, callOptions), lease),
      reset: () => this.track(() => statement.reset(), lease),
      close: async () => {
        try {
          await this.track(() => statement.close(), lease);
        } finally {
          if (statement.isClosed) this.openStatements.delete(lease);
        }
      },
    });
    this.openStatements.set(lease, pooledStatement);
    return pooledStatement;
  }

  async ping(): Promise<void> {
    await this.track(() => this.client.ping());
  }

  async statistics(): Promise<string> {
    return this.track(() => this.client.statistics());
  }

  async debug(): Promise<void> {
    await this.track(() => this.client.debug());
  }

  async listFields(table: string, wildcard = ''): Promise<readonly MySqlFieldListColumn[]> {
    return this.track(() => this.client.listFields(table, wildcard));
  }

  async selectDatabase(database: string): Promise<void> {
    await this.track(() => this.client.selectDatabase(database));
  }

  async resetConnection(): Promise<void> {
    await this.track(() => this.client.resetConnection());
    this.invalidateStatements();
  }

  async changeUser(options: MySqlChangeUserOptions): Promise<void> {
    await this.track(() => this.client.changeUser(options));
    this.invalidateStatements();
    this.identityChanged = true;
  }

  async setMultiStatements(enabled: boolean): Promise<void> {
    await this.track(() => this.client.setMultiStatements(enabled));
  }

  async setCharacterSet(characterSet: number): Promise<void> {
    await this.track(() => this.client.setCharacterSet(characterSet));
  }

  /** Returns the connection to the pool. Pass an error to close it instead. */
  release(error?: unknown): void {
    this.assertOpen();
    if (error !== undefined) {
      this.destroy(error instanceof Error ? error : new Error(String(error)));
      return;
    }
    if (this.activeOperations !== 0) {
      throw new Error('Cannot release a pooled MySQL connection while an operation is active');
    }
    const connected = this.client.isConnected;
    this.invalidateStatements();
    this.released = true;
    this.releaseClient(!connected, this.identityChanged);
  }

  /** Releases the connection if it is still leased, for `await using`. */
  async [Symbol.asyncDispose](): Promise<void> {
    if (!this.released) this.release();
  }

  /** Closes the connection instead of returning it to the pool. */
  destroy(error?: Error): void {
    if (this.released) {
      return;
    }
    this.released = true;
    this.invalidateStatements();
    this.client.destroy(error);
    this.releaseClient(true, this.identityChanged);
  }

  private async track<T>(operation: () => Promise<T>, statementLease?: object): Promise<T> {
    this.assertLease(statementLease);
    this.activeOperations += 1;
    try {
      return await operation();
    } finally {
      this.activeOperations -= 1;
    }
  }

  private async *trackLoop<T>(start: () => AsyncGenerator<T, void, undefined>, statementLease?: object): AsyncGenerator<T, void, undefined> {
    this.assertLease(statementLease);
    this.activeOperations += 1;
    try {
      yield* start();
    } finally {
      this.activeOperations -= 1;
    }
  }

  private assertLease(statementLease?: object): void {
    this.assertOpen();
    if (statementLease !== undefined && !this.openStatements.has(statementLease)) {
      throw new MySqlError('Prepared statement is closed or no longer belongs to this connection', { code: 'ER_UNKNOWN_STMT_HANDLER' });
    }
  }

  private invalidateStatements(): void {
    for (const statement of this.openStatements.values()) {
      statement.invalidate();
    }
    this.openStatements.clear();
  }

  private assertOpen(): void {
    if (this.released) {
      throw new MySqlError('Pooled MySQL connection has been released', { code: 'CR_SERVER_GONE_ERROR' });
    }
  }
}

/**
 * Opens connections when needed and reuses them.
 *
 * @example
 * const pool = new MySqlProtocolPool({ user: 'app', password, database: 'app', max: 12 });
 * const users = await pool.queryRows<{ id: number }>('SELECT id FROM users');
 * await pool.end();
 */
export class MySqlProtocolPool {
  private readonly clientOptions: MySqlProtocolClientOptions;
  private readonly max: number;
  private readonly idleTimeoutMs: number;
  private readonly acquireTimeoutMs: number;
  private readonly maxUses: number;
  private readonly idleClients: IdleClient[] = [];
  private readonly busyClients = new Set<MySqlProtocolClient>();
  private readonly clients = new Set<MySqlProtocolClient>();
  private readonly waiters: PoolWaiter[] = [];
  private readonly pendingWaiters = new Set<PoolWaiter>();
  private readonly pendingConnections = new Map<AbortController, Promise<void>>();
  private readonly pendingResets = new Set<Promise<void>>();
  private readonly pendingClosures = new Set<Promise<void>>();
  private readonly useCounts = new Map<MySqlProtocolClient, number>();
  private readonly initialMultiStatements = new WeakMap<MySqlProtocolClient, boolean>();
  private total = 0;
  private closed = false;
  private endPromise: Promise<void> | undefined;

  constructor(options: MySqlProtocolPoolOptions) {
    const {
      max = 10,
      idleTimeoutMs = 30_000,
      acquireTimeoutMs = 30_000,
      maxUses = 0,
      ...clientOptions
    } = options;
    if (!Number.isSafeInteger(max) || max < 1) {
      throw new RangeError('Pool max must be a positive safe integer');
    }
    validateTimeout(idleTimeoutMs, 'idleTimeoutMs');
    validateTimeout(acquireTimeoutMs, 'acquireTimeoutMs');
    if (!Number.isSafeInteger(maxUses) || maxUses < 0) {
      throw new RangeError('maxUses must be a non-negative safe integer');
    }
    this.clientOptions = clientOptions;
    this.max = max;
    this.idleTimeoutMs = idleTimeoutMs;
    this.acquireTimeoutMs = acquireTimeoutMs;
    this.maxUses = maxUses;
  }

  get totalCount(): number {
    return this.total;
  }

  get idleCount(): number {
    return this.idleClients.length;
  }

  get busyCount(): number {
    return this.busyClients.size;
  }

  get resettingCount(): number {
    return this.pendingResets.size;
  }

  /** Calls waiting for a free connection. */
  get waitingCount(): number {
    return this.waiters.reduce((count, waiter) => count + (waiter.active ? 1 : 0), 0);
  }

  /** Leases a connection. Return it with `release()`. `options.signal` stops waiting for one. */
  async connect(options: MySqlCallOptions = {}): Promise<MySqlProtocolPoolConnection> {
    const { signal } = options;
    signal?.throwIfAborted();
    if (this.closed) {
      throw poolClosedError();
    }
    return new Promise((resolve, reject) => {
      const waiter: PoolWaiter = { active: true, connecting: false, resolve, reject };
      if (signal !== undefined) {
        const onAbort = (): void => {
          if (!this.finishWaiter(waiter)) return;
          reject(signal.reason);
          this.drainWaiters();
        };
        signal.addEventListener('abort', onAbort, { once: true });
        waiter.ignoreSignal = () => signal.removeEventListener('abort', onAbort);
      }
      if (this.acquireTimeoutMs > 0) {
        waiter.timeout = setTimeout(() => {
          if (!this.finishWaiter(waiter)) {
            return;
          }
          reject(new MySqlError('Timed out waiting for a MySQL pool connection', { code: 'ER_TOO_MANY_USER_CONNECTIONS', sqlState: 'HY000' }));
          this.drainWaiters();
        }, this.acquireTimeoutMs);
        waiter.timeout.unref?.();
      }
      this.waiters.push(waiter);
      this.pendingWaiters.add(waiter);
      this.drainWaiters();
    });
  }

  /** Runs SQL on a free connection and returns one result per statement, with rows as text by position. */
  async query(
    sql: string,
    parameters?: readonly MySqlParameter[] | MySqlQueryOptions,
  ): Promise<readonly MySqlQueryResult[]> {
    const query = normalizeQueryOptions(parameters);
    return this.withConnection((connection) => connection.query(sql, query), query);
  }

  /**
   * Executes one prepared statement for each set of parameters, in order on one lease.
   * The first error stops the batch. Earlier statements may already have committed.
   */
  async executeMany(
    sql: string,
    batches: readonly (readonly MySqlParameter[])[],
    options: MySqlCallOptions = {},
  ): Promise<readonly (readonly MySqlQueryResult[])[]> {
    const { signal } = options;
    signal?.throwIfAborted();
    if (batches.length === 0) return [];
    const queries = Array.from(batches, (parameters) => {
      if (!Array.isArray(parameters)) throw new TypeError('Each batch entry must be an array of parameters');
      return normalizeQueryOptions({ parameters, signal });
    });
    const connection = await this.connect({ signal });
    try {
      const statement = await connection.prepare(sql, { signal });
      // Check every arity before executing the first statement.
      for (const { parameters } of queries) {
        if (parameters.length !== statement.parameterCount) {
          throw new RangeError(`Prepared statement expects ${statement.parameterCount} parameters but received ${parameters.length}`);
        }
      }
      const results: (readonly MySqlQueryResult[])[] = [];
      for (const query of queries) {
        results.push(await statement.execute(query));
      }
      return results;
    } finally {
      // Release invalidates the statement and resets the session before the next lease.
      if (!connection.isReleased) connection.release();
    }
  }

  /** Runs SQL on any free connection and returns its rows as objects, like `client.queryRows()`. */
  async queryRows<Row extends object = MySqlRow>(sql: string, parameters?: readonly MySqlParameter[] | MySqlQueryOptions): Promise<Row[]> {
    const query = normalizeQueryOptions(parameters);
    return this.withConnection((connection) => connection.queryRows<Row>(sql, query), query);
  }

  /** Reads typed rows by position on any free connection. */
  async queryArrays<Row extends readonly unknown[] = unknown[]>(sql: string, parameters?: readonly MySqlParameter[] | MySqlQueryOptions): Promise<Row[]> {
    const query = normalizeQueryOptions(parameters);
    return this.withConnection((connection) => connection.queryArrays<Row>(sql, query), query);
  }

  /**
   * Reads the rows of the first result set as they arrive, as objects like `queryRows()` returns.
   * Leaving the loop early stops the query and keeps the connection. Queries inside
   * the loop can use the pool, which takes another connection for them.
   *
   * @example
   * for await (const event of pool.queryStream<{ id: number }>('SELECT id FROM events WHERE day = ?', ['2030-05-01'])) {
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
    return typeof second === 'function' ? this.streamRows(sql, second, options) : this.iterateRows<Row>(sql, normalizeQueryOptions(second));
  }

  private async streamRows(
    sql: string,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    options: MySqlQueryStreamOptions | undefined,
  ): Promise<readonly MySqlQuerySummary[]> {
    const query = normalizeQueryOptions(options);
    const connection = await this.connect(query);
    try {
      return await connection.queryStream(sql, onRow, query);
    } finally {
      if (!connection.isReleased) connection.release();
    }
  }

  private async *iterateRows<Row extends object>(
    sql: string,
    query: MySqlQueryOptions,
  ): AsyncGenerator<Row, void, undefined> {
    const connection = await this.connect(query);
    try {
      yield* connection.queryStream<Row>(sql, query);
    } finally {
      if (!connection.isReleased) connection.release();
    }
  }

  /**
   * Runs `operation` with one connection and returns it afterwards, also when `operation` throws. Returning it rolls back an open
   * transaction. The connection is closed if it is broken, or if a call on it is still running.
   */
  async withConnection<T>(
    operation: (connection: MySqlProtocolPoolConnection) => T | Promise<T>,
    options?: MySqlCallOptions,
  ): Promise<T> {
    const connection = await this.connect(options);
    try {
      return await operation(connection);
    } catch (cause) {
      if (!connection.isReleased && connection.isBusy) connection.release(cause ?? new Error('The operation failed'));
      throw cause;
    } finally {
      if (!connection.isReleased) connection.release();
    }
  }

  /** Closes the pool: waiting and new calls are rejected, and running queries finish first. */
  end(): Promise<void> {
    if (this.endPromise !== undefined) {
      return this.endPromise;
    }
    this.closed = true;
    for (const controller of this.pendingConnections.keys()) {
      controller.abort(poolClosedError());
    }
    for (const waiter of [...this.pendingWaiters]) {
      if (this.finishWaiter(waiter)) {
        waiter.reject(poolClosedError());
      }
    }
    for (const idle of this.idleClients) {
      if (idle.timeout !== undefined) clearTimeout(idle.timeout);
    }
    this.idleClients.length = 0;
    const clients = [...this.clients];
    const pendingConnections = [...this.pendingConnections.values()];
    const pendingResets = [...this.pendingResets];
    this.endPromise = Promise.allSettled([
      ...clients.map((client) => client.close().catch(() => client.destroy())),
      ...pendingConnections,
      ...pendingResets,
    ]).then(() => {
      return Promise.allSettled([...this.pendingClosures]);
    }).then(() => {
      this.clients.clear();
      this.busyClients.clear();
      this.useCounts.clear();
      this.total = 0;
    });
    return this.endPromise;
  }

  /** Same as `end()`, for `await using`. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.end();
  }

  private drainWaiters(): void {
    if (this.closed) {
      return;
    }
    for (;;) {
      const waiterIndex = this.waiters.findIndex((candidate) => candidate.active && !candidate.connecting);
      if (waiterIndex < 0) {
        return;
      }
      const waiter = this.waiters[waiterIndex];
      if (waiter === undefined) {
        return;
      }
      const idle = this.takeIdleClient();
      if (idle !== undefined) {
        this.waiters.splice(waiterIndex, 1);
        if (!this.finishWaiter(waiter)) {
          this.releaseClient(idle, true);
          continue;
        }
        this.busyClients.add(idle);
        waiter.resolve(this.createLease(idle));
        continue;
      }
      if (this.total >= this.max) {
        return;
      }
      this.waiters.splice(waiterIndex, 1);
      waiter.connecting = true;
      this.total += 1;
      const controller = new AbortController();
      const pendingConnection = this.connectForWaiter(waiter, controller.signal);
      this.pendingConnections.set(controller, pendingConnection);
      void pendingConnection.then(
        () => this.pendingConnections.delete(controller),
        () => this.pendingConnections.delete(controller),
      );
    }
  }

  private async connectForWaiter(waiter: PoolWaiter, signal: AbortSignal): Promise<void> {
    let client: MySqlProtocolClient;
    try {
      const connectSignal = this.clientOptions.signal === undefined
        ? signal
        : AbortSignal.any([this.clientOptions.signal, signal]);
      client = await MySqlProtocolClient.connect({ ...this.clientOptions, signal: connectSignal });
    } catch (cause) {
      this.total -= 1;
      if (this.finishWaiter(waiter)) {
        waiter.reject(cause instanceof Error ? cause : new Error(String(cause)));
      }
      this.drainWaiters();
      return;
    }
    this.clients.add(client);
    this.useCounts.set(client, 0);
    this.initialMultiStatements.set(client, client.isMultiStatementsEnabled);
    if (this.closed) {
      await client.close().catch(() => undefined);
      this.discardClient(client);
      if (this.finishWaiter(waiter)) waiter.reject(poolClosedError());
      return;
    }
    if (this.finishWaiter(waiter)) {
      this.busyClients.add(client);
      waiter.resolve(this.createLease(client));
    } else {
      this.addIdleClient(client);
    }
    this.drainWaiters();
  }

  private takeIdleClient(): MySqlProtocolClient | undefined {
    while (this.idleClients.length > 0) {
      const idle = this.idleClients.shift();
      if (idle === undefined) return undefined;
      if (idle.timeout !== undefined) clearTimeout(idle.timeout);
      if (idle.client.isConnected) return idle.client;
      this.discardClient(idle.client);
    }
    return undefined;
  }

  private createLease(client: MySqlProtocolClient): MySqlProtocolPoolConnection {
    return new MySqlProtocolPoolConnection(client, (discard, identityChanged) =>
      this.releaseClient(client, discard, identityChanged), this.clientOptions.decoders);
  }

  private releaseClient(client: MySqlProtocolClient, discard: boolean, identityChanged = false): void {
    if (!this.busyClients.delete(client)) {
      return;
    }
    const useCount = (this.useCounts.get(client) ?? 0) + 1;
    this.useCounts.set(client, useCount);
    if (discard || this.closed || !client.isConnected || (this.maxUses > 0 && useCount >= this.maxUses)) {
      this.discardClient(client);
      this.drainWaiters();
      return;
    }
    // MySQL has no command that selects no database, so such a connection cannot get back to how it started.
    if ((this.clientOptions.database ?? '') === '' && client.database !== '') {
      this.discardClient(client);
      this.drainWaiters();
      return;
    }
    const reset = this.resetReleasedClient(client, identityChanged);
    this.pendingResets.add(reset);
    void reset.then(
      () => this.pendingResets.delete(reset),
      () => this.pendingResets.delete(reset),
    );
  }

  private async resetReleasedClient(client: MySqlProtocolClient, identityChanged: boolean): Promise<void> {
    try {
      if (identityChanged) {
        await client.changeUser({
          user: this.clientOptions.user,
          password: this.clientOptions.password ?? '',
          additionalFactorPasswords: this.clientOptions.additionalFactorPasswords ?? [],
          database: this.clientOptions.database ?? '',
          characterSet: this.clientOptions.characterSet ?? 45,
          ...(this.clientOptions.authPluginName === undefined ? {} : { authPluginName: this.clientOptions.authPluginName }),
        });
      } else {
        await client.resetConnection();
        const database = this.clientOptions.database ?? '';
        if (client.database !== database) await client.selectDatabase(database);
      }
      await client.setMultiStatements(this.initialMultiStatements.get(client) ?? false);
      if (this.closed || !this.clients.has(client) || !client.isConnected) {
        this.discardClient(client);
      } else {
        this.addIdleClient(client);
      }
    } catch {
      this.discardClient(client);
    } finally {
      this.drainWaiters();
    }
  }

  private addIdleClient(client: MySqlProtocolClient): void {
    if (this.closed || !client.isConnected) {
      this.discardClient(client);
      return;
    }
    const idle: IdleClient = { client };
    if (this.idleTimeoutMs > 0) {
      idle.timeout = setTimeout(() => {
        const index = this.idleClients.indexOf(idle);
        if (index < 0) return;
        this.idleClients.splice(index, 1);
        this.discardClient(client);
      }, this.idleTimeoutMs);
      idle.timeout.unref?.();
    }
    this.idleClients.push(idle);
  }

  private discardClient(client: MySqlProtocolClient): void {
    const idleIndex = this.idleClients.findIndex((idle) => idle.client === client);
    if (idleIndex >= 0) {
      const idle = this.idleClients.splice(idleIndex, 1)[0];
      if (idle?.timeout !== undefined) clearTimeout(idle.timeout);
    }
    if (!this.clients.delete(client)) {
      return;
    }
    this.busyClients.delete(client);
    this.useCounts.delete(client);
    this.total = Math.max(0, this.total - 1);
    if (client.isConnected) {
      const close = client.close().catch(() => client.destroy());
      this.pendingClosures.add(close);
      void close.then(
        () => this.pendingClosures.delete(close),
        () => this.pendingClosures.delete(close),
      );
    } else {
      client.destroy();
    }
  }

  private finishWaiter(waiter: PoolWaiter): boolean {
    if (!waiter.active) {
      return false;
    }
    waiter.active = false;
    this.pendingWaiters.delete(waiter);
    const index = this.waiters.indexOf(waiter);
    if (index >= 0) this.waiters.splice(index, 1);
    if (waiter.timeout !== undefined) clearTimeout(waiter.timeout);
    waiter.ignoreSignal?.();
    return true;
  }
}

function validateTimeout(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new RangeError(`${name} must be between 0 and 2147483647`);
  }
}

function poolClosedError(): MySqlError {
  return new MySqlError('MySQL connection pool is closed', { code: 'CR_SERVER_GONE_ERROR' });
}
