import { MySqlError } from './errors.js';
import { MySqlPreparedStatement, MySqlProtocolClient } from './client.js';
import type {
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
}

interface IdleClient {
  readonly client: MySqlProtocolClient;
  timeout?: ReturnType<typeof setTimeout>;
}

export class MySqlProtocolPoolConnection {
  private released = false;
  private activeOperations = 0;
  private identityChanged = false;
  private readonly openStatements = new Map<object, MySqlPreparedStatement>();

  constructor(
    private readonly client: MySqlProtocolClient,
    private readonly releaseClient: (discard: boolean, identityChanged: boolean) => void,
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

  get connectionId(): number | undefined {
    return this.client.connectionId;
  }

  async query(
    sql: string,
    parameters?: readonly MySqlParameter[] | MySqlQueryOptions,
  ): Promise<readonly MySqlQueryResult[]> {
    return this.track(() => this.client.query(sql, parameters));
  }

  async queryStream(
    sql: string,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    options?: MySqlQueryStreamOptions,
  ): Promise<readonly MySqlQuerySummary[]> {
    return this.track(() => this.client.queryStream(sql, onRow, options));
  }

  async prepare(sql: string): Promise<MySqlPreparedStatement> {
    const statement = await this.track(() => this.client.prepare(sql));
    const lease = {};
    const pooledStatement = new MySqlPreparedStatement(
      statement.id,
      statement.parameterCount,
      async (_id, parameters, attributes) => this.track(
        () => statement.execute({ parameters, ...(attributes === undefined ? {} : { attributes }) }),
        lease,
      ),
      async () => {
        try {
          await this.track(() => statement.close(), lease);
        } finally {
          if (statement.isClosed) this.openStatements.delete(lease);
        }
      },
      () => !this.released && this.client.isConnected && this.openStatements.has(lease),
      async (_id, parameters, onRow, fetchSize, attributes) => this.track(
        () => statement.executeStream(onRow, {
          parameters,
          ...(attributes === undefined ? {} : { attributes }),
          fetchSize,
        }),
        lease,
      ),
      async () => this.track(() => statement.reset(), lease),
    );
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
    if (connected && this.openStatements.size !== 0) {
      throw new Error('Close prepared statements before releasing a pooled MySQL connection');
    }
    if (!connected) {
      this.invalidateStatements();
    }
    this.released = true;
    this.releaseClient(!connected, this.identityChanged);
  }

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
    this.assertOpen();
    if (statementLease !== undefined && !this.openStatements.has(statementLease)) {
      throw new MySqlError('Prepared statement is closed or no longer belongs to this connection', { code: 1243, sqlState: 'HY000' });
    }
    this.activeOperations += 1;
    try {
      return await operation();
    } finally {
      this.activeOperations -= 1;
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
      throw new MySqlError('Pooled MySQL connection has been released', { code: 2006, sqlState: 'HY000' });
    }
  }
}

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

  get waitingCount(): number {
    return this.waiters.reduce((count, waiter) => count + (waiter.active ? 1 : 0), 0);
  }

  async connect(): Promise<MySqlProtocolPoolConnection> {
    if (this.closed) {
      throw poolClosedError();
    }
    return new Promise((resolve, reject) => {
      const waiter: PoolWaiter = { active: true, connecting: false, resolve, reject };
      if (this.acquireTimeoutMs > 0) {
        waiter.timeout = setTimeout(() => {
          if (!this.finishWaiter(waiter)) {
            return;
          }
          reject(new MySqlError('Timed out waiting for a MySQL pool connection', { code: 1203, sqlState: 'HY000' }));
          this.drainWaiters();
        }, this.acquireTimeoutMs);
        waiter.timeout.unref?.();
      }
      this.waiters.push(waiter);
      this.pendingWaiters.add(waiter);
      this.drainWaiters();
    });
  }

  async query(
    sql: string,
    parameters?: readonly MySqlParameter[] | MySqlQueryOptions,
  ): Promise<readonly MySqlQueryResult[]> {
    const connection = await this.connect();
    try {
      return await connection.query(sql, parameters);
    } finally {
      if (!connection.isReleased) connection.release();
    }
  }

  async queryStream(
    sql: string,
    onRow: (row: MySqlQueryStreamRow) => void | Promise<void>,
    options?: MySqlQueryStreamOptions,
  ): Promise<readonly MySqlQuerySummary[]> {
    const connection = await this.connect();
    try {
      return await connection.queryStream(sql, onRow, options);
    } finally {
      if (!connection.isReleased) connection.release();
    }
  }

  async withConnection<T>(operation: (connection: MySqlProtocolPoolConnection) => T | Promise<T>): Promise<T> {
    const connection = await this.connect();
    try {
      return await operation(connection);
    } catch (cause) {
      if (!connection.isReleased) connection.release(cause);
      throw cause;
    } finally {
      if (!connection.isReleased) connection.release();
    }
  }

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
      this.releaseClient(client, discard, identityChanged));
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
    if (this.clientOptions.database === undefined || this.clientOptions.database.length === 0) {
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
          database: this.clientOptions.database!,
          characterSet: this.clientOptions.characterSet ?? 45,
          ...(this.clientOptions.authPluginName === undefined ? {} : { authPluginName: this.clientOptions.authPluginName }),
        });
      } else {
        await client.resetConnection();
        await client.selectDatabase(this.clientOptions.database!);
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
    return true;
  }
}

function validateTimeout(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new RangeError(`${name} must be between 0 and 2147483647`);
  }
}

function poolClosedError(): MySqlError {
  return new MySqlError('MySQL connection pool is closed', { code: 2006, sqlState: 'HY000' });
}
