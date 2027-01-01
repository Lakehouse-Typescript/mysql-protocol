# Connection pools

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

`MySqlProtocolPool` manages reusable client connections. Use `pool.query()` for
one operation, or lease a connection when several operations must share the
same session.

## Run one query

```ts
import { MySqlProtocolPool } from 'mysql-protocol';

const pool = new MySqlProtocolPool({
  host: '127.0.0.1',
  user: 'app',
  password: process.env.MYSQL_PASSWORD,
  database: 'app',
  max: 12,
});

try {
  const users = await pool.queryRows<{ id: number; name: string }>('SELECT id, name FROM users');
  console.log(users[0]?.name);
} finally {
  await pool.end();
}
```

`pool.queryRows()`, `pool.queryArrays()`, `pool.query()` and `pool.queryStream()` acquire a connection,
run the operation, and return the connection to the pool. Use `queryArrays()` to
read [typed rows by position](client.md#read-typed-rows-by-position).
Pass `{ signal }` as the second argument to `pool.withConnection(callback, { signal })`
to cancel the wait for a lease. The callback controls its own queries once it starts.

## Repeat a parameterized query

Use `executeMany()` to prepare once and run a bounded batch on one connection.
The results are in input order. Each entry has the same shape as the result of
`pool.query()`. The pool resets the session once after the batch.

```ts
const results = await pool.executeMany('SELECT name FROM users WHERE id = ?', [[10], [20]]);
console.log(results[0]?.[0]?.rows);
```

The pool captures all rows when you call `executeMany()`, including dates and
byte buffers. You can reuse the input arrays while the batch waits for a connection.

An empty batch skips connection checkout. A parameter count mismatch stops the batch
before any execution. A server error or cancellation stops further executions.
Earlier writes can already be committed. For atomic writes, use a transaction
inside `withConnection()`. Keep batches small enough to hold the results in memory.

## Share a session

Use `withConnection()` for a transaction or a sequence that depends on session
state:

```ts
await pool.withConnection(async (connection) => {
  await connection.query('START TRANSACTION');
  await connection.query('UPDATE accounts SET balance = balance - ? WHERE id = ?', [10, 1]);
  await connection.query('UPDATE accounts SET balance = balance + ? WHERE id = ?', [10, 2]);
  await connection.query('COMMIT');
});
```

You can also call `connect()` and release the returned lease yourself.
`connect({ signal })` stops waiting for a connection when the signal aborts:

```ts
const connection = await pool.connect();
try {
  await connection.query('SELECT DATABASE()');
} finally {
  connection.release();
}
```

Call `connection.release(error)` to close the connection and remove it from the pool.
`withConnection()` handles release automatically. When its callback throws, the pool
rolls back any open transaction. It reuses healthy, idle connections and closes
those with connection errors or calls still in progress.

## Connection cleanup

The pool resets a connection before reusing it, then restores the configured
database and the initial multi-statement setting. Applications that keep
session-specific data outside MySQL can call `resetConnection()` explicitly.
Reset clears session state and invalidates prepared statements. It takes one round
trip after each lease, or two with compression or after a change of the database.

Selecting a default database persists for the lifetime of a MySQL connection.
When a pool omits `database`, it closes any connection that selected one at the
end of its lease. The next lease starts with the pool’s original settings.

Prepared statement handles belong to their lease and are invalidated when the
lease is released. If a lease changes user, the pool restores its configured
identity before making that connection available again.

`end()` cancels connection attempts that are still in progress and closes all
pool connections. It is safe to call `end()` more than once.

## Pool options

Pool options extend the client connection options:

| Option | Default | Purpose |
| --- | ---: | --- |
| `max` | `10` | Maximum number of open connections. |
| `idleTimeoutMs` | `30000` | Time before an unused connection closes. |
| `acquireTimeoutMs` | `30000` | Maximum time to wait for a lease. Set `0` to wait without a timeout. |
| `maxUses` | `0` | Maximum leases per connection. `0` keeps a connection until it expires or closes. |

`totalCount`, `idleCount`, `busyCount`, `resettingCount`, and `waitingCount`
report the pool's current activity.
