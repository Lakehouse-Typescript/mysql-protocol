# Connection pools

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
  const results = await pool.query('SELECT CURRENT_TIMESTAMP');
  console.log(results[0]?.rows);
} finally {
  await pool.end();
}
```

`pool.query()` and `pool.queryStream()` acquire a connection, run the operation,
and return the connection to the pool.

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

You can also call `connect()` and release the returned lease yourself:

```ts
const connection = await pool.connect();
try {
  await connection.query('SELECT DATABASE()');
} finally {
  connection.release();
}
```

Call `connection.release(error)` to discard a connection after an operation
fails. `withConnection()` handles release automatically and discards the
connection if its callback throws.

## Connection cleanup

The pool resets a connection before reusing it, then restores the configured
database and the initial multi-statement setting. Applications that keep
session-specific data outside MySQL can call `resetConnection()` explicitly.
Reset clears session state and invalidates prepared statements.

Set `database` in the pool options to reuse connections across leases. When no
database is configured, the pool opens a fresh connection for each lease so
each operation starts with the server's default database.

Close prepared statements before releasing their lease. An open prepared
statement belongs to its leased connection. If a lease changes user, the pool
restores its configured identity before making that connection available again.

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
