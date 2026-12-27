# MySQL Protocol — TypeScript clients and servers

Build MySQL wire protocol clients and servers in TypeScript with connection pooling and binary log replication. Use the classic protocol from Node.js to connect to a database, serve your own query engine, or consume changes from the binlog.

Node.js 22.15.0+ · [`mysql-protocol` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#connect-and-run-a-query) · [Connection pools](#scope-a-pool-and-its-leases) · [Features](https://github.com/Lakehouse-Typescript/mysql-protocol/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](LICENSE)

## Install

```sh
npm install mysql-protocol
```

## Connect and run a query

The example uses a TLS-enabled MySQL server at `127.0.0.1`, an `app` database
and a user named `app` with read access. Save the trusted CA certificate as
`mysql-ca.pem`. In a fresh database, create this sample row from the MySQL shell
using an account with table creation and insert privileges.

```sql
CREATE TABLE app.users (id INT PRIMARY KEY, name VARCHAR(80) NOT NULL);
INSERT INTO app.users (id, name) VALUES (42, 'Ada');
```

The lookup below prints `Ada`. The primary key also makes the same query
suitable for looking up one row in a larger table. Set `MYSQL_PASSWORD`
in the current shell, save this as `query.mts` next to the CA file, and run
`node --experimental-strip-types query.mts`.

```ts
import { readFileSync } from 'node:fs';
import { MySqlProtocolClient } from 'mysql-protocol';

const password = process.env.MYSQL_PASSWORD;
if (password === undefined) throw new Error('Set MYSQL_PASSWORD');

const client = await MySqlProtocolClient.connect({
  host: '127.0.0.1',
  user: 'app',
  password,
  database: 'app',
  ssl: { ca: readFileSync('./mysql-ca.pem') },
});

try {
  const users = await client.queryRows<{ id: number; name: string }>(
    'SELECT id, name FROM users WHERE id = ?',
    [42],
  );
  console.log(users[0]?.name);
} finally {
  await client.close();
}
```

The client supports text and prepared queries, row streaming, connection pools,
TLS, compression, and the `mysql_native_password`, `caching_sha2_password`,
and `sha256_password` authentication plugins. `queryRows()` returns objects
with numbers, `bigint` values, and parsed JSON. `query()` returns every result
set of a command with exact text values by position.

For joins with repeated column names, use `client.queryArrays<[number, number]>(sql)`
or `pool.queryArrays(sql)`. Each row keeps the original column order and the same
value conversions as `queryRows()`. Prepared statements offer `executeArrays()`.
Use `decodeRowArrays(result, decoders)` to convert a result you already have.

## Guides

- [Client connections and queries](docs/client.md)
- [Connection pools](docs/pool.md)
- [Building a protocol server](docs/server.md)
- [Binary log replication](docs/replication.md)
- [Protocol, wire, and authentication utilities](docs/protocol.md)

## Package entry points

```ts
import { MySqlProtocolClient } from 'mysql-protocol';
import { MySqlProtocolPool } from 'mysql-protocol/pool';
import { createMySqlProtocolServer } from 'mysql-protocol/server';
import { MySqlBinlogDecoder } from 'mysql-protocol/replication';
import { PacketChannel } from 'mysql-protocol/protocol';
```

The root entry point exports the main client, pool, server, error, type,
protocol, and replication APIs. The focused entry points expose the same
features by area.

## Scope a pool and its leases

```ts
import { MySqlProtocolPool } from "mysql-protocol";

async function checkConnection() {
  await using pool = new MySqlProtocolPool({ host: "127.0.0.1", user: "app", max: 2 });
  await using connection = await pool.connect();
  return await connection.query("SELECT 1");
}
```

TypeScript disposes resources in reverse order on return or throw. The
connection returns first, then the pool ends. A long-running service can
keep the pool in its outer scope and lease one connection per request.
The same pattern works with `PostgresProtocolPool` from `postgres-protocol`.

## Reuse a pool after a query error

Run this with a local MySQL server and set `MYSQL_USER` and `MYSQL_PASSWORD` for a test account. Each call leases the single connection. The second call acquires it after the first query reports a SQL error. The third acquires it after an early return.

```ts
import { MySqlError, MySqlProtocolPool } from "mysql-protocol";

await using pool = new MySqlProtocolPool({
  host: "127.0.0.1", user: process.env["MYSQL_USER"] ?? "app",
  password: process.env["MYSQL_PASSWORD"] ?? "", max: 1,
});
async function read(mode: "fail" | "skip" | "read") {
  await using lease = await pool.connect();
  if (mode === "skip") return [];
  return await lease.queryRows(mode === "fail" ? "SELECT FROM" : "SELECT 1 AS ok");
}
try {
  await read("fail");
} catch (error) {
  if (!(error instanceof MySqlError) || error.code !== "ER_PARSE_ERROR") throw error;
}
await read("skip");
console.log(await read("read"));
```

## Narrow caught errors

Import `isMySqlError` from `mysql-protocol` or `mysql-protocol/errors` to
narrow a caught value. `isMySqlError(error, 'ER_DUP_ENTRY')` checks the class
and the exact `code`. Pass several values to handle a group, or just the error
to match the whole class.

## Development

```sh
npm ci
npm run build
npm run typecheck
npm test
npm pack --dry-run
```

The test suite also supports an optional MySQL or MariaDB instance. Choose a
database where the test user can create and drop tables, then run

```sh
MYSQL_PROTOCOL_TEST_HOST=127.0.0.1 \
MYSQL_PROTOCOL_TEST_PORT=3306 \
MYSQL_PROTOCOL_TEST_DATABASE=protocol_test \
MYSQL_PROTOCOL_TEST_USER=app \
MYSQL_PROTOCOL_TEST_PASSWORD="$MYSQL_PASSWORD" npm test
```

Set `MYSQL_PROTOCOL_TEST_SOCKET` to use a Unix socket. The interoperability
tests drop the uniquely named tables they create. Set `MYSQL_PROTOCOL_TEST_SSL=1`
to require verified TLS. For an isolated test instance that uses RSA password
exchange, `MYSQL_PROTOCOL_TEST_ALLOW_PUBLIC_KEY_RETRIEVAL=1` enables key
retrieval explicitly.

For an isolated server with row-based binary logging and replication
permissions, set `MYSQL_PROTOCOL_TEST_REPLICATION=1` to exercise binlog
decoding.

The package source is in [`src/`](src/). Public types are emitted alongside
the JavaScript build in `dist/`.

### Read a result across frame boundaries

The client advertises a message limit during connection setup. The framing
tests compare a result spanning multiple frames with the same path under a
smaller advertised limit.

```sh
npm run build
node --test test/large-result-framing.test.mjs
```

[lh-pkg]: https://www.npmjs.com/package/mysql-protocol
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
