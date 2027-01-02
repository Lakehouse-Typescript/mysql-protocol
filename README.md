# MySQL Protocol - Build MySQL clients and servers in TypeScript

Use the MySQL wire protocol from either end of a connection. The Node.js client runs queries, pools connections and streams binary log changes. The server API lets MySQL clients query your own database engine.

Node.js 22.15+ · [`mysql-protocol` on npm](https://www.npmjs.com/package/mysql-protocol) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Keep duplicate column names](#keep-duplicate-column-names) · [Features](https://github.com/Lakehouse-Typescript/mysql-protocol/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="install"></a>

## Quick start

Install the client, then [connect to MySQL over TLS](#connect-and-run-a-query). The example uses an `app` database, a read-only account and a trusted CA certificate.

```sh
npm install mysql-protocol
```

## Connect and run a query

This example connects to MySQL over TLS at `127.0.0.1:3306`. You’ll need an `app` database, an `app` user with read access and the trusted CA certificate in `mysql-ca.pem`.

In a fresh `app` database, create the sample row from the MySQL shell. Use an account with permission to create tables and insert rows.

```sql
CREATE TABLE app.users (id INT PRIMARY KEY, name VARCHAR(80) NOT NULL);
INSERT INTO app.users (id, name) VALUES (42, 'Ada');
```

Set `MYSQL_PASSWORD` in your shell and save the code as `query.mts` beside `mysql-ca.pem`.

Run `node --experimental-strip-types query.mts`. The client looks up user `42` and prints `Ada`.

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

<a id="reuse-a-pool-after-a-query-error"></a>

## Reuse a pooled connection

[Release a connection and run the next query](docs/recipes.md#reuse-a-pool-after-a-query-error). Use the [pool guide](docs/pool.md) for limits and timeouts.

## Keep duplicate column names

Use positional results when a query gives two columns the same label. The [database cache example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#cache-database-rows) preserves both fields along with an unsigned 64-bit ID, decimal text and binary data.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `MySqlProtocolClient`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { MySqlProtocolClient } from 'mysql-protocol'; console.log(MySqlProtocolClient.name)")
```

## Guides

- [Client connections and queries](docs/client.md)
- [Connection pools](docs/pool.md)
- [Building a protocol server](docs/server.md)
- [Binary log replication](docs/replication.md)
- [Protocol, wire, and authentication utilities](docs/protocol.md)
