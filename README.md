# MySQL Protocol — TypeScript wire client and server for Node.js

Connect to MySQL, pool connections or stream changes from the binary log. The server API lets MySQL clients query your own database engine over the classic wire protocol.

Node.js 22.15+ · [`mysql-protocol` on npm](https://www.npmjs.com/package/mysql-protocol) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/mysql-protocol/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="install"></a>

## Quick start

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

<a id="reuse-a-pool-after-a-query-error"></a>

## Reuse a pooled connection

[Release a connection and run the next query](docs/recipes.md#reuse-a-pool-after-a-query-error). Use the [pool guide](docs/pool.md) for limits and timeouts.

## Guides

- [Client connections and queries](docs/client.md)
- [Connection pools](docs/pool.md)
- [Building a protocol server](docs/server.md)
- [Binary log replication](docs/replication.md)
- [Protocol, wire, and authentication utilities](docs/protocol.md)
