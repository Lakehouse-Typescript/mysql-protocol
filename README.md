# mysql-protocol

`mysql-protocol` is a TypeScript implementation of the MySQL classic protocol
for Node.js. Use it to connect to MySQL-compatible servers, build a protocol
server around your own query engine, or consume binary logs.

Requires Node.js 22.15 or newer.

## Install

```sh
npm install mysql-protocol
```

## Connect and run a query

```ts
import { readFileSync } from 'node:fs';
import { MySqlProtocolClient } from 'mysql-protocol';

const client = await MySqlProtocolClient.connect({
  host: '127.0.0.1',
  user: 'app',
  password: 'secret',
  database: 'app',
  ssl: { ca: readFileSync('./mysql-ca.pem') },
});

try {
  const [result] = await client.query(
    'SELECT id, name FROM users WHERE id = ?',
    [42],
  );
  console.log(result?.rows);
} finally {
  await client.close();
}
```

The client supports text and prepared queries, row streaming, connection pools,
TLS, compression, and the `mysql_native_password`, `caching_sha2_password`,
and `sha256_password` authentication plugins. Numeric integer values are
returned as strings so their full values remain exact.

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

## Development

```sh
npm ci
npm run build
npm run typecheck
npm pack --dry-run
```

The package source is in [`src/`](src/). Public types are emitted alongside
the JavaScript build in `dist/`.
