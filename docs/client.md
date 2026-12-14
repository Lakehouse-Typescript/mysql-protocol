# Client connections and queries

`MySqlProtocolClient` opens one connection to a MySQL-compatible server. A
client sends one command at a time and keeps the server session state between
commands.

## Connect

```ts
import { readFileSync } from 'node:fs';
import { MySqlProtocolClient } from 'mysql-protocol';

const client = await MySqlProtocolClient.connect({
  host: '127.0.0.1',
  port: 3306,
  user: 'app',
  password: process.env.MYSQL_PASSWORD,
  database: 'app',
  ssl: { ca: readFileSync('./mysql-ca.pem') },
});
```

The CA file establishes the server's identity. Use `ssl: true` when the
certificate chains to a CA already trusted by Node.js. Use `socketPath` to
connect through a Unix socket. Set `connectionTimeoutMs`
to configure the connection timeout, or pass an `AbortSignal` as `signal` to
cancel connection setup. `client.close()` closes the connection; use
`client.destroy(error)` to immediately discard it after an application error.

## Run queries

`query()` returns an array because one command can produce several result sets.
Pass values as the second argument to use a prepared statement:

```ts
const results = await client.query(
  'SELECT id, name FROM users WHERE id = ?',
  [42],
);

for (const result of results) {
  console.log(result.columns, result.rows);
}
```

Integer values are returned as strings to preserve their exact values. Binary
columns such as `BINARY`, `VARBINARY`, and binary `BLOB` return `Buffer` values.
Text columns with a `_bin` collation remain text. Set
`decodeValuesAs: 'buffer'` to receive other result fields as buffers.

Each result includes its columns, rows, affected-row count, insert ID, warning
count, status flags, and server info. Counts and IDs use `bigint`. When the
server sends session tracking data, the result includes its raw payload in
`sessionState`; `client.lastSessionState` exposes the latest payload.

Pass `{ parameters, attributes }` when a query also needs named query
attributes:

```ts
await client.query('SELECT ?', {
  parameters: ['hello'],
  attributes: { request_id: 'job-42' },
});
```

Attributes can also be an array of `{ name, value }` entries. The server must
negotiate query attributes for them to be sent.

## Prepared statements

Use `prepare()` when a statement is reused or needs cursor-based streaming:

```ts
const statement = await client.prepare(
  'SELECT name FROM users WHERE id = ?',
);

try {
  const results = await statement.execute([42]);
  console.log(results[0]?.rows);
} finally {
  await statement.close();
}
```

`executeStream(onRow, options)` streams rows through a read-only cursor.
`options.fetchSize` sets the row batch size and defaults to `128`.
`statement.reset()` closes an open cursor and clears staged long parameter data
while keeping the statement ready for reuse.

Wrap large text or binary parameters in `MySqlLongData` to send them in chunks:

```ts
import { MySqlLongData } from 'mysql-protocol';

const image = new MySqlLongData(imageChunks, 'binary');
await client.query('INSERT INTO images (data) VALUES (?)', [image]);
```

Sources can be a `Uint8Array`, a string, or an iterable or async iterable of
string or byte chunks. String sources default to text; byte sources default to
binary.

## Stream query rows

`queryStream(sql, onRow, options)` calls `onRow` for each row and returns a
summary for each result set when the query finishes:

```ts
const summaries = await client.queryStream(
  'SELECT id, name FROM users',
  async ({ resultIndex, columns, row }) => {
    await writeRow({ resultIndex, columns, row });
  },
);
```

Each callback value includes the result-set index, column metadata, the row,
and `metadataAvailable`. Use a separate connection for database work started
inside the callback; the active connection is reading the current result.
Streaming supports query attributes through the `options` argument.

## Character sets and session controls

`characterSet` selects a supported collation ID for the initial connection and
defaults to `45` (`utf8mb4_general_ci`). UTF-8 collations and MySQL `latin1`
(Windows-1252) collations are supported, including MariaDB UCA 14.0
`utf8mb3` and `utf8mb4` collations. Query text, prepared values, metadata, and
result text use the active connection encoding. JSON results use UTF-8.

Call `setCharacterSet(collationId)` to change the session encoding.
Successful `SET NAMES` and `SET CHARACTER SET` queries also update it, including
when sent through streaming or prepared statements. `resetConnection()` restores
the configured `characterSet`.

Other session methods include `selectDatabase()`, `changeUser()`,
`setMultiStatements()`, `ping()`, `statistics()`, `debug()`, and `listFields()`.
`changeUser()` clears session state and prepared statements. It accepts an
optional database, character set, authentication plugin, and additional factor
passwords.

## TLS, authentication, and compression

- `ssl: true` requires TLS and verifies the server certificate against Node.js's
  trusted certificates. Pass TLS options such as `ca` through `ssl` when the
  server uses a private certificate authority.
- `ssl: 'prefer'` tries TLS over TCP and opens a fresh plaintext connection if
  the server does not advertise TLS. A socket connection uses `socketPath`
  directly. For deliberately unverified TLS, pass
  `ssl: { rejectUnauthorized: false }` explicitly.
- Authentication supports `mysql_native_password`, `caching_sha2_password`,
  and `sha256_password`. For `sha256_password` over unencrypted TCP, configure
  `serverPublicKey` or enable `allowPublicKeyRetrieval`.
- Provide `additionalFactorPasswords` for accounts that use up to two more
  authentication factors.
- Set `compression` to `'zlib'`, `'zstd'`, or `'auto'` to negotiate compressed
  packets after authentication. `auto` offers both; MySQL selects zlib when
  both are available. `zstdCompressionLevel` defaults to `3`.

## Local file uploads and multi-statement queries

Set `localInfile` to a callback that maps a requested filename to bytes or an
iterable of byte chunks. This lets the application decide which input the
server can read. The upload streams with backpressure.

Set `multiStatements: true` when connecting, or call `setMultiStatements(true)`
after connecting if the capability was advertised. The server must also enable
multi-statement support. `query()` and `queryStream()` return results in server
order. Multi-statement text queries use no positional parameters.

Set `foundRows: true` to receive matched-row counts for updates. The default
reports rows changed.
