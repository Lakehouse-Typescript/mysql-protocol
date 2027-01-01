# Client connections and queries

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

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

## Read rows as objects

`queryRows()` runs SQL and returns the rows of its first result set as objects.
Describe a row with a type parameter:

```ts
const users = await client.queryRows<{ id: number; name: string | null }>(
  'SELECT id, name FROM users WHERE id = ?',
  [42],
);

console.log(users[0]?.name);
```

Values are converted by column type:

| MySQL type | JavaScript value |
| --- | --- |
| `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `YEAR`, `FLOAT`, `DOUBLE` | `number` |
| `BIGINT`, `COUNT(*)` | `bigint` |
| `JSON` | parsed value |
| `BINARY`, `VARBINARY`, `BLOB`, `BIT` | `Buffer` |
| `DECIMAL`, `DATE`, `DATETIME`, `TIMESTAMP`, `TIME`, and all others | `string` |

The client preserves `DECIMAL` as text to retain every digit. It also returns
dates as text because MySQL omits the time zone. Set `decoders` when connecting
to customize a type.

```ts
import { MySqlColumnType, MySqlProtocolClient } from 'mysql-protocol';

const client = await MySqlProtocolClient.connect({
  user: 'app',
  decoders: {
    [MySqlColumnType.NewDecimal]: Number,
    [MySqlColumnType.Tiny]: (text, column) => column.columnLength === 1 ? text === '1' : Number(text),
  },
});
```

Prepared statements have `executeRows()`. Give each column a distinct name with
`AS` when reading objects.

## Keep exact numbers inside JSON

The default JSON decoder uses `JSON.parse`. For a receipt, event, or other
document that you plan to serialize again, use `decodeLosslessJson` to keep
the digits and scale of each number.

```ts
import { decodeLosslessJson, MySqlColumnType, MySqlProtocolClient } from 'mysql-protocol';

const decoders = { [MySqlColumnType.Json]: decodeLosslessJson };
const client = await MySqlProtocolClient.connect({ user: 'app', decoders });
const [row] = await client.queryRows('SELECT doc FROM receipts WHERE id = ?', [42]);
console.log(JSON.stringify(row.doc)); // {"id":18446744073709551615,"price":12.50}
```

Ordinary numbers stay JavaScript numbers. Unsafe integers and numbers whose
spelling would change, such as `12.50`, become `JSON.rawJSON` values.
`JSON.stringify` writes them as numeric tokens. Use `JSON.isRawJSON(value)`
to recognize one and `value.rawJSON` to read its digits as text.
The same `decoders` work with pools, prepared statements and
`decodeBinlogRows(event, { decoders })`.

## Read typed rows by position

Use `queryArrays()` to keep both columns of a join with matching names.
The same conversions and custom decoders apply to each position.

```ts
const pairs = await client.queryArrays<[number, number]>(
  'SELECT users.id, orders.id FROM users JOIN orders ON orders.user_id = users.id',
);
for (const [userId, orderId] of pairs) console.log(userId, orderId);
```

Pools and leased connections also offer `queryArrays()`. For a prepared
statement, use `statement.executeArrays(parameters)`. To convert one existing
result, pass it to `decodeRowArrays(result, decoders)`.

## Run queries

`query()` returns an array because one command can produce several result sets,
with rows as text by position. Pass values as the second argument to use a
prepared statement:

```ts
const results = await client.query(
  'SELECT id, name FROM users WHERE id = ?',
  [42],
);

for (const result of results) {
  console.log(result.columns, result.rows);
}
```

Values are text, so every digit is kept. `decodeRows(result)` turns the rows of
one result into objects. Binary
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

The client and pool capture parameters and attributes when you call a query
or prepared statement method. You can immediately reuse the array, change a
`Date`, or refill a byte buffer. This also applies when you create a row
iterator. Text uses the session character set in effect when the query runs.

A query with parameters leaves its prepared statement on the server, so that the
next one with the same SQL needs one round trip less. `statementCacheSize` sets
how many each connection keeps, 32 by default, and `0` turns this off. The client
prepares again after `SET`, `USE`, `selectDatabase()`, and `resetConnection()`,
because a statement keeps the settings it was prepared with.

Use `bigint` or text to preserve exact integers from 2^53 through 2^64 − 1.
Larger numbers are sent as `DOUBLE`.

## Handle errors

Failed calls reject with a `MySqlError`. `code` is MySQL's name for the error,
`errno` its number, `sqlState` the SQLSTATE, and `fatal` tells whether the
connection is lost:

```ts
import { MySqlError } from 'mysql-protocol';

try {
  await client.query('INSERT INTO users (email) VALUES (?)', ['ada@example.com']);
} catch (error) {
  if (!(error instanceof MySqlError) || error.code !== 'ER_DUP_ENTRY') throw error;
  console.log('This address is already registered');
}
```

An error without a common name has a `code` such as `ERRNO_1836`.

A disconnect reports `CR_SERVER_LOST` for active calls and
`CR_SERVER_GONE_ERROR` for later calls. A text decoding error reports
`ER_CANNOT_CONVERT_STRING` for the affected query alone. Use
`decodeValuesAs: 'buffer'` to read the original bytes.

## Set message limits

`maxMessageBytes` limits what the client sends and accepts, and defaults to 64 MiB.
The client checks the size locally and reports `ER_NET_PACKET_TOO_LARGE` for larger statements.
`maxPacketBytes` sets a lower limit for what the server sends, such as one row.

## Cancel a query

Pass `signal` in the options of any query or prepared-statement call:

```ts
const events = await client.queryRows('SELECT * FROM events WHERE day = ?', {
  parameters: ['2030-05-01'],
  signal: AbortSignal.timeout(5_000),
});
```

When the signal aborts, the call rejects with the signal's reason, and the client
sends `KILL QUERY` over a second connection. The connection stays open and can
run the next query. If cancellation encounters a connection error, the client closes
the original connection. Queued calls cancelled before dispatch stay local.
`connect()`, `prepare()`, `pool.connect()`, and `startBinlogReplication()` accept
a signal too.

Clients, pools, leased connections, prepared statements, servers, and binlog
streams support `await using`, which closes them at the end of the block.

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

`executeStream(options)` reads rows as an async iterable through a read-only
cursor, and `executeStream(onRow, options)` passes them to a callback.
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
string or byte chunks. Strings default to text and bytes default to binary.
The client copies inline bytes and arrays of chunks when you submit the call.
For large inputs, pass a generator or stream to produce chunks as the query
runs. The client joins UTF-16 surrogate pairs split across adjacent string chunks.

## Stream query rows

Loop over `queryStream()` to process rows as they arrive. It takes the same
parameters and options as `queryRows()`, reads ahead by a small number of rows,
and then waits for your loop:

```ts
for await (const event of client.queryStream<{ id: number; payload: string }>(
  'SELECT id, payload FROM events WHERE day = ?',
  ['2030-05-01'],
)) {
  console.log(event.id, event.payload);
}
```

Leaving the loop early stops the query on the server and keeps the connection.
The connection is busy until the loop ends, so run other queries inside the loop
on another connection. A pool does this for you.

Pass a callback instead when you need every result set, the text by position, or
the affected-row counts. `queryStream(sql, onRow, options)` calls `onRow` for each
row and returns a summary for each result set when the query finishes:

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
`options` takes `parameters`, `attributes`, and `signal`, like `query()`.

## Character sets and session controls

`characterSet` selects a supported collation ID for the initial connection and
defaults to `45` (`utf8mb4_general_ci`). UTF-8 collations and MySQL `latin1`
(Windows-1252) collations are supported, including MariaDB UCA 14.0
`utf8mb3` and `utf8mb4` collations. Query text, prepared values, metadata, and
result text use the active connection encoding. Prefer the default encoding to preserve the full character set.
MySQL uses `?` for characters outside the active encoding, including in JSON.

`ascii` is supported as well. Text in a column of another character set, which
only arrives when `character_set_results` is `NULL`, is returned as a `Buffer`.

Call `setCharacterSet(collationId)` to change the session encoding.
Successful `SET NAMES` and `SET CHARACTER SET` queries also update it, including
when sent through streaming or prepared statements. MySQL reports other changes,
such as `SET character_set_results`, and the client follows them.
`resetConnection()` restores the configured `characterSet`.

`client.database` is the current default database, also after `USE`. It is
`undefined` when the server omits schema changes from its response, for example
with `session_track_schema = OFF`. `selectDatabase()` tracks either mode.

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
  the server advertises plaintext only. A socket connection uses `socketPath`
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
order. Use positional parameters only with single statements.

Set `foundRows: true` to receive matched-row counts for updates. The default
reports rows changed.
