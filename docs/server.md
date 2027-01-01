# Building a protocol server

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

[Start a server](#start-a-server) · [Return query results](#return-query-results) · [Serve a Trino or DuckDB result](#serve-a-trino-or-duckdb-result) · [Return a query error](#return-a-query-error) · [Describe prepared statements](#describe-prepared-statements) · [Configure the session and transport](#configure-the-session-and-transport) · [Optional protocol features](#optional-protocol-features)

`createMySqlProtocolServer()` accepts MySQL classic protocol connections and
passes SQL work to your application. Your `execute` callback can connect the
protocol layer to a query engine, a service, or another data source.

## Start a server

```ts
import {
  createMySqlProtocolServer,
  MySqlColumnType,
} from 'mysql-protocol';

const server = createMySqlProtocolServer({
  host: '127.0.0.1',
  port: 3307,
  authentication: {
    mode: 'password',
    getPassword: ({ user }) => user === 'app' ? 'secret' : null,
  },
  execute: async ({ input, context, signal }) => {
    console.log(`${context.user}: ${input.sql}`);
    signal.throwIfAborted();

    return {
      columns: [{ name: 'answer', type: MySqlColumnType.Long }],
      rows: [[42]],
    };
  },
});

const address = await server.listen();
console.log(address);

// When the application shuts down:
await server.close();
```

Use `authentication: { mode: 'trust' }` for environments where the application
provides its own access control. Password mode supports
`mysql_native_password`, `caching_sha2_password`, and `sha256_password`.
`getAdditionalFactors` can provide up to two additional authentication factors.
A wrong password and an unknown user get the same answer, `ER_ACCESS_DENIED_ERROR`
with the text that MySQL uses.

## Return query results

The `execute` callback receives a `MySqlQueryExecution`:

- `input` contains the SQL, whether it arrived as text or a prepared statement,
  positional parameters, and negotiated query attributes.
- `context` contains the authenticated user, selected database, character set,
  connection attributes, connection ID, TLS state, and server status flags.
- `signal` is aborted when the client disconnects, or when the same user stops the
  query with `KILL QUERY` and its connection ID. The server answers that command
  itself for active IDs and forwards other IDs to `execute`.
- `foundRowsRequested` and `multiStatementsEnabled` report negotiated session
  behavior.

Return column definitions and rows for a result set. Rows can be an array or an
async iterable. For an update, return values such as `affectedRows`, `insertId`,
`warningCount`, `statusFlags`, and `info` as needed. The callback can return an
array of result sets when the client and server negotiate multi-statement
support.

For numeric values, text queries and prepared statements use the same display
rules. Set `decimals` on a `FLOAT` or `DOUBLE` column for a fixed number of
fractional digits. Without a fixed scale, `FLOAT` displays up to six significant
digits. For example, `35008.25` displays as `35008.2`. Use `DOUBLE` for more
precision. For zero padding, set `MySqlColumnFlag.ZeroFill` and specify the
display width in `columnLength`. Numeric `YEAR` values use four digits.
Text queries preserve strings and bytes supplied by the handler for numeric
columns.

## Serve a Trino or DuckDB result

`toMySqlResult` accepts `{ columns, rows }` from `trino-typescript` or
`duckdb-typescript`. Columns have a `name` and SQL `type`. Rows can be
positional arrays or objects keyed by column name. The adapter reads an
async source on demand and keeps the schema for an empty result.

These callbacks serve a fixed report using a Trino `QueryManager` named
`queries` and an application session. Pass them to `createMySqlProtocolServer`.

```ts
import { toMySqlColumns, toMySqlResult } from 'mysql-protocol';

const fields = [{ name: 'id', type: 'BIGINT' }];
const report = {
  describe: () => ({ columns: toMySqlColumns(fields) }),
  execute: async ({ signal }: { signal: AbortSignal }) =>
    toMySqlResult(await queries.stream('SELECT id FROM orders', session, { signal })),
};
```

For DuckDB, return `toMySqlResult(await db.query('SELECT id FROM orders'))`.
Use `bigint` for wide integers, strings for decimals and `Uint8Array` for bytes.
Dates use UTC for JavaScript `Date` values. Local timestamps support up to six
fractional digits. Cast nested values to `VARCHAR` in the query for text output.

MySQL receives signed and unsigned integer flags, exact `DECIMAL` values and
`DATETIME` for timestamps. For mysql2, use `supportBigNumbers: true`,
`bigNumberStrings: true` and `dateStrings: true` to keep every digit.

<a id="fail-a-query"></a>

## Return a query error

Throw a `MySqlError` to return a protocol error. Its `code` is MySQL's name for the
error, which also sets the error number and SQLSTATE that drivers look at:

```ts
import { createMySqlProtocolServer, MySqlError } from 'mysql-protocol';

const server = createMySqlProtocolServer({
  authentication: { mode: 'trust' },
  execute: ({ input }) => {
    throw new MySqlError(`Cannot run ${input.sql}`, { code: 'ER_NOT_SUPPORTED_YET' });
  },
  onError: (error, session) => console.error(session?.user, error),
});
```

Pass `errno` and `sqlState` for an error without a name in `MySqlErrorCode`. Any
other error is sent as `Internal server error`, so its text stays on the server.
`onError` receives every error in full.

## Describe prepared statements

Use `describe` to provide parameter and result metadata for prepared
statements. It can return `parameterTypes` and `columns`. The server uses
`VAR_STRING` for result columns whose type is omitted. A custom `describe`
callback is useful when parameter counts depend on session `sql_mode`.

String result values follow each column's `characterSet` metadata, which
defaults to the active session collation. Sessions using other encodings than
UTF-8 escape non-ASCII JSON characters as `\uXXXX`. `Uint8Array` values preserve their
bytes. `true` and `false` are sent as 1 and 0. JavaScript `Date` values use UTC fields and MySQL `DATE`/`DATETIME` years
1000–9999. SQL date/time strings preserve their supplied fields and
microseconds.

## Configure the session and transport

- Set `tls` with Node.js TLS options to enable encrypted connections. Set
  `requireTls: true` to require clients to use TLS.
- Set `compression` to `'zlib'`, `'zstd'`, or `'auto'` to advertise supported
  compressed packet formats.
- Set `multiStatements: true` to negotiate multi-statement queries.
- Set `characterSet` to choose the server's initial collation ID.
- Set `maxMessageBytes`, `maxLongDataBytes`, and `maxBufferedBytes` to control
  protocol message, staged parameter, and receive buffer limits.
- `connectionTimeoutMs` is the time a client has to log in, 10 seconds by default.
  Until then, its messages can have at most 128 KiB.
- Set `maxConnections` to refuse further clients with `ER_CON_COUNT_ERROR`.
- Set `serverVersion` when the adapter should identify as a particular MySQL or
  MariaDB version for protocol behavior.

The server tracks schema changes from `COM_INIT_DB` and connection resets.
`onConnect`, `onResetConnection`, and `onClose` let the application coordinate
its own session state. `onError` receives protocol or callback errors and the
session context when it is available. The server treats a client disconnect as a normal close.

Rows are sent in blocks of up to 64 KiB. Rows of an async iterable that delivers
them slowly leave at once.

## Optional protocol features

Set `listFields` to return table column metadata for the client's `listFields()`
call. Each returned definition can include a `defaultValue`.

Set `onDebug` to handle `COM_DEBUG` with application-controlled diagnostics.

Set `allowLocalInfile: true` to advertise LOCAL INFILE support. During query
execution, call `execution.requestLocalInfile(filename, onChunk)` to receive
the requested file as byte chunks. The client chooses the available source
through its `localInfile` callback.

Unknown commands and commands lacking a handler return an error while keeping the
client connected.

Set `replicateBinlog` to provide raw binary log events to replication clients.
Each event includes its 19-byte common header and any event checksum. The
adapter adds the network stream's leading OK byte. See the
[replication guide](replication.md) for event details.
