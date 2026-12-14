# Building a protocol server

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

## Return query results

The `execute` callback receives a `MySqlQueryExecution`:

- `input` contains the SQL, whether it arrived as text or a prepared statement,
  positional parameters, and negotiated query attributes.
- `context` contains the authenticated user, selected database, character set,
  connection attributes, connection ID, TLS state, and server status flags.
- `signal` is aborted when the client cancels or closes the operation.
- `foundRowsRequested` and `multiStatementsEnabled` report negotiated session
  behavior.

Return column definitions and rows for a result set. Rows can be an array or an
async iterable. For an update, return values such as `affectedRows`, `insertId`,
`warningCount`, `statusFlags`, and `info` as needed. The callback can return an
array of result sets when the client and server negotiate multi-statement
support.

Use `describe` to provide parameter and result metadata for prepared
statements. It can return `parameterTypes` and `columns`; the server uses
`VAR_STRING` for result columns whose type is omitted. A custom `describe`
callback is useful when parameter counts depend on session `sql_mode`.

String result values follow each column's `characterSet` metadata, which
defaults to the active session collation. `Buffer` values preserve their
bytes. JavaScript `Date` values use UTC fields and MySQL `DATE`/`DATETIME` years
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
- Set `serverVersion` when the adapter should identify as a particular MySQL or
  MariaDB version for protocol behavior.

The server tracks schema changes from `COM_INIT_DB` and connection resets.
`onConnect`, `onResetConnection`, and `onClose` let the application coordinate
its own session state. `onError` receives protocol or callback errors and the
session context when it is available.

## Optional protocol features

Set `listFields` to return table column metadata for the client's `listFields()`
call. Each returned definition can include a `defaultValue`.

Set `onDebug` to handle `COM_DEBUG` with application-controlled diagnostics.

Set `allowLocalInfile: true` to advertise LOCAL INFILE support. During query
execution, call `execution.requestLocalInfile(filename, onChunk)` to receive
the requested file as byte chunks. The client chooses the available source
through its `localInfile` callback.

Set `replicateBinlog` to provide raw binary log events to replication clients.
Each event includes its 19-byte common header and any event checksum. The
adapter adds the network stream's leading OK byte. See the
[replication guide](replication.md) for event details.
