# Changelog

## Unreleased

### Breaking changes

- `MySqlError.code` is MySQL's name for the error, such as `ER_DUP_ENTRY`. The
  number that used to be there is now in `errno`.
- Versions up to 0.1.1 compute the `caching_sha2_password` response wrongly. A server
  from this version refuses such clients. A client from this version needs TLS or
  the public key to log in to such a server. Update both sides together, or use
  `mysql_native_password` meanwhile.
- `pool.withConnection()` returns the connection to the pool when its callback
  throws, instead of closing it. The reset still rolls back an open transaction.
- `maxPacketBytes` defaults to `maxMessageBytes` (64 MiB) instead of 16 MiB.

### Fixed

- Server: a client that reset its connection at the wrong moment ended the whole
  process with an uncaught `ECONNRESET`.
- `caching_sha2_password`: the response was hashed once too often. The fast login of
  MySQL 8 never worked, so every plain connection needed the server's public key,
  even when the server had already cached the password.
- Server: an empty password with `caching_sha2_password` and an OK packet with
  `info` no longer break the `mysql` command and PHP.
- Server: a wrong password is refused at once with the error of MySQL, also over a
  plain connection. An unknown user gets the same answer.
- Server: unknown commands no longer close the connection, `COM_REGISTER_SLAVE` is
  answered, and data that is not the MySQL protocol reaches `onError`.
- Client: values larger than 16 MiB work with the default limits.
- Client: `SET character_set_results` and similar statements no longer break the
  connection when the next result has other characters than ASCII.
- `latin1` text with characters such as `€` or curly quotes was read and written
  wrongly on Node.js 22 and early versions of 24, whose Windows-1252 decoder is
  faulty.
- Client: JSON columns are read in the character set of the session, as MySQL sends
  them, instead of always as UTF-8.
- Client: an aborted `prepare()` closes its statement on the server.
- Server: `KILL QUERY` also stops a statement that is read through a cursor.
- Client: a value with invalid bytes fails its query instead of the connection.
- Client: a lost connection rejects with `CR_SERVER_LOST`, a timeout with
  `CR_CONN_HOST_ERROR`, and "Too many connections" keeps its code.
- `FLOAT` and `DOUBLE` columns without a fixed scale keep their digits, and numbers
  from 2^64 on can be sent as parameters.

### Added

- `queryRows()`, `executeRows()`, and `decodeRows()` return rows as typed objects,
  and `queryStream()` works with `for await`.
- `decodeBinlogRows()` returns the values of binary log row events.
- `signal` cancels a call with `KILL QUERY` and keeps the connection.
- `await using` for clients, pools, leases, statements, servers, and streams.
- `query()` with parameters reuses its prepared statement; see `statementCacheSize`.
- `client.database`, `connection.isBusy`, and the server options
  `connectionTimeoutMs` (10 seconds) and `maxConnections`.
- The `ascii` character set.

### Faster

- Reading results, sending rows, long statements, and repeated queries with
  parameters take much less processor time.
- `createMySqlProtocolServer()` no longer blocks the process for up to a second to
  create an RSA key. The server creates it when a client first needs it, which is
  only for `sha256_password` without TLS.
- A pool resets a connection in one round trip instead of up to three, and reuses
  connections that have no default database.

## 0.1.1

- Match prepared-result formatting to MySQL metadata, including numeric
  zero-fill, decimal precision, and temporal fractional precision.
- Keep compressed packet sequences aligned when compressed frames and MySQL
  packet boundaries differ.
