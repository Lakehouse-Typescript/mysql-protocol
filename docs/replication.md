# Binary log replication

`MySqlProtocolClient` can request binary log events by file position or GTID
set. The returned stream is an async iterator of decoded events.

## Start from a file position

```ts
import { decodeBinlogRows } from 'mysql-protocol/replication';

const stream = await client.startBinlogReplication({
  serverId: 9001,
  fileName: 'mysql-bin.000001',
  position: 4,
});

for await (const event of stream) {
  if (event.query !== undefined) {
    console.log(event.query.schema, event.query.query);
  }

  for (const { type, table, before, after } of decodeBinlogRows(event)) {
    console.log(type, table, before, after);
  }
}
```

`decodeBinlogRows()` needs the names of the columns, which MySQL does not log by
default; see [Read row changes](#read-row-changes).

Choose a `serverId` that is unique among replication clients connected to the
source. Provide the source's current binlog filename and position to resume
from a saved coordinate. `fileName` and `position` can also be combined with
`gtidSet` when the source supports GTID auto-positioning.

## Start from a GTID set

```ts
const stream = await client.startBinlogReplication({
  serverId: 9001,
  gtidSet: '24bc7850-2c16-11e6-a073-0242ac110002:1-12',
});

for await (const event of stream) {
  if (event.gtid !== undefined) {
    console.log(event.gtid.sid, event.gtid.gno);
  }
}
```

Use `parseGtidSet()`, `formatGtidSet()`, `encodeGtidSet()`, and
`decodeGtidSet()` from `mysql-protocol/replication` to work with GTID sets.
Sequence numbers accept decimal, octal (`0` prefix), and hexadecimal (`0x`
prefix) notation.

MySQL 8.3 and later accept tagged GTID entries. MySQL 8.3 supports tags up to
8 characters; MySQL 8.4 and later support tags up to 32 characters. For older
MySQL versions, MariaDB, or an unrecognized server version, the client sends
the untagged entries from the supplied GTID set.

## Read row changes

`decodeBinlogRows(event)` returns the rows that an event inserted, updated, or
deleted. Each change has a `type`, a `schema`, and a `table`, with the row in
`before`, `after`, or both. Rows are objects with the same values as those of
`client.queryRows()`, and `decoders` changes them in the same way. Other events
give an empty array, and a compressed transaction gives the changes of all its
events.

By default, MySQL logs no column names. Either set `binlog_row_metadata = FULL` on
the server, or describe the table yourself:

```ts
const changes = decodeBinlogRows(event, {
  describeTable: (schema, table) => table === 'users'
    ? ['id', 'name', { name: 'role', labels: ['reader', 'editor'] }]
    : undefined,
});
```

List every column in the order of the table's definition. `labels` are the values
of an `ENUM` or `SET` column; without them, such a column gives its number. MySQL
5.7 also does not log which integers are `unsigned` and which `characterSet` a text
column has, so describe these too: text of an unknown character set stays a
`Buffer`.

`TIMESTAMP` values are text in UTC, because the log has no session time zone. With
`binlog_row_image = MINIMAL`, rows contain only the logged columns. For JSON updates, configure MySQL to log complete values
by leaving `PARTIAL_JSON` out of `binlog_row_value_options`.

## Event data

Each event includes its common header, raw bytes, and decoded payload. Depending
on its type, it can include query text, table and column metadata, row-image
bytes, GTID information, transaction IDs, or heartbeat coordinates. A row event
can include the table map needed to interpret its columns.

The client announces checksum support before requesting events. Format
description events configure checksum validation and event header parsing.
Checksum validation defaults to `true`; pass `verifyChecksums: false` when
validation is managed elsewhere. Transaction payload events expose their
compression type, compressed and uncompressed sizes, and decoded embedded
events. Their limits default to 64 MiB per payload and 100,000 events; set
`maxTransactionPayloadBytes` and `maxTransactionPayloadEvents` to choose other
limits.

`stream.fileName` reports the current known binlog file. Rotate and heartbeat
events update the known filename and position.

## End the stream

Call `stream.close()` to end replication and close its connection. Iterating a
stream with `for await` also ends it when the loop exits early. A connection
used for replication is dedicated to that stream while it is active.

Set `nonBlocking: true` to request a terminal response when the source has no
more events. A MySQL source returns an error packet and a MariaDB source
returns EOF. With `serverId: 0`, the stream also ends when the server closes the
connection after sending the available events.

## Serve binlog events

The protocol server accepts a `replicateBinlog` callback. It receives a
request with `mode: 'position'` or `mode: 'gtid'` and returns an iterable or
async iterable of raw event bytes. Each event includes its 19-byte common
header and any event checksum; the server adapter adds the network stream's
leading OK byte.
