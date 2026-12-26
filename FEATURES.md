# MySQL Protocol features

[Quick start](README.md#connect-and-run-a-query) · [mysql-protocol](README.md)

## Connect to MySQL

- Run queries through the classic protocol with TLS, compression and multiple authentication plugins.
- Read typed row objects or preserve result sets with positional values.

## Share connections

- Lease a connection from a pool and return it through scoped disposal.
- Reuse the pool after a failed query or an early return.

## Build protocol integrations

- Expose an existing query engine through the MySQL server API.
- Read binary log events for replication and change processing.

[Connect and run a query](README.md#connect-and-run-a-query) · [Reuse a pool after a query error](README.md#reuse-a-pool-after-a-query-error) · [Server API](docs/server.md) · [Replication](docs/replication.md)
