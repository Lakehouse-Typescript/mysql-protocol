# Protocol, wire, and authentication utilities

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

Applications can use the high-level client and server APIs without building
packets themselves. The package also exports lower-level codecs for tools,
proxies, protocol adapters, and test fixtures.

## Entry points

| Import path | Main exports |
| --- | --- |
| `mysql-protocol` | Client, prepared statements, pool, server, errors, and public types. |
| `mysql-protocol/protocol` | Packet channel, buffer codecs, capabilities, commands, packet codecs, and character-set helpers. |
| `mysql-protocol/wire` | Packet channel and wire-level types. |
| `mysql-protocol/client` | Client and prepared statements. |
| `mysql-protocol/pool` | Pool and leased connections. |
| `mysql-protocol/server` | Protocol server and server factory. |
| `mysql-protocol/replication` | Binlog decoder, events, streams, and GTID set helpers. |
| `mysql-protocol/auth` | Authentication response, verification, encryption, and decryption helpers. |

## Packet and message codecs

The `protocol` entry point exports `PacketChannel`, `BufferReader`,
`BufferWriter`, packet encoders and decoders, `MySqlCapability`,
`MySqlCommand`, `MySqlColumnType`, and `MySqlServerStatus`.

Character-set helpers include `encodeMySqlString()`, `decodeMySqlString()`,
`getMySqlCharacterEncoding()`, and `isSupportedMySqlCharacterSet()`. These
helpers use the same supported MySQL and MariaDB collations as the client and
server APIs.

## Authentication helpers

The `auth` entry point exports helpers for the supported authentication
plugins:

- `createMySqlNativePasswordResponse()` and
  `verifyMySqlNativePasswordResponse()`
- `createCachingSha2PasswordResponse()` and
  `verifyCachingSha2PasswordResponse()`
- `createSha256PasswordResponse()`
- `encryptCachingSha2Password()` and `encryptSha256Password()`
- `decryptCachingSha2Password()` and `decryptSha256PasswordBytes()`
- `getAuthenticationResponse()` and `verifyAuthenticationResponse()`

`getAuthenticationResponse()` supports the canonical empty-password response
for `sha256_password`. `createSha256PasswordResponse()` returns the
null-terminated password payload for a secure connection.

## Replication codecs

The `replication` entry point exports `MySqlBinlogDecoder`,
`MySqlBinlogReplicationStream`, binlog event types, and GTID set helpers.
`MySqlBinlogDecoder` can be used directly when an application already has raw
event bytes. It supports checksum verification and configurable limits for
decoded transaction payloads.

Read the [replication guide](replication.md) for client streams, event fields,
and server callbacks.
