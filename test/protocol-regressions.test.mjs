import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  MySqlBinlogDecoder,
  MySqlColumnType,
  MySqlProtocolClient,
  MySqlProtocolPool,
  createMySqlProtocolServer,
} from '../dist/index.js';
import { formatGtidSet } from '../dist/replication/gtid.js';
import { PacketChannel } from '../dist/protocol/packet.js';
import {
  decodeHandshake,
  encodeHandshake,
  MySqlCapability,
} from '../dist/protocol/index.js';

function createServer(overrides = {}) {
  return createMySqlProtocolServer({
    host: '127.0.0.1',
    port: 0,
    authentication: { mode: 'trust' },
    execute: ({ input }) => {
      if (input.sql.trimStart().toLowerCase().startsWith('select')) {
        return {
          columns: [
            { name: 'first', type: MySqlColumnType.Long },
            { name: 'second', type: MySqlColumnType.Long },
          ],
          rows: [[1, 2]],
        };
      }
      return { affectedRows: 0 };
    },
    ...overrides,
  });
}

async function listen(server) {
  const address = await server.listen();
  assert.ok(address !== null && typeof address !== 'string');
  return address;
}

function makeQueryEvent(statusVariables, query = 'CREATE DATABASE test') {
  const schema = Buffer.from('test\0');
  const queryBytes = Buffer.from(query);
  const postHeader = Buffer.alloc(13);
  postHeader.writeUInt32LE(1, 0);
  postHeader.writeUInt8(schema.length - 1, 8);
  postHeader.writeUInt16LE(statusVariables.length, 11);
  const payload = Buffer.concat([postHeader, statusVariables, schema, queryBytes]);
  const header = Buffer.alloc(19);
  header.writeUInt8(2, 4);
  header.writeUInt32LE(1, 5);
  header.writeUInt32LE(header.length + payload.length, 9);
  header.writeUInt32LE(header.length + payload.length, 13);
  return Buffer.concat([header, payload]);
}

test('client decodes two-column result sets using MySQL metadata header order', async () => {
  const server = createServer();
  const address = await listen(server);
  const writtenPackets = [];
  const originalWritePacket = PacketChannel.prototype.writePacket;
  PacketChannel.prototype.writePacket = function (payload) {
    writtenPackets.push(Buffer.from(payload));
    return originalWritePacket.call(this, payload);
  };

  let client;
  try {
    client = await MySqlProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'test' });
    const [result] = await client.query('SELECT 1, 2');
    assert.deepEqual(result?.columns.map((column) => column.name), ['first', 'second']);
    assert.deepEqual(result?.rows, [['1', '2']]);
    assert.ok(writtenPackets.some((packet) => packet.equals(Buffer.from([2, 1]))));
  } finally {
    PacketChannel.prototype.writePacket = originalWritePacket;
    await client?.close();
    await server.close();
  }
});

test('MariaDB handshake capability extension bytes are accepted', () => {
  const packet = encodeHandshake({
    serverVersion: '10.11.0-MariaDB',
    connectionId: 7,
    authPluginData: Buffer.alloc(20, 0x31),
    capabilities: MySqlCapability.Protocol41 |
      MySqlCapability.SecureConnection |
      MySqlCapability.PluginAuth,
  });
  const versionEnd = packet.indexOf(0, 1) + 1;
  const reservedOffset = versionEnd + 4 + 8 + 1 + 2 + 1 + 2 + 2 + 1;
  packet.fill(0x5a, reservedOffset + 6, reservedOffset + 10);

  const handshake = decodeHandshake(packet);
  assert.equal(handshake.serverVersion, '10.11.0-MariaDB');
  assert.equal(handshake.authPluginData.length, 20);
});

test('QUERY_EVENT parser reads one-byte DDL status values and the database overflow marker', () => {
  const ddlStatus = new MySqlBinlogDecoder().decode(makeQueryEvent(Buffer.from([19, 1, 20, 1])));
  const overflowStatus = new MySqlBinlogDecoder().decode(makeQueryEvent(Buffer.from([12, 254])));

  assert.equal(ddlStatus.query?.query, 'CREATE DATABASE test');
  assert.equal(overflowStatus.query?.query, 'CREATE DATABASE test');
});

test('formatting coalesces intervals across GTID fragments without changing the inputs', () => {
  const sid = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee';
  const intervals = Object.freeze([{ start: 4n, end: 6n }, { start: 1n, end: 3n }]);
  assert.equal(formatGtidSet([
    { sid, intervals },
    { sid, intervals: [{ start: 3n, end: 5n }] },
    { sid, tag: 'other', intervals },
  ]), `${sid}:1-5:other:1-2:4-5`);
  assert.throws(() => formatGtidSet([{ sid, intervals: [{ start: 0n, end: 2n }] }]), RangeError);
});

test('anonymous GTID events allow their zero sequence number', () => {
  const payload = Buffer.alloc(25);
  const header = Buffer.alloc(19);
  header.writeUInt8(34, 4);
  header.writeUInt32LE(1, 5);
  header.writeUInt32LE(header.length + payload.length, 9);
  header.writeUInt32LE(header.length + payload.length, 13);
  const event = new MySqlBinlogDecoder().decode(Buffer.concat([header, payload]));

  assert.equal(event.gtid?.gno, 0n);
});

test('pool releases a lease with an open prepared statement', async () => {
  const server = createServer();
  const address = await listen(server);
  const pool = new MySqlProtocolPool({
    host: '127.0.0.1',
    port: address.port,
    user: 'test',
    database: 'app',
    max: 1,
    acquireTimeoutMs: 500,
  });

  try {
    await pool.withConnection(async (connection) => {
      await connection.prepare('SELECT 1');
    });
    const [result] = await pool.query('SELECT 1');
    assert.deepEqual(result?.rows, [['1', '2']]);
    assert.equal(pool.busyCount, 0);
  } finally {
    await pool.end();
    await server.close();
  }
});

test('replication announces checksum support before requesting the binlog', async () => {
  const sequence = [];
  const server = createServer({
    execute: ({ input }) => {
      sequence.push(input.sql);
      return { affectedRows: 0 };
    },
    replicateBinlog: () => {
      sequence.push('COM_BINLOG_DUMP');
      return [];
    },
  });
  const address = await listen(server);
  let client;

  try {
    client = await MySqlProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'test' });
    const stream = await client.startBinlogReplication({ serverId: 0, fileName: 'binlog.000001', position: 4 });
    for await (const _event of stream) {
      // This test source returns no events.
    }
    assert.deepEqual(sequence, ["SET @source_binlog_checksum = 'ALL'", 'COM_BINLOG_DUMP']);
  } finally {
    await client?.close();
    await server.close();
  }
});
