import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { test } from 'node:test';
import { MySqlProtocolClient, MySqlProtocolPool } from '../dist/index.js';

const database = process.env.MYSQL_PROTOCOL_TEST_DATABASE;
const host = process.env.MYSQL_PROTOCOL_TEST_HOST;
const socketPath = process.env.MYSQL_PROTOCOL_TEST_SOCKET;
const enabled = database !== undefined && (host !== undefined || socketPath !== undefined);

function options(extra = {}) {
  return {
    user: process.env.MYSQL_PROTOCOL_TEST_USER ?? 'root',
    password: process.env.MYSQL_PROTOCOL_TEST_PASSWORD ?? '',
    database,
    ...(host === undefined ? {} : { host }),
    ...(socketPath === undefined ? {} : { socketPath }),
    ...(process.env.MYSQL_PROTOCOL_TEST_PORT === undefined
      ? {} : { port: Number(process.env.MYSQL_PROTOCOL_TEST_PORT) }),
    ...(process.env.MYSQL_PROTOCOL_TEST_SSL === '1' ? { ssl: true } : {}),
    ...(process.env.MYSQL_PROTOCOL_TEST_ALLOW_PUBLIC_KEY_RETRIEVAL === '1'
      ? { allowPublicKeyRetrieval: true } : {}),
    ...extra,
  };
}

test('real server: text and prepared results agree on column formatting', { skip: !enabled }, async () => {
  const client = await MySqlProtocolClient.connect(options());
  try {
    await client.query(
      'CREATE TEMPORARY TABLE protocol_format_check (' +
      'n INT(6) UNSIGNED ZEROFILL, f FLOAT, fixed_f FLOAT(16,4), ' +
      'fixed_d DOUBLE(16,6), y YEAR, dt DATETIME(3), tm TIME(4), raw_data VARBINARY(8))',
    );
    await client.query(
      'INSERT INTO protocol_format_check VALUES (?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?)',
      [12, '1.2345678', '0.1', '12.25', 2024, '2024-02-29 00:00:00',
        '00:00:00', Buffer.from([0, 255]),
       0, '0.1', '1.2346', '0.125', 0, '2024-02-29 12:34:56.120',
        '-27:04:05.1200', null],
    );
    const [text] = await client.query('SELECT * FROM protocol_format_check ORDER BY n');
    const statement = await client.prepare('SELECT * FROM protocol_format_check ORDER BY n');
    try {
      const [prepared] = await statement.execute();
      assert.deepEqual(prepared.rows, text.rows);
      const streamed = [];
      await statement.executeStream(({ row }) => { streamed.push(row); }, { fetchSize: 1 });
      assert.deepEqual(streamed, text.rows);
    } finally {
      await statement.close();
    }
    await client.ping();
  } finally {
    await client.close();
  }
});

test('real server: compressed queries and session reset', { skip: !enabled }, async () => {
  for (const compression of ['zlib', 'auto']) {
    const client = await MySqlProtocolClient.connect(options({ compression, multiStatements: true }));
    try {
      const results = await client.query('SELECT 1; SELECT 2');
      assert.deepEqual(results.map((result) => result.rows), [[['1']], [['2']]]);
      await client.setCharacterSet(8);
      const [latin] = await client.query("SELECT 'café'");
      assert.deepEqual(latin.rows, [['café']]);
      await client.resetConnection();
      const [after] = await client.query('SELECT @@character_set_client');
      assert.deepEqual(after.rows, [['utf8mb4']]);
    } finally {
      await client.close();
    }
  }
});

test('real server: pooled sessions reset state and retain the connection', { skip: !enabled }, async () => {
  const pool = new MySqlProtocolPool(options({ max: 1 }));
  try {
    const connectionId = await pool.withConnection(async (connection) => {
      await connection.query('SET @protocol_test_value = 42');
      await connection.setCharacterSet(8);
      await connection.prepare('SELECT 1');
      return connection.connectionId;
    });
    await pool.withConnection(async (connection) => {
      assert.equal(connection.connectionId, connectionId);
      const [result] = await connection.query('SELECT @protocol_test_value, @@character_set_client, DATABASE()');
      assert.deepEqual(result.rows, [[null, 'utf8mb4', database]]);
      const rows = [];
      await connection.queryStream('SELECT 1 UNION ALL SELECT 2', ({ row }) => { rows.push(row); });
      assert.deepEqual(rows, [['1'], ['2']]);
      await assert.rejects(connection.query('SELECT FROM'), { name: 'MySqlError' });
      await connection.ping();
    });
  } finally {
    await pool.end();
  }
});

test('real server: decode a binlog row event', {
  skip: !enabled || process.env.MYSQL_PROTOCOL_TEST_REPLICATION !== '1',
  timeout: 30_000,
}, async () => {
  const writer = await MySqlProtocolClient.connect(options());
  let reader;
  const table = 'protocol_binlog_' + randomBytes(8).toString('hex');
  let created = false;
  try {
    reader = await MySqlProtocolClient.connect(options());
    const version = writer.serverVersion ?? '';
    const [major, minor] = version.split('.').map(Number);
    const statusCommand = !/mariadb/i.test(version) && (major > 8 || (major === 8 && minor >= 4))
      ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
    const [status] = await writer.query(statusCommand);
    const [fileName, position] = status.rows[0];
    await writer.query(`CREATE TABLE \`${table}\` (id INT PRIMARY KEY)`);
    created = true;
    await writer.query(`INSERT INTO \`${table}\` VALUES (1)`);
    const stream = await reader.startBinlogReplication({
      serverId: 900000 + randomBytes(2).readUInt16LE(), fileName, position: Number(position), nonBlocking: true,
    });
    let found = false;
    for await (const event of stream) {
      if (event.rows?.tableMap?.table === table) {
        found = true;
        break;
      }
    }
    assert.ok(found, 'Expected a row event for the test table');
  } finally {
    await reader?.close();
    try {
      if (created) await writer.query(`DROP TABLE \`${table}\``);
    } finally {
      await writer.close();
    }
  }
});
