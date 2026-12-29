import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { test } from 'node:test';
import { decodeBinlogRows, MySqlProtocolClient, MySqlProtocolPool } from '../dist/index.js';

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
      'fixed_d DOUBLE(32,6), y YEAR, dt DATETIME(3), tm TIME(4), raw_data VARBINARY(8))',
    );
    await client.query(
      'INSERT INTO protocol_format_check VALUES (?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?)',
      [12, '1.2345678', '0.1', '12.25', 2024, '2024-02-29 00:00:00',
        '00:00:00', Buffer.from([0, 255]),
       0, '0.1', '1.2346', '0.125', 0, '2024-02-29 12:34:56.120',
        '-27:04:05.1200', null,
       1, '35008.25', '35008.78125', '51086888741.70184', null, null, null, null],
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

const withTable = async (columns, use) => {
  const client = await MySqlProtocolClient.connect(options());
  const table = 'protocol_test_' + randomBytes(8).toString('hex');
  try {
    await client.query(`CREATE TABLE \`${table}\` (${columns})`);
    return await use(client, table);
  } finally {
    // With the name of the database, because the test may have selected another one.
    await client.query(`DROP TABLE IF EXISTS \`${database}\`.\`${table}\``);
    await client.close();
  }
};

test('real server: prepared statements follow a change of the table and of the default database', { skip: !enabled, timeout: 30_000 }, () =>
  withTable('id INT', async (client, table) => {
    const read = () => client.queryRows(`SELECT * FROM \`${table}\` WHERE id >= ?`, [0]);
    await client.query(`INSERT INTO \`${table}\` VALUES (?)`, [1]);
    assert.deepEqual(await read(), [{ id: 1 }]);
    await client.query(`ALTER TABLE \`${table}\` ADD word VARCHAR(10) DEFAULT 'new'`);
    assert.deepEqual(await read(), [{ id: 1, word: 'new' }]);
    const current = async () => (await client.queryRows('SELECT DATABASE() AS name, ? AS number', [1]))[0].name;
    assert.equal(await current(), database);
    await client.query('USE information_schema');
    assert.equal(client.database, 'information_schema');
    assert.equal(await current(), 'information_schema');
  }));

test('real server: the client follows character sets that a statement sets', { skip: !enabled, timeout: 30_000 }, async () => {
  const client = await MySqlProtocolClient.connect(options());
  try {
    for (const statement of ['SET NAMES latin1', 'SET NAMES utf8mb4', 'SET character_set_results = latin1', 'SET character_set_client = latin1', "SET NAMES 'utf8mb4'"]) {
      await client.query(statement);
      assert.deepEqual(await client.queryRows("SELECT 'é€' AS `é`"), [{ é: 'é€' }], statement);
    }
  } finally {
    await client.close();
  }
});

test('real server: JSON has the character set of the session', { skip: !enabled, timeout: 30_000 }, () =>
  withTable('doc JSON', async (client, table) => {
    await client.query(`INSERT INTO \`${table}\` VALUES ('{"a": "é€"}')`);
    for (const statement of ['SET NAMES latin1', 'SET NAMES utf8mb4', 'SET character_set_results = latin1', 'SET character_set_results = NULL']) {
      await client.query(statement);
      for (const parameters of [[], [1]]) {
        const sql = `SELECT doc, JSON_ARRAY(doc) AS list FROM \`${table}\`${parameters.length === 0 ? '' : ' WHERE 1 = ?'}`;
        assert.deepEqual(await client.queryRows(sql, parameters), [{ doc: { a: 'é€' }, list: [{ a: 'é€' }] }], statement);
      }
    }
  }));

test('real server: a pool restores its database also when the server does not report USE', { skip: !enabled, timeout: 30_000 }, async () => {
  const pool = new MySqlProtocolPool({ ...options(), max: 1 });
  try {
    await pool.withConnection(async (connection) => {
      await connection.query('SET SESSION session_track_schema = OFF');
      await connection.query('USE information_schema');
    });
    assert.deepEqual(await pool.queryRows('SELECT DATABASE() AS name'), [{ name: database }]);
  } finally {
    await pool.end();
  }
});

test('real server: errors and lost connections have the names that MySQL uses', { skip: !enabled, timeout: 30_000 }, async () => {
  const client = await MySqlProtocolClient.connect(options());
  const other = await MySqlProtocolClient.connect(options());
  try {
    await assert.rejects(client.query('SELECT * FROM missing_table'), { code: 'ER_NO_SUCH_TABLE', errno: 1146, sqlState: '42S02', fatal: false });
    const waiting = client.query('SELECT SLEEP(20)');
    const lost = assert.rejects(waiting, { code: 'CR_SERVER_LOST', errno: 2013, fatal: true });
    await other.query(`KILL ${client.connectionId}`);
    await lost;
  } finally {
    client.destroy();
    await other.close();
  }
});

test('real server: an aborted query stops on the server and keeps the connection', { skip: !enabled, timeout: 30_000 }, async () => {
  const client = await MySqlProtocolClient.connect(options());
  try {
    const started = performance.now();
    await assert.rejects(client.query('SELECT SLEEP(20)', { signal: AbortSignal.timeout(100) }), { name: 'TimeoutError' });
    assert.deepEqual(await client.queryRows('SELECT 1 AS one'), [{ one: 1n }]);
    assert.ok(performance.now() - started < 10_000);
  } finally {
    await client.close();
  }
});

test('real server: decoded row events equal the rows of a query', {
  skip: !enabled || process.env.MYSQL_PROTOCOL_TEST_REPLICATION !== '1',
  timeout: 30_000,
}, () => withTable(`id BIGINT UNSIGNED PRIMARY KEY, y YEAR, small SMALLINT, price DECIMAL(30,10), ratio DOUBLE, single FLOAT, day DATE,
    elapsed TIME(3), seen DATETIME(6), code CHAR(4), hash BINARY(4), name VARCHAR(300) CHARACTER SET utf8mb4, latin VARCHAR(20) CHARACTER SET latin1,
    body TEXT CHARACTER SET utf8mb4, raw BLOB, kind ENUM('new','old'), tags SET('x','y','z'), bits BIT(9), doc JSON`, async (client, table) => {
  const version = client.serverVersion ?? '';
  const [major, minor] = version.split('.').map(Number);
  const [[fileName, position]] = (await client.query(major > 8 || (major === 8 && minor >= 4) ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS'))[0].rows;
  await client.query(`INSERT INTO \`${table}\` VALUES
    (18446744073709551615, 2026, -5, -12345678901234567890.0123456789, 0.1, -1.5, '2024-02-29', '-01:02:03.004', '1969-12-31 23:59:59.000001', 'ab', x'ff00',
      'é漢😀', 'é€', REPEAT('é', 20000), x'00ff', 'old', 'x,z', b'100000001', '{"a":[1,-2.5,"漢",null,true,{}],"big":9007199254740991}'),
    (1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`);
  const rows = await client.queryRows(`SELECT * FROM \`${table}\` ORDER BY id DESC`);
  const describeTable = () => Object.keys(rows[0]).map((name) => ({ name, ...({ kind: { labels: ['new', 'old'] }, tags: { labels: ['x', 'y', 'z'] } })[name] }));
  const reader = await MySqlProtocolClient.connect(options());
  const stream = await reader.startBinlogReplication({ serverId: 900_000 + randomBytes(2).readUInt16LE(), fileName, position: Number(position), nonBlocking: true });
  const inserted = [];
  for await (const event of stream) {
    if (event.rows?.tableMap?.table !== table) continue;
    inserted.push(...decodeBinlogRows(event, { describeTable }));
    if (inserted.length === 2) break;
  }
  assert.deepEqual(inserted.map(({ type, after }) => ({ type, after })), [1, 0].map((index) => ({ type: 'insert', after: rows.sort((a, b) => a.id < b.id ? -1 : 1)[index] })));
}));

test('real server: queued inserts keep every submitted date and binary field', { skip: !enabled }, async () => {
  const client = await MySqlProtocolClient.connect(options());
  try {
    await client.query('CREATE TEMPORARY TABLE queued_rows (n INT, d DATETIME(3), raw_data BINARY(4))');
    const insert = await client.prepare('INSERT INTO queued_rows VALUES (?, ?, ?)');
    const row = [0, new Date(0), Buffer.alloc(4)];
    const writes = [];
    const expected = [];
    for (let i = 0; i < 12; i++) {
      row[0] = i;
      row[1].setTime(Date.UTC(2024, 1, 29, 12, 0, 0, i));
      row[2].writeUInt32BE(i);
      expected.push([i, row[1].toISOString().replace('T', ' ').slice(0, -1), Buffer.from(row[2])]);
      writes.push(insert.execute(row));
    }
    await Promise.all(writes);
    await insert.close();
    assert.deepEqual(await client.queryArrays('SELECT * FROM queued_rows ORDER BY n'), expected);
  } finally {
    await client.close();
  }
});
