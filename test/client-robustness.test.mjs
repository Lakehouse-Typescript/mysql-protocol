import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { MySqlColumnType, MySqlProtocolClient, MySqlProtocolPool, encodeErrorPacket, MySqlError } from '../dist/index.js';
import { packageVersion } from '../dist/version.js';
import { value, withClient, withServer, withTcpServer } from '../testing/helpers.mjs';

test('the version sent to servers is the version of the package', () => {
  assert.equal(packageVersion, JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')).version);
});

test('a refusal before the greeting keeps its code', () =>
  withTcpServer((socket) => {
    const packet = encodeErrorPacket(new MySqlError('Too many connections', { code: 'ER_CON_COUNT_ERROR' }), 0);
    socket.end(Buffer.concat([Buffer.from([packet.length, 0, 0, 0]), packet]));
  }, (connection) => assert.rejects(MySqlProtocolClient.connect(connection), { code: 'ER_CON_COUNT_ERROR', errno: 1040, message: 'Too many connections' })));

test('a server that does not answer runs into the connection timeout', () =>
  withTcpServer(() => undefined, (connection) =>
    assert.rejects(MySqlProtocolClient.connect({ ...connection, connectionTimeoutMs: 50 }), { name: 'MySqlError', code: 'CR_CONN_HOST_ERROR', fatal: true })));

test('a lost connection is reported as MySQL clients name it', async () => {
  let stop;
  const untilDisconnected = ({ signal }) => new Promise((resolve) => {
    signal.addEventListener('abort', () => resolve(value('late')));
    stop();
  });
  await withServer({ execute: untilDisconnected }, async (connection, server) => {
    const client = await MySqlProtocolClient.connect(connection);
    const running = new Promise((resolve) => { stop = resolve; });
    const query = client.query('SELECT 1');
    const failure = assert.rejects(query, { name: 'MySqlError', code: 'CR_SERVER_LOST', errno: 2013, fatal: true });
    await running;
    for (const socket of server.sockets) socket.destroy();
    await failure;
    assert.equal(client.isConnected, false);
  });
});

test('a value that is not valid text fails its query and keeps the connection', () =>
  withServer({
    execute: ({ input }) => input.sql === 'bad'
      ? { columns: [{ name: 'word', type: MySqlColumnType.VarString }], rows: [['a'], [Buffer.from([0xff])], ['b']] }
      : value('ok'),
  }, (connection) => withClient(connection, async (client) => {
    await assert.rejects(client.query('bad'), { code: 'ER_CANNOT_CONVERT_STRING', fatal: false, message: /Column "word"/ });
    assert.deepEqual((await client.query('good'))[0].rows, [['ok']]);
  })));

test('values larger than 16 MiB work with the default limits', () =>
  withServer({ execute: ({ input }) => value(input.parameters[0], MySqlColumnType.LongBlob) }, (connection) =>
    withClient({ ...connection, decodeValuesAs: 'buffer' }, async (client) => {
      const bytes = Buffer.alloc(20 * 1024 * 1024, 'abc');
      const [result] = await client.query('SELECT ?', [bytes]);
      assert.ok(bytes.equals(result.rows[0][0]));
    })));

test('a statement above maxMessageBytes fails before anything is sent', () =>
  withServer({}, (connection) => withClient({ ...connection, maxMessageBytes: 1024 }, async (client) => {
    await assert.rejects(client.query(`SELECT '${'x'.repeat(2000)}'`), { code: 'ER_NET_PACKET_TOO_LARGE', fatal: false });
    await client.ping();
  })));

test('query() with parameters prepares a statement once, and again when the session changed', async () => {
  const prepared = [];
  await withServer({
    describe: ({ sql }) => { prepared.push(sql); return {}; },
    execute: ({ input }) => value(input.parameters[0] ?? 'ok'),
  }, async (connection) => {
    await withClient({ ...connection, statementCacheSize: 2 }, async (client) => {
      const run = async (sql, parameter) => assert.deepEqual((await client.query(sql, [parameter]))[0].rows, [[parameter]]);
      await run('SELECT ?', 'a');
      await run('SELECT ?', 'b');
      assert.deepEqual(prepared, ['SELECT ?']);

      await run('SELECT ? AS second', 'c');
      await run('SELECT ? AS third', 'd');
      await run('SELECT ?', 'e');
      assert.equal(prepared.length, 4, 'the least recently used statement was removed');

      for (const change of [() => client.query("SET sql_mode = ''"), () => client.query('/* a */ use other'), () => client.selectDatabase('other'), () => client.resetConnection()]) {
        prepared.length = 0;
        await run('SELECT ?', 'f');
        await change();
        await run('SELECT ?', 'g');
        assert.equal(prepared.at(-1), 'SELECT ?');
        assert.ok(prepared.length >= 1);
      }
    });
    prepared.length = 0;
    await withClient({ ...connection, statementCacheSize: 0 }, async (client) => {
      await client.query('SELECT ?', ['a']);
      await client.query('SELECT ?', ['a']);
      assert.equal(prepared.length, 2);
    });
  });
});

test('a pool keeps a connection after a failed operation, and closes one that is still busy', () =>
  withServer({ execute: ({ input }) => { if (input.sql === 'bad') throw new MySqlError('Bad', { code: 'ER_PARSE_ERROR' }); return input.sql === 'slow' ? new Promise((resolve) => setTimeout(resolve, 200, value('ok'))) : value('ok'); } }, async (connection) => {
    const pool = new MySqlProtocolPool({ ...connection, max: 1 });
    try {
      const idOf = () => pool.withConnection((leased) => leased.connectionId);
      const first = await idOf();
      await assert.rejects(pool.withConnection((leased) => leased.query('bad')), { code: 'ER_PARSE_ERROR' });
      assert.equal(await idOf(), first);
      await assert.rejects(pool.withConnection((leased) => {
        leased.query('slow').catch(() => undefined);
        throw new Error('Gave up');
      }), { message: 'Gave up' });
      assert.notEqual(await idOf(), first);
    } finally {
      await pool.end();
    }
  }));

test('a pool without a database reuses connections until one selects a database', () =>
  withServer({}, async (connection) => {
    const pool = new MySqlProtocolPool({ ...connection, max: 1 });
    try {
      const idOf = (use = () => undefined) => pool.withConnection(async (leased) => { await use(leased); return leased.connectionId; });
      const first = await idOf();
      assert.equal(await idOf(), first);
      assert.equal(await idOf((leased) => leased.selectDatabase('other')), first);
      assert.notEqual(await idOf(), first);
    } finally {
      await pool.end();
    }
  }));

test('executeMany prepares once, preserves order and resets between batches even after errors', async () => {
  const prepared = [];
  const executed = [];
  await withServer({
    describe: ({ sql }) => { prepared.push(sql); return {}; },
    execute: ({ input }) => {
      if (input.sql !== 'SELECT ?') return value('ok');
      const [parameter] = input.parameters;
      executed.push(parameter);
      if (parameter === 'bad') throw new MySqlError('Bad', { code: 'ER_PARSE_ERROR' });
      return value(parameter);
    },
  }, async (connection) => {
    const pool = new MySqlProtocolPool({ ...connection, max: 1 });
    try {
      const sql = 'SELECT ?';
      assert.deepEqual(await pool.executeMany(sql, []), []);
      await assert.rejects(pool.executeMany(sql, [['a']], { signal: AbortSignal.abort() }), { name: 'AbortError' });
      assert.deepEqual(prepared, []);
      const results = await pool.executeMany(sql, [['a'], ['b'], ['a']]);
      assert.deepEqual(results.map(([result]) => result.rows), [[['a']], [['b']], [['a']]]);
      assert.deepEqual(prepared, [sql]);
      await assert.rejects(pool.executeMany(sql, [['skip'], []]), RangeError);
      await assert.rejects(pool.executeMany(sql, [['first'], ['bad'], ['last']]), { code: 'ER_PARSE_ERROR' });
      assert.deepEqual((await pool.query(sql, ['after']))[0].rows, [['after']]);
      assert.deepEqual(prepared, [sql, sql, sql, sql]);
      assert.deepEqual(executed, ['a', 'b', 'a', 'first', 'bad', 'after']);
    } finally {
      await pool.end();
    }
  });
});
