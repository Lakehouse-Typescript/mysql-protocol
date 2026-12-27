import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { createMySqlProtocolServer, decodeRowArrays, MySqlColumnFlag, MySqlColumnType, MySqlError, MySqlProtocolClient, MySqlProtocolPool } from '../dist/index.js';
import { value, withClient, withServer } from '../testing/helpers.mjs';

const typed = {
  columns: [
    { name: 'id', type: MySqlColumnType.LongLong },
    { name: 'count', type: MySqlColumnType.Long },
    { name: 'price', type: MySqlColumnType.NewDecimal, decimals: 2 },
    { name: 'doc', type: MySqlColumnType.Json },
    { name: 'bytes', type: MySqlColumnType.Blob, characterSet: 63, flags: MySqlColumnFlag.Binary },
    { name: '__proto__', type: MySqlColumnType.VarString },
  ],
  rows: [[9007199254740993n, 3, '1.50', '{"a":1}', Buffer.from([0, 255]), 'x'], [1n, null, null, null, null, null]],
};
const numbers = (count, pause = 0) => ({
  columns: [{ name: 'n', type: MySqlColumnType.Long }],
  rows: (async function* rows() {
    for (let n = 0; n < count; n += 1) {
      if (pause > 0) await sleep(pause);
      yield [n];
    }
  })(),
});

test('queryRows returns objects with JavaScript values, for text and prepared queries', () =>
  withServer({ execute: () => typed }, (connection) => withClient(connection, async (client) => {
    for (const parameters of [undefined, [1]]) {
      const [first, second] = await client.queryRows('SELECT ?', parameters);
      assert.deepEqual(Object.entries(first), [
        ['id', 9007199254740993n], ['count', 3], ['price', '1.50'], ['doc', { a: 1 }], ['bytes', Buffer.from([0, 255])], ['__proto__', 'x'],
      ]);
      assert.deepEqual(Object.values(second), [1n, null, null, null, null, null]);
    }
  })));

test('queryRows refuses two columns of one name', () =>
  withServer({ execute: () => ({ columns: [{ name: 'a', type: MySqlColumnType.Long }, { name: 'a', type: MySqlColumnType.Long }], rows: [[1, 2]] }) }, (connection) =>
    withClient(connection, (client) => assert.rejects(client.queryRows('SELECT 1 a, 2 a'), { code: 'ER_DUP_FIELDNAME' }))));

test('typed arrays preserve positions and per-column conversions for repeated names', () =>
  withServer({ execute: () => ({ ...typed, columns: typed.columns.map((column) => ({ ...column, name: 'v' })) }) }, async (connection) => {
    const expected = [[9007199254740993n, 3, '1.50', { a: 1 }, Buffer.from([0, 255]), 'x'], [1n, null, null, null, null, null]];
    await withClient(connection, async (client) => {
      assert.deepEqual(await client.queryArrays('SELECT 1'), expected);
      assert.deepEqual(await client.queryArrays('SELECT ?', [1]), expected);
      const statement = await client.prepare('SELECT ?');
      try {
        assert.deepEqual(await statement.executeArrays([1]), expected);
      } finally {
        await statement.close();
      }
      const [raw] = await client.query('SELECT 1');
      assert.equal(decodeRowArrays(raw, { [MySqlColumnType.NewDecimal]: Number })[0][2], 1.5);
      assert.equal(raw.rows[0][2], '1.50');
      assert.throws(() => decodeRowArrays({ ...raw, metadataAvailable: false }), MySqlError);
    });
    const pool = new MySqlProtocolPool(connection);
    try {
      const signal = AbortSignal.abort(new Error('cancelled before checkout'));
      await assert.rejects(pool.withConnection(() => assert.fail('unexpected lease'), { signal }), signal.reason);
      await assert.rejects(pool.queryArrays('SELECT 1', { signal }), signal.reason);
      assert.equal(pool.totalCount, 0);
      assert.deepEqual(await pool.queryArrays('SELECT 1'), expected);
    } finally {
      await pool.end();
    }
  }));

test('leaving a row loop early stops the query and keeps the connection', async () => {
  let stopped = false;
  await withServer({
    execute: ({ input, signal }) => {
      signal.addEventListener('abort', () => { stopped = true; });
      return input.sql === 'numbers' ? numbers(1000, 2) : value('ok');
    },
  }, (connection) => withClient(connection, async (client) => {
    const { connectionId } = client;
    const seen = [];
    for await (const { n } of client.queryStream('numbers')) {
      seen.push(n);
      if (n === 3) break;
    }
    assert.deepEqual(seen, [0, 1, 2, 3]);
    assert.deepEqual(await client.queryRows('SELECT 1'), [{ value: 'ok' }]);
    assert.equal(stopped, true);
    assert.equal(client.connectionId, connectionId);
  }));
});

test('an aborted query rejects with the reason and keeps the connection', () =>
  withServer({ execute: ({ input }) => input.sql === 'numbers' ? numbers(1000, 2) : value('ok') }, (connection) => withClient(connection, async (client) => {
    const controller = new AbortController();
    const reason = new Error('No longer needed');
    setTimeout(() => controller.abort(reason), 30);
    await assert.rejects(client.query('numbers', { signal: controller.signal }), reason);
    assert.deepEqual((await client.query('SELECT 1'))[0].rows, [['ok']]);
  })));

test('one user cannot stop the query of another', () =>
  withServer({ execute: ({ input }) => input.sql === 'numbers' ? numbers(30, 5) : value('passed to execute') }, (connection) =>
    withClient(connection, (client) => withClient({ ...connection, user: 'other' }, async (other) => {
      const query = client.query('numbers');
      assert.deepEqual((await other.query(`KILL QUERY ${client.connectionId}`))[0].rows, [['passed to execute']]);
      assert.equal((await query)[0].rows.length, 30);
    }))));

test('client, pool and server close at the end of their scope', async () => {
  const server = createMySqlProtocolServer({ port: 0, authentication: { mode: 'trust' }, execute: () => value('ok') });
  const { port } = await server.listen();
  const connection = { host: '127.0.0.1', port, user: 'test' };
  const client = await MySqlProtocolClient.connect(connection);
  const pool = new MySqlProtocolPool(connection);
  await pool.query('SELECT 1');
  for (const resource of [client, pool, server]) await resource[Symbol.asyncDispose]();
  assert.equal(client.isConnected, false);
  assert.equal(pool.totalCount, 0);
  assert.equal(server.address(), null);
});

test('errors have the name and the number that MySQL gives them', () => {
  assert.deepEqual({ ...new MySqlError('a', { code: 'ER_DUP_ENTRY' }) }, { name: 'MySqlError', code: 'ER_DUP_ENTRY', errno: 1062, sqlState: '23000', fatal: false });
  assert.equal(new MySqlError('a', { code: 1062 }).code, 'ER_DUP_ENTRY');
  assert.equal(new MySqlError('a', { errno: 65000 }).errno, 65000);
});
