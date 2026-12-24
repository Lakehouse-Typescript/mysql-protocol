import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { MySqlColumnType, MySqlError, MySqlLongData, MySqlProtocolPool } from '../dist/index.js';
import { value, withClient, withServer } from '../testing/helpers.mjs';

/** A server that runs `USE`, and answers everything else with its default database. Like some real ones, it does not report the change. */
const silentDatabases = {
  execute: ({ input, context }) => {
    const selected = /^USE (\w+)/.exec(input.sql)?.[1];
    if (selected === 'missing') throw new MySqlError('Unknown database', { code: 'ER_BAD_DB_ERROR' });
    if (selected === undefined) return value(context.database);
    context.database = selected;
    return {};
  },
};

test('long data of a call that is too large does not reach the next call', () =>
  withServer({ execute: ({ input }) => value(JSON.stringify(input.parameters)) }, (connection) =>
    withClient({ ...connection, maxMessageBytes: 2000 }, async (client) => {
      const sql = 'INSERT INTO t VALUES (?, ?)';
      await assert.rejects(client.query(sql, [new MySqlLongData('stale', 'text'), 'x'.repeat(3000)]), { code: 'ER_NET_PACKET_TOO_LARGE', fatal: false });
      assert.equal((await client.query(sql, ['fresh', 'second']))[0].rows[0][0], '["fresh","second"]');
    })));

test('a database that a server does not report is unknown, until the client selects one', () =>
  withServer(silentDatabases, (connection) => withClient({ ...connection, database: 'first' }, async (client) => {
    assert.equal(client.database, 'first');
    await assert.rejects(client.query('USE missing'), { code: 'ER_BAD_DB_ERROR' });
    assert.equal(client.database, 'first');
    await client.query('USE second');
    assert.equal(client.database, undefined);
    assert.deepEqual((await client.query('SELECT ?', [1]))[0].rows, [['second']]);
    await client.selectDatabase('first');
    assert.equal(client.database, 'first');
    assert.deepEqual((await client.query('SELECT ?', [1]))[0].rows, [['first']]);
  })));

for (const database of ['first', undefined]) {
  test(`a pool ${database === undefined ? 'without' : 'with'} a database never passes on the one a lease selected`, () =>
    withServer(silentDatabases, async (connection) => {
      const pool = new MySqlProtocolPool({ ...connection, max: 1, ...(database === undefined ? {} : { database }) });
      try {
        await pool.query('USE second');
        assert.deepEqual((await pool.query('SELECT DATABASE()'))[0].rows, [[database ?? '']]);
      } finally {
        await pool.end();
      }
    }));
}

test('an end of rows that the client has no room for fails the query, not the server process', async () => {
  const errors = [];
  await withServer({
    execute: ({ input }) => input.sql === 'small' ? value('ok') : { ...value('x'), sessionState: Buffer.concat([Buffer.from([0x01, 201, 200]), Buffer.alloc(200, 0x61)]) },
    onError: (error) => errors.push(error.message),
  }, async (connection) => {
    const message = 'Logical packet exceeds maxWriteMessageBytes';
    await withClient({ ...connection, maxPacketBytes: 120 }, (client) => assert.rejects(client.query('large'), { message }));
    assert.deepEqual(errors, [message]);
    await withClient(connection, async (client) => assert.deepEqual((await client.query('small'))[0].rows, [['ok']]));
  });
});

test('replication that is aborted while it starts leaves the connection usable', async () => {
  const controller = new AbortController();
  await withServer({
    execute: ({ input }) => {
      if (input.sql.startsWith('SET @source')) controller.abort(new Error('Not needed'));
      return value('ok');
    },
    replicateBinlog: () => assert.fail('Replication started'),
  }, (connection) => withClient(connection, async (client) => {
    await assert.rejects(client.startBinlogReplication({ serverId: 1, fileName: 'binlog.1', position: 4, signal: controller.signal }), { message: 'Not needed' });
    assert.deepEqual((await client.query('SELECT 1'))[0].rows, [['ok']]);
  }));
});

test('KILL QUERY stops a statement that is read through a cursor', async () => {
  let stopped = false;
  await withServer({
    execute: ({ input, signal }) => input.sql !== 'numbers' ? value('ok') : {
      columns: [{ name: 'n', type: MySqlColumnType.Long }],
      rows: (async function* rows() {
        yield [1];
        await sleep(20_000, undefined, { signal }).catch(() => { stopped = true; });
        signal.throwIfAborted();
      })(),
    },
    describe: ({ sql }) => sql === 'numbers' ? { columns: [{ name: 'n', type: MySqlColumnType.Long }] } : {},
  }, (connection) => withClient(connection, async (client) => {
    const statement = await client.prepare('numbers');
    const controller = new AbortController();
    const reading = statement.executeStream(() => controller.abort(new Error('Enough')), { fetchSize: 2, signal: controller.signal });
    await assert.rejects(reading, { message: 'Enough' });
    assert.deepEqual((await client.query('SELECT 1'))[0].rows, [['ok']]);
    assert.equal(stopped, true);
  }));
});

test('a statement whose preparation is aborted is closed', async () => {
  const controller = new AbortController();
  await withServer({ describe: () => { controller.abort(new Error('Not needed')); return {}; } }, (connection) => withClient(connection, async (client) => {
    await assert.rejects(client.prepare('SELECT 1', { signal: controller.signal }), { message: 'Not needed' });
    await client.query('SELECT 1');
    assert.equal(client.preparedStatements.size, 0);
  }));
});

test('the client follows SET NAMES also when the server refused the reset before it', () =>
  withServer({
    execute: ({ input }) => value(input.sql),
    onResetConnection: () => { throw new MySqlError('No reset now', { code: 'ER_NOT_SUPPORTED_YET' }); },
  }, (connection) => withClient(connection, async (client) => {
    await client.setCharacterSet(8);
    await assert.rejects(client.resetConnection(), { code: 'ER_NOT_SUPPORTED_YET' });
    assert.deepEqual((await client.query("SELECT 'é漢'"))[0].rows, [["SELECT 'é漢'"]]);
  })));

test('JSON follows the character set of the session, and keeps characters that it lacks', () => {
  const documents = { escaped: '{"a":"é漢😀"}', asMySqlSendsIt: Buffer.from('{"a":"é"}', 'latin1') };
  return withServer({ execute: ({ input }) => value(documents[/\w+/.exec(input.sql)[0]], MySqlColumnType.Json) }, (connection) =>
    withClient({ ...connection, characterSet: 8 }, async (client) => {
      for (const parameters of [[], [1]]) {
        assert.deepEqual(await client.queryRows('escaped ?', parameters), [{ value: { a: 'é漢😀' } }]);
        assert.deepEqual(await client.queryRows('asMySqlSendsIt ?', parameters), [{ value: { a: 'é' } }]);
      }
    }));
});
