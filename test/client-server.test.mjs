import assert from 'node:assert/strict';
import { Socket } from 'node:net';
import { test } from 'node:test';
import {
  MySqlColumnType,
  MySqlLongData,
  MySqlProtocolClient,
  createMySqlProtocolServer,
} from '../dist/index.js';

test('disables Nagle on accepted connections', async (t) => {
  const original = Socket.prototype.setNoDelay;
  const calls = [];
  const spy = t.mock.method(Socket.prototype, 'setNoDelay', function (enabled) {
    calls.push({ port: this.localPort, enabled });
    return original.call(this, enabled);
  });
  const server = createMySqlProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: () => ({ columns: [{ name: 'value', type: MySqlColumnType.VarString }], rows: [['ok']] }),
  });
  const address = await server.listen();
  assert.ok(address !== null && typeof address !== 'string');
  try {
    const client = await MySqlProtocolClient.connect({ host: '127.0.0.1', port: address.port, user: 'test' });
    try {
      const [result] = await client.query('SELECT 1');
      assert.deepEqual(result.rows, [['ok']]);
      assert.ok(calls.some(({ port, enabled }) => port === address.port && enabled === true));
    } finally {
      await client.close();
    }
  } finally {
    await server.close();
    spy.mock.restore();
  }
});

test('compressed client and server exchange multiple results and prepared values', async () => {
  const calls = [];
  const server = createMySqlProtocolServer({
    host: '127.0.0.1',
    port: 0,
    authentication: { mode: 'trust' },
    compression: 'auto',
    multiStatements: true,
    execute: ({ input }) => {
      calls.push(input);
      const result = (value) => ({
        columns: [{ name: 'value', type: MySqlColumnType.VarString }],
        rows: [[value]],
      });
      return input.sql === 'SELECT first; SELECT second'
        ? [result('first'), result('second')]
        : result(input.mode === 'prepared' ? input.parameters[0] : 'text');
    },
  });
  const address = await server.listen();
  assert.ok(address !== null && typeof address !== 'string');
  try {
    for (const compression of ['zlib', 'zstd']) {
      const client = await MySqlProtocolClient.connect({
        host: '127.0.0.1', port: address.port, user: 'test', compression, multiStatements: true,
      });
      try {
        const results = await client.query('SELECT first; SELECT second');
        assert.deepEqual(results.map(({ rows }) => rows), [[['first']], [['second']]]);
        const [prepared] = await client.query('SELECT ?', {
          parameters: [new MySqlLongData(['hello', ' world'], 'text')],
          attributes: { request_id: 'example' },
        });
        assert.deepEqual(prepared.rows, [['hello world']]);
        assert.deepEqual(calls.at(-1).attributes, [{ name: 'request_id', value: 'example' }]);
        const statement = await client.prepare('SELECT ?');
        try {
          const rows = [];
          await statement.executeStream(({ row }) => { rows.push(row); }, {
            parameters: ['streamed'], fetchSize: 1,
          });
          assert.deepEqual(rows, [['streamed']]);
        } finally {
          await statement.close();
        }
      } finally {
        await client.close();
      }
    }
  } finally {
    await server.close();
  }
});
