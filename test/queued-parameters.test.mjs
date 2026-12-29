import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MySqlLongData, MySqlProtocolPool } from '../dist/index.js';
import { value, withClient, withServer } from '../testing/helpers.mjs';

const sql = 'SELECT ?, ?, ?, ?, ?, ?, ?';
const expected = ['first', '2024-02-29 12:34:56.789000', '00ff', '0102', '0304', '18446744073709551615', null];

function rowData() {
  const time = new Date('2024-02-29T12:34:56.789Z');
  const bytes = Buffer.from([8, 0, 255, 1, 2, 3, 4, 9]);
  const chunks = [bytes.subarray(5, 6), bytes.subarray(6, 7)];
  const row = ['first', time, new Uint8Array(bytes.buffer, bytes.byteOffset + 1, 2),
    new MySqlLongData(bytes.subarray(3, 5)), new MySqlLongData(chunks), 18446744073709551615n, null];
  return {
    row,
    reuse() {
      row[0] = 'next';
      time.setUTCFullYear(2030);
      bytes.fill(17);
      chunks.pop();
      row[5] = 0n;
      row[6] = 'x';
    },
  };
}

function reflect({ input }) {
  const fields = input.parameters.map((item) => {
    if (Buffer.isBuffer(item)) return item.toString('hex');
    return typeof item === 'bigint' ? String(item) : item;
  });
  return value(JSON.stringify(fields));
}

const expectedRow = { value: JSON.stringify(expected) };

test('a client captures inline values for queries, statements and cursors at submission', () =>
  withServer({ execute: reflect }, (options) => withClient(options, async (client) => {
    const statement = await client.prepare(sql);
    const { row, reuse } = rowData();
    const options = { parameters: row, fetchSize: 1 };
    const streamed = [];
    const jobs = [
      client.query(sql, row), client.queryRows(sql, options), client.queryArrays(sql, row),
      statement.execute(row), statement.executeRows(options), statement.executeArrays(row),
      client.queryStream(sql, ({ row }) => streamed.push(row), options),
      statement.executeStream(({ row }) => streamed.push(row), options),
    ];
    const cursors = [client.queryStream(sql, row), statement.executeStream(options)];
    reuse();
    options.parameters = [];
    options.fetchSize = 0;
    const [[query], rows, arrays, [execution], preparedRows, preparedArrays] = await Promise.all(jobs);
    assert.deepEqual(query.rows, [[expectedRow.value]]);
    assert.deepEqual(execution.rows, query.rows);
    assert.deepEqual(rows, [expectedRow]);
    assert.deepEqual(preparedRows, rows);
    assert.deepEqual(arrays, query.rows);
    assert.deepEqual(preparedArrays, query.rows);
    assert.deepEqual(streamed, [query.rows[0], query.rows[0]]);
    for (const cursor of cursors) assert.deepEqual(await Array.fromAsync(cursor), rows);
    await statement.close();
  })));

test('pool calls, leases and batch rows are independent of later writes to caller buffers', () =>
  withServer({ execute: reflect }, async (options) => {
    const pool = new MySqlProtocolPool({ ...options, max: 1 });
    try {
      const lease = await pool.connect();
      const statement = await lease.prepare(sql);
      const { row, reuse } = rowData();
      const batches = [row, ['second', ...row.slice(1)]];
      const options = { parameters: row };
      const streamed = [];
      const jobs = [
        pool.query(sql, row), pool.queryRows(sql, options), pool.queryArrays(sql, row),
        pool.executeMany(sql, batches), pool.queryStream(sql, ({ row }) => streamed.push(row), options),
      ];
      const cursor = pool.queryStream(sql, row);
      const leased = [lease.queryStream(sql, options), statement.executeStream(options)];
      reuse();
      batches.pop();
      const fromLease = [];
      for (const iterator of leased) fromLease.push(await Array.fromAsync(iterator));
      lease.release();
      const [[result], rows, arrays, batch] = await Promise.all(jobs);
      assert.deepEqual(result.rows, [[expectedRow.value]]);
      assert.deepEqual(rows, [expectedRow]);
      assert.deepEqual(arrays, result.rows);
      assert.deepEqual(streamed, result.rows);
      assert.deepEqual(await Array.fromAsync(cursor), rows);
      assert.deepEqual(fromLease, [rows, rows]);
      assert.deepEqual(batch.map(([r]) => JSON.parse(r.rows[0][0])), [expected, ['second', ...expected.slice(1)]]);
    } finally {
      await pool.end();
    }
  }));

test('text and prepared calls capture attribute names, dates, bytes and order', () =>
  withServer({ execute: ({ input }) => value(JSON.stringify(input.attributes.map(({ name, value }) =>
    [name, Buffer.isBuffer(value) ? value.toString('hex') : value]))) }, (options) => withClient(options, async (client) => {
    const date = new Date('2024-02-29T12:34:56.789Z');
    const bytes = Buffer.from([0, 255]);
    const fields = { date, bytes };
    const pairs = Object.entries(fields).map(([name, value]) => ({ name, value }));
    const first = client.query('SELECT 1', { attributes: fields });
    const second = client.query('SELECT ?', { parameters: [1], attributes: pairs });
    date.setUTCFullYear(2025);
    bytes.fill(0);
    fields.date = null;
    pairs[0].name = 'renamed';
    pairs.pop();
    for (const [result] of await Promise.all([first, second])) {
      assert.deepEqual(JSON.parse(result.rows[0][0]), [['date', expected[1]], ['bytes', '00ff']]);
    }
  })));

test('a queued character set change takes effect before captured strings are encoded', () =>
  withServer({ execute: ({ input }) => value(input.parameters?.[0] ?? 'ok') }, (options) =>
    withClient({ ...options, characterSet: 8 }, async (client) => {
      const row = ['日本語'];
      const change = client.setCharacterSet(45);
      const pending = client.query('SELECT ?', row);
      row[0] = 'later';
      const [, [result]] = await Promise.all([change, pending]);
      assert.deepEqual(result.rows, [['日本語']]);
    })));

test('iterable long text stays lazy and preserves characters split across chunks', () =>
  withServer({ execute: ({ input }) => value(input.parameters[0]) }, (options) => withClient(options, async (client) => {
    let reads = 0;
    async function* parts() {
      reads++;
      yield 'left\ud83d';
      yield '';
      yield new Uint8Array(0);
      yield '\ude3a\ud83d';
      yield '\ude80right';
    }
    const statement = await client.prepare('SELECT ?');
    const stream = statement.executeStream([new MySqlLongData(parts(), 'text')]);
    assert.equal(reads, 0);
    assert.deepEqual(await Array.fromAsync(stream), [{ value: 'left😺🚀right' }]);
    assert.equal(reads, 1);
    for (const bad of [['sent', '\ud83d'], ['sent\ud83d', 'bad'], ['sent\ud83d', Buffer.from('bad')]]) {
      await assert.rejects(statement.execute([new MySqlLongData(bad, 'text')]), RangeError);
      assert.deepEqual(await statement.executeRows([new MySqlLongData('fresh')]), [{ value: 'fresh' }]);
    }
    await statement.close();
  })));

test('missing batch entries and parameter slots fail before any batch write', () =>
  withServer({ execute: () => assert.fail('unexpected execution') }, async (options) => {
    const pool = new MySqlProtocolPool(options);
    try {
      await assert.rejects(pool.executeMany('SELECT 1', new Array(1)), TypeError);
      await assert.rejects(pool.executeMany('SELECT ?', [['first'], new Array(1)]), TypeError);
      assert.equal(pool.totalCount, 0);
    } finally {
      await pool.end();
    }
  }));

test('captured requests honor the original abort signal while a pool is busy', () =>
  withServer({ execute: ({ input }) => value(input.parameters[0]) }, async (options) => {
    const pool = new MySqlProtocolPool({ ...options, max: 1 });
    try {
      const held = await pool.connect();
      const controller = new AbortController();
      const request = { parameters: ['old'], signal: controller.signal };
      const pending = pool.queryRows('SELECT ?', request);
      request.signal = undefined;
      controller.abort(new Error('withdrawn'));
      await assert.rejects(pending, controller.signal.reason);
      held.release();
      assert.deepEqual(await pool.queryRows('SELECT ?', ['next']), [{ value: 'next' }]);
    } finally {
      await pool.end();
    }
  }));
