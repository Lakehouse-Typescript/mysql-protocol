import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MySqlColumnFlag, MySqlColumnType, toMySqlColumns, toMySqlResult } from '../dist/index.js';
import { withClient, withServer } from '../testing/helpers.mjs';

const columns = [
  { name: 'id', type: 'bigint' },
  { name: 'seq', type: 'UBIGINT' },
  { name: 'amount', type: 'decimal(12,6)' },
  { name: 'day', type: 'date' },
  { name: 'at', type: 'timestamp(6)' },
  { name: 'flag', type: 'boolean' },
  { name: 'raw', type: 'varbinary' },
  { name: 'label', type: 'varchar(10)' },
  { name: 'missing', type: 'integer' },
  { name: 'ratio', type: 'DOUBLE' },
  { name: 'sample', type: 'REAL' },
  { name: 'weight', type: 'FLOAT' },
];
const row = [
  -9223372036854775808n,
  18446744073709551615n,
  '-0.000012',
  new Date('1999-12-31'),
  '1999-12-31 23:59:59.999999',
  false,
  new Uint8Array([0, 255]),
  'Zürich',
  null,
  1.5,
  35008.25,
  Math.fround(0.1),
];

test('SQL results retain metadata, wide integers, dates and bytes over text and prepared queries', () =>
  withServer(
    {
      describe: () => ({ columns: toMySqlColumns(columns) }),
      execute: ({ input }) =>
        toMySqlResult({
          columns,
          rows: (async function* () {
            if (input.sql !== 'empty') {
              yield row;
            }
          })(),
        }),
    },
    (connection) =>
      withClient(connection, async (client) => {
        const [empty] = await client.query('empty');
        assert.deepEqual(
          empty.columns.map((c) => c.type),
          [8, 8, 246, 10, 12, 1, 252, 253, 3, 5, 4, 4],
        );
        assert.equal(empty.columns[1].flags & MySqlColumnFlag.Unsigned, MySqlColumnFlag.Unsigned);
        assert.equal(empty.columns[2].decimals, 6);
        assert.deepEqual(empty.rows, []);
        const expected = [[
          -9223372036854775808n,
          18446744073709551615n,
          '-0.000012',
          '1999-12-31',
          '1999-12-31 23:59:59.999999',
          0,
          Buffer.from([0, 255]),
          'Zürich',
          null,
          1.5,
          35008.2,
          0.1,
        ]];
        const statement = await client.prepare('report');
        try {
          assert.deepEqual(await statement.executeArrays(), expected);
          assert.deepEqual(await client.queryArrays('report'), expected);
        } finally {
          await statement.close();
        }
      }),
  ));

test('HUGEINT uses decimal text and unsigned widths carry their flags', async () => {
  const maximum = (1n << 127n) - 1n;
  const result = toMySqlResult({
    columns: [
      { name: 'wide', type: 'HUGEINT' },
      { name: 'count', type: 'UINTEGER' },
    ],
    rows: [{ count: 4294967295, wide: maximum }],
  });
  assert.deepEqual(
    result.columns.map((c) => [c.type, c.flags]),
    [
      [MySqlColumnType.NewDecimal, 0],
      [MySqlColumnType.Long, MySqlColumnFlag.Unsigned],
    ],
  );
  assert.deepEqual(await Array.fromAsync(result.rows), [[String(maximum), 4294967295]]);
});

test('the adapter closes unused, partially read and invalid row sources', async () => {
  let reads = 0;
  let releases = 0;
  const input = {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      return { done: false, value: [reads++] };
    },
    async return() {
      releases++;
      return { done: true };
    },
  };
  const source = { columns: [{ name: 'n', type: 'INTEGER' }], rows: input };
  const idle = toMySqlResult(source);
  await idle.rows.return();
  assert.equal(reads, 0);
  assert.equal(releases, 1);
  for await (const value of toMySqlResult(source).rows) {
    assert.deepEqual(value, [0]);
    break;
  }
  assert.equal(reads, 1);
  assert.equal(releases, 2);
  await assert.rejects(toMySqlResult({ ...source, columns: [{ name: 'n', type: 'BOOLEAN' }] }).rows.next(), /boolean/);
  assert.equal(releases, 3);
  assert.throws(
    () =>
      toMySqlResult({
        ...source,
        columns: [{ name: 'n', type: 'ARRAY(BIGINT)' }],
        close() {
          releases++;
        },
      }),
    /ARRAY/,
  );
  assert.equal(releases, 4);
});

test('defers conversion and rejects lossy numbers, malformed rows and ambiguous object keys', async () => {
  for (const [type, values, reason] of [
    ['BIGINT', [Number.MAX_SAFE_INTEGER + 1], /safe integer/],
    ['UBIGINT', [-1], /range/],
    ['INTEGER', [2147483648], /range/],
    ['DECIMAL(6,2)', [1.23], /decimal strings/],
    ['DECIMAL(6,2)', ['10000.00'], /precision/],
    ['DECIMAL(6,2)', ['0.123'], /scale/],
    ['DATE', ['2022-02-29'], /calendar date/],
    ['TIMESTAMP(3)', ['2024-02-29 01:02:03.000001'], /precision/],
    ['TIMESTAMP(6)', ['2024-02-29 25:01:02'], /timestamp/],
    ['INTEGER', [], /length/],
    ['INTEGER', { other: 5 }, /Missing value/],
  ]) {
    await assert.rejects(toMySqlResult({ columns: [{ name: 'n', type }], rows: [values] }).rows.next(), reason);
  }
  const duplicate = [
    { name: 'a', type: 'INTEGER' },
    { name: 'a', type: 'BIGINT' },
  ];
  await assert.rejects(toMySqlResult({ columns: duplicate, rows: [{ a: 1 }] }).rows.next(), /duplicate/);
  assert.deepEqual(await Array.fromAsync(toMySqlResult({ columns: duplicate, rows: [[1, 2]] }).rows), [[1, 2]]);
});
