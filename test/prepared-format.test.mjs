import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeColumnDefinition, decodeTextRow, encodeColumnDefinition, encodeTextRow, MySqlColumnFlag, MySqlColumnType,
} from '../dist/protocol/messages.js';
import { decodeBinaryRow, encodeBinaryRow } from '../dist/protocol/prepared.js';

function column(type, decimals = 31, flags = 0, columnLength = 12) {
  return { type, decimals, flags, columnLength, characterSet: 45 };
}

test('text and prepared numeric values follow column precision and zero-fill metadata', () => {
  const columns = [
    column(MySqlColumnType.Long, 0, MySqlColumnFlag.ZeroFill, 6),
    column(MySqlColumnType.Float),
    column(MySqlColumnType.Float, 4),
    column(MySqlColumnType.Double, 6, MySqlColumnFlag.ZeroFill, 12),
    column(MySqlColumnType.Year, 0),
  ];
  const values = [12, 1.2345678, 0.1, 12.25, 0];
  const expected = ['000012', '1.23457', '0.1000', '00012.250000', '0000'];
  assert.deepEqual(decodeBinaryRow(encodeBinaryRow(values, columns), columns), expected);
  assert.deepEqual(decodeTextRow(encodeTextRow(values, 45, columns), columns.length).map(String), expected);
});

test('text results use the stored FLOAT precision and preserve exact integer digits', () => {
  const columns = [
    column(MySqlColumnType.Float, 1),
    column(MySqlColumnType.Double, 2),
    { type: MySqlColumnType.Double },
    column(MySqlColumnType.LongLong, 0, MySqlColumnFlag.ZeroFill, 20),
    column(MySqlColumnType.Tiny, 0, MySqlColumnFlag.ZeroFill, 3),
    column(MySqlColumnType.Long, 0, MySqlColumnFlag.ZeroFill, 5),
  ];
  const values = [16777217, 1.125, 1e15, 9007199254740993n, true, -12];
  const expected = ['16777216.0', '1.12', '1e15', '00009007199254740993', '001', '-0012'];
  const metadata = columns.map((field) => decodeColumnDefinition(encodeColumnDefinition({ name: 'n', ...field })));
  assert.deepEqual(decodeBinaryRow(encodeBinaryRow(values, columns), metadata), expected);
  assert.deepEqual(decodeTextRow(encodeTextRow(values, 45, columns), columns.length).map(String), expected);
});

test('text formatting leaves explicit strings, bytes, NULL and untyped numbers alone', () => {
  const columns = [column(MySqlColumnType.Double, 2), column(MySqlColumnType.Float), column(MySqlColumnType.Year), {}];
  const values = ['1.1250', Buffer.from([0, 255]), null, 1.2345678];
  const expected = [Buffer.from('1.1250'), values[1], null, Buffer.from('1.2345678')];
  assert.deepEqual(decodeTextRow(encodeTextRow(values, 45, columns), columns.length), expected);
  assert.deepEqual(decodeTextRow(encodeTextRow(values), columns.length), expected);
});

test('text and prepared rows reject unrepresentable floating-point numbers', () => {
  for (const [value, field, reason] of [
    [1e40, column(MySqlColumnType.Float), /single-precision/],
    [Infinity, column(MySqlColumnType.Double), /finite/],
    [-1, column(MySqlColumnType.Float, 31, MySqlColumnFlag.Unsigned), /negative/],
  ]) {
    assert.throws(() => encodeBinaryRow([value], [field]), reason);
    assert.throws(() => encodeTextRow([value], 45, [field]), reason);
  }
});

test('prepared temporal values retain the declared fractional precision', () => {
  const columns = [
    column(MySqlColumnType.DateTime, 3),
    column(MySqlColumnType.Timestamp, 6),
    column(MySqlColumnType.Time, 2),
    column(MySqlColumnType.Time, 4),
    column(MySqlColumnType.DateTime, 0),
  ];
  const packet = encodeBinaryRow([
    '2024-02-29 00:00:00',
    '2024-02-29 12:34:56.120000',
    '00:00:00',
    '-27:04:05.1200',
    '0000-00-00 00:00:00',
  ], columns);
  assert.deepEqual(decodeBinaryRow(packet, columns), [
    '2024-02-29 00:00:00.000',
    '2024-02-29 12:34:56.120000',
    '00:00:00.00',
    '-27:04:05.1200',
    '0000-00-00 00:00:00',
  ]);
});

test('prepared floating-point formatting handles small and large values', () => {
  const columns = [
    column(MySqlColumnType.Float),
    column(MySqlColumnType.Double),
    column(MySqlColumnType.Double, 2),
    column(MySqlColumnType.Double, 2),
  ];
  const packet = encodeBinaryRow([1e-8, 1e15, 1e23, 1.234567890123456e20], columns);
  assert.deepEqual(decodeBinaryRow(packet, columns), [
    '0.00000001', '1e15', '100000000000000000000000.00', '123456789012345600000.00',
  ]);
});

test('floating-point metadata preserves fractions unless a scale is specified', () => {
  for (const type of [MySqlColumnType.Float, MySqlColumnType.Double]) {
    const columns = [{ name: 'price', type }, { name: 'rounded', type, decimals: 0 }]
      .map((options) => decodeColumnDefinition(encodeColumnDefinition(options)));
    assert.deepEqual(decodeBinaryRow(encodeBinaryRow([35.25, 35.25], columns), columns), ['35.25', '35']);
  }
});

test('fixed-scale binary floats match MySQL text at ties and beyond the shortest decimal', () => {
  const columns = [
    column(MySqlColumnType.Float, 4), column(MySqlColumnType.Float, 4),
    column(MySqlColumnType.Double, 2), column(MySqlColumnType.Double, 2),
    column(MySqlColumnType.Double, 6), column(MySqlColumnType.Double, 20),
    column(MySqlColumnType.Double, 18), column(MySqlColumnType.Double, 2, MySqlColumnFlag.ZeroFill, 7),
    column(MySqlColumnType.Double, 2), column(MySqlColumnType.Double, 0),
  ];
  const packet = encodeBinaryRow([
    35008.78125, -382444.90625, 1.125, 1.375, 51086888741.70184,
    0.1, 1e-8, 0.125, 2.675, 2.5,
  ], columns);
  assert.deepEqual(decodeBinaryRow(packet, columns), [
    '35008.7812', '-382444.9062', '1.12', '1.38', '51086888741.701840',
    '0.10000000000000000000', '0.000000010000000000', '0000.12', '2.67', '2',
  ]);
});

test('FLOAT rounds ties to an even sixth digit on both sides of the decimal point', () => {
  const inputs = [35008.25, -35008.25, 35008.75, 1.015625, 123.0625, 1000005, 1000015, 12345050];
  const columns = inputs.map(() => column(MySqlColumnType.Float));
  assert.deepEqual(decodeBinaryRow(encodeBinaryRow(inputs, columns), columns), [
    '35008.2', '-35008.2', '35008.8', '1.01562', '123.062', '1000000', '1000020', '12345000',
  ]);
});
