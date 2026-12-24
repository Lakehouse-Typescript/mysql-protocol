import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeColumnDefinition, encodeColumnDefinition, MySqlColumnFlag, MySqlColumnType } from '../dist/protocol/messages.js';
import { decodeBinaryRow, encodeBinaryRow } from '../dist/protocol/prepared.js';

function column(type, decimals = 31, flags = 0, columnLength = 12) {
  return { type, decimals, flags, columnLength, characterSet: 45 };
}

test('prepared numeric values follow column precision and zero-fill metadata', () => {
  const columns = [
    column(MySqlColumnType.Long, 0, MySqlColumnFlag.ZeroFill, 6),
    column(MySqlColumnType.Float),
    column(MySqlColumnType.Float, 4),
    column(MySqlColumnType.Double, 6, MySqlColumnFlag.ZeroFill, 12),
    column(MySqlColumnType.Year, 0),
  ];
  const packet = encodeBinaryRow([12, 1.2345678, 0.1, 12.25, 0], columns);
  assert.deepEqual(decodeBinaryRow(packet, columns), [
    '000012', '1.23457', '0.1000', '00012.250000', '0000',
  ]);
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
