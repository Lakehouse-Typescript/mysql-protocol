import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { decodeBinlogRows, decodeLosslessJson, MySqlBinlogDecoder, MySqlColumnType } from '../dist/index.js';

const { events } = JSON.parse(readFileSync(new URL('fixtures/binlog-rows.json', import.meta.url), 'utf8'));
const decodeAll = (options, change = (event) => event) => {
  const decoder = new MySqlBinlogDecoder();
  return events.flatMap((event) => decodeBinlogRows(change(decoder.decode(Buffer.from(event, 'base64'))), options));
};
const withoutMetadata = (event) => event.rows === undefined ? event
  : { ...event, rows: { ...event.rows, tableMap: { ...event.rows.tableMap, optionalMetadata: Buffer.alloc(0) } } };

test('row events recorded from MySQL become the rows that a query returns', () => {
  const [insert, , update, remove] = decodeAll();
  assert.deepEqual(insert, {
    type: 'insert',
    schema: 'test',
    table: 'sample',
    after: {
      id: 18446744073709551615n, y: 2026, small: -5, medium: 16777215, price: '-1234567890.0500', ratio: 0.1,
      day: '2024-02-29', elapsed: '-01:02:03.004', seen: '1969-12-31 23:59:59.000001', changed: '2024-02-29 12:34:56.07',
      code: 'ab', hash: Buffer.from('ff000000', 'hex'), name: 'é漢😀', latin: 'é€', body: 'text', raw: Buffer.from('00ff', 'hex'),
      kind: 'é漢', tags: 'x,z', bits: Buffer.from('0101', 'hex'), doc: { a: [1, -2.5, '漢', null, true], big: 9007199254740991 },
    },
  });
  assert.equal(update.type, 'update');
  assert.equal(update.before.small, null);
  assert.equal(update.after.small, 7);
  assert.deepEqual(update.after.doc, { at: '2024-02-29 01:02:03.000000', sum: 12.5 });
  assert.equal(remove.type, 'delete');
  assert.deepEqual(remove.before, update.after);
});

test('decoders of the caller replace the default ones', () => {
  const [{ after }] = decodeAll({ decoders: { [MySqlColumnType.NewDecimal]: Number, [MySqlColumnType.Json]: (text) => text } });
  assert.equal(after.price, -1234567890.05);
  assert.equal(after.doc, '{"a":[1,-2.5,"漢",null,true],"big":9007199254740991}');
});

test('lossless JSON preserves the scale of a decimal from the binary log', () => {
  const [, , update] = decodeAll({ decoders: { [MySqlColumnType.Json]: decodeLosslessJson } });
  assert.equal(JSON.stringify(update.after.doc.sum), '12.50');
});

test('a log without column names needs a description of the table', () => {
  assert.throws(() => decodeAll({}, withoutMetadata), { message: /binlog_row_metadata to FULL, or pass describeTable/ });
  const names = Object.keys(decodeAll()[0].after);
  const details = { id: { unsigned: true }, code: { characterSet: 45 }, kind: { labels: ['new', 'é漢'] } };
  const [{ after }] = decodeAll({ describeTable: () => names.map((name) => name in details ? { name, ...details[name] } : name) }, withoutMetadata);
  assert.equal(after.id, 18446744073709551615n);
  assert.equal(after.medium, -1);
  assert.equal(after.code, 'ab');
  assert.equal(after.kind, 'é漢');
  assert.equal(after.tags, 5n);
  assert.deepEqual(after.name, Buffer.from('é漢😀'));
  assert.throws(() => decodeAll({ describeTable: () => ['id'] }, withoutMetadata), { message: /returned 1 columns .* but the log has 20/ });
});

test('damaged row data fails with a protocol error', () => {
  let checked = 0;
  const damage = (event) => {
    if (event.rows === undefined || event.header.typeName !== 'WriteRowsV2') return event;
    for (let length = 1; length < event.rows.rowData.length; length += 1) {
      const shorter = { ...event, rows: { ...event.rows, rowData: event.rows.rowData.subarray(0, length) } };
      try {
        decodeBinlogRows(shorter);
      } catch (error) {
        assert.equal(error.name, 'MySqlProtocolError');
        checked += 1;
      }
    }
    return event;
  };
  decodeAll({}, damage);
  assert.ok(checked > 100);
});
