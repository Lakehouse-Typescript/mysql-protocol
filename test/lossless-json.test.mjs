import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeLosslessJson, decodeRows, MySqlColumnType } from '../dist/index.js';
import { value, withClient, withServer } from '../testing/helpers.mjs';

const receipt = '{"id":18446744073709551615,"price":123456789012345678901234.1250,"items":[1,1.2300,-0,true,null,"漢😀"]}';
const decoders = { [MySqlColumnType.Json]: decodeLosslessJson };

test('JSON numerals survive serialization while ordinary values keep their JavaScript types', () => {
  const document = decodeLosslessJson(receipt);
  assert.equal(JSON.stringify(document), receipt);
  assert.equal(document.id.rawJSON, '18446744073709551615');
  assert.deepEqual(document.items.slice(3), [true, null, '漢😀']);
  assert.deepEqual(decodeLosslessJson('[1,2,-999999999999999]'), [1, 2, -999999999999999]);
  assert.deepEqual(decodeLosslessJson('[9007199254740991,0.125,"1.00",null]'), [Number.MAX_SAFE_INTEGER, 0.125, '1.00', null]);
  for (const source of ['9007199254740992', '-9007199254740993', '0.10000000000000001', '-0', '1E+03', '1e400', '1e-500']) {
    const value = decodeLosslessJson(source);
    assert.ok(JSON.isRawJSON(value), source);
    assert.equal(JSON.stringify(value), source);
  }
  assert.throws(() => decodeLosslessJson('[1.00,'), SyntaxError);
});

test('text and prepared queries opt into exact JSON across string and buffer results', () =>
  withServer({ execute: () => ({
    columns: [{ name: 'doc', type: MySqlColumnType.Json, characterSet: 63 }],
    rows: [[receipt], [null]],
  }) }, async (connection) => {
    await withClient(connection, async (client) => {
      assert.deepEqual(await client.queryRows('SELECT doc'), [{ doc: JSON.parse(receipt) }, { doc: null }]);
    });
    for (const decodeValuesAs of ['string', 'buffer']) {
      await withClient({ ...connection, decodeValuesAs, decoders }, async (client) => {
        const rows = await client.queryRows('SELECT doc');
        assert.equal(JSON.stringify(rows), '[{"doc":' + receipt + '},{"doc":null}]');
        const statement = await client.prepare('SELECT doc WHERE id = ?');
        try {
          assert.deepEqual(await statement.executeRows([1]), rows);
          assert.deepEqual(await statement.executeArrays([1]), [[rows[0].doc], [null]]);
        } finally {
          await statement.close();
        }
      });
    }
  }));

test('buffered JSON keeps its session encoding for later decoding', async () => {
  const bytes = Buffer.from('{"name":"é","currency":"\x80","amount":12.50}', 'latin1');
  const results = await withServer({ execute: () => value(bytes, MySqlColumnType.Json) }, (connection) =>
    withClient({ ...connection, characterSet: 8, decodeValuesAs: 'buffer' }, async (client) => [
      ...(await client.query('SELECT doc')),
      ...(await client.query('SELECT doc WHERE id = ?', [1])),
    ]));
  for (const result of results) {
    assert.equal(result.columns[0].characterSet, 63);
    assert.deepEqual(result.rows[0][0], bytes);
    assert.deepEqual(decodeRows(result)[0].value, { name: 'é', currency: '€', amount: 12.5 });
    assert.equal(JSON.stringify(decodeRows(result, decoders)[0].value), '{"name":"é","currency":"€","amount":12.50}');
  }
});
