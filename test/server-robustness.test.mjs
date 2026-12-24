import assert from 'node:assert/strict';
import { connect } from 'node:net';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { decodeOkPacket, encodeOkPacket, MySqlCapability, MySqlColumnType, MySqlError, MySqlProtocolClient } from '../dist/index.js';
import { value, withClient, withServer } from '../testing/helpers.mjs';

const open = async (port) => {
  const socket = connect(port, '127.0.0.1');
  socket.on('error', () => undefined);
  await new Promise((resolve) => socket.once('data', resolve));
  return socket;
};
const command = (...payload) => Buffer.from([payload.length, 0, 0, 0, ...payload]);

test('a client that resets its connection does not end the server process', () =>
  withServer({}, async (connection) => {
    for (let round = 0; round < 6; round += 1) {
      const client = await MySqlProtocolClient.connect(connection);
      const { stream } = client;
      stream.write(command(0x01));
      if (round % 2 === 1) await sleep(1);
      stream.resetAndDestroy();
    }
    await sleep(50);
    await withClient(connection, (client) => client.ping());
  }));

test('a client that does not log in is disconnected', () =>
  withServer({ connectionTimeoutMs: 100 }, async ({ port }) => {
    const socket = await open(port);
    const started = performance.now();
    await new Promise((resolve) => socket.once('close', resolve));
    assert.ok(performance.now() - started < 5000);
  }));

test('a client cannot send a large message before it logs in', () =>
  withServer({}, async ({ port }) => {
    const socket = await open(port);
    socket.write(Buffer.from([0x00, 0x00, 0x10, 0x01]));
    const answer = await new Promise((resolve) => socket.once('data', resolve));
    assert.equal(answer[4], 0xff);
    assert.equal(answer.readUInt16LE(5), 1153);
    socket.destroy();
  }));

test('data that is not the MySQL protocol is reported, and disconnects the client', async () => {
  const errors = [];
  await withServer({ onError: (error) => errors.push(error.name) }, async ({ port }) => {
    const socket = await open(port);
    socket.write('GET / HTTP/1.1\r\n\r\n');
    await new Promise((resolve) => socket.once('close', resolve));
  });
  assert.deepEqual(errors, ['MySqlProtocolError']);
});

test('clients beyond maxConnections get the error that MySQL sends', () =>
  withServer({ maxConnections: 1 }, async (connection) => {
    await withClient(connection, async (client) => {
      await assert.rejects(MySqlProtocolClient.connect(connection), { name: 'MySqlError', code: 'ER_CON_COUNT_ERROR', errno: 1040, message: 'Too many connections' });
      await client.ping();
    });
    await sleep(20);
    await withClient(connection, (client) => client.ping());
  }));

test('an unknown command fails without ending the session', () =>
  withServer({}, (connection) => withClient(connection, async (client) => {
    for (const code of [0x30, 0x15]) {
      const answer = new Promise((resolve) => client.stream.once('data', resolve));
      client.stream.resume();
      client.stream.write(command(code));
      const packet = await answer;
      assert.equal(packet.readUInt16LE(5), 1047);
    }
  })));

test('the text of an OK packet has its length in front, with and without session tracking', () => {
  for (const capabilities of [MySqlCapability.Protocol41, MySqlCapability.Protocol41 | MySqlCapability.SessionTrack]) {
    const packet = encodeOkPacket({ info: 'Rows matched: 1', statusFlags: 2 }, capabilities);
    assert.equal(packet.subarray(-16).toString('latin1'), '\x0fRows matched: 1');
    assert.equal(decodeOkPacket(packet, capabilities).info, 'Rows matched: 1');
  }
  const asInTheManual = Buffer.concat([Buffer.from([0, 0, 0, 2, 0, 0, 0]), Buffer.from('Rows matched: 1')]);
  assert.equal(decodeOkPacket(asInTheManual, MySqlCapability.Protocol41).info, 'Rows matched: 1');
});

test('rows from a slow source arrive as the source delivers them', () =>
  withServer({
    execute: () => ({
      columns: [{ name: 'n', type: MySqlColumnType.Long }],
      rows: (async function* rows() {
        for (let n = 0; n < 3; n += 1) {
          yield [n];
          await sleep(100);
        }
      })(),
    }),
  }, (connection) => withClient(connection, async (client) => {
    const arrivals = [];
    await client.queryStream('SELECT n', () => { arrivals.push(performance.now()); });
    assert.equal(arrivals.length, 3);
    assert.ok(arrivals[2] - arrivals[0] > 100);
  })));

test('an error after some rows reaches the client, which stays connected', () =>
  withServer({
    execute: ({ input }) => input.sql !== 'fail' ? value('ok') : {
      columns: [{ name: 'n', type: MySqlColumnType.Long }],
      rows: (async function* rows() {
        for (let n = 0; n < 5000; n += 1) yield [n];
        throw new MySqlError('No more rows', { code: 'ER_LOCK_DEADLOCK' });
      })(),
    },
  }, (connection) => withClient(connection, async (client) => {
    let received = 0;
    await assert.rejects(client.queryStream('fail', () => { received += 1; }), { code: 'ER_LOCK_DEADLOCK' });
    assert.equal(received, 5000);
    assert.deepEqual((await client.query('SELECT 1'))[0].rows, [['ok']]);
  })));

test('text that the character set of an error message lacks does not break the message', () =>
  withServer({ execute: () => { throw new MySqlError('Unknown: 漢 \ud800', { code: 'ER_BAD_FIELD_ERROR' }); } }, (connection) =>
    withClient({ ...connection, characterSet: 8 }, (client) =>
      assert.rejects(client.query('SELECT 1'), { code: 'ER_BAD_FIELD_ERROR', message: 'Unknown: ? ?' }))));
