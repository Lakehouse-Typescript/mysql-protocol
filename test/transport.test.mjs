import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { PassThrough, duplexPair } from 'node:stream';
import { test } from 'node:test';
import { BufferReader, BufferWriter } from '../dist/protocol/codec.js';
import { decodeMySqlString, encodeMySqlString } from '../dist/protocol/charset.js';
import { PacketChannel } from '../dist/protocol/packet.js';
import { encodeStatementExecute } from '../dist/protocol/prepared.js';
import { mayChangeSession, maySelectDatabase, parseSetNamesCharacterSets } from '../dist/protocol/set-names.js';

/** Passes data on in pieces of random size, so that every boundary falls into every place. */
function chopped(source) {
  const target = new PassThrough();
  source.on('data', (chunk) => {
    for (let position = 0; position < chunk.length;) {
      const length = 1 + Math.floor(Math.random() * 4000);
      target.write(chunk.subarray(position, position + length));
      position += length;
    }
  });
  return target;
}

for (const compression of [undefined, 'zlib', 'zstd']) {
  test(`packets of all sizes survive ${compression ?? 'no'} compression and any split`, async () => {
    const [near, far] = duplexPair();
    const writer = new PacketChannel(near);
    const reader = new PacketChannel(chopped(far));
    if (compression !== undefined) for (const channel of [writer, reader]) channel.enableCompression(compression);
    const packets = Array.from({ length: 400 }, (_, index) => randomBytes(index % 50 === 0 ? 70_000 : Math.floor(Math.random() * 300)));
    const sending = (async () => {
      for (const [index, packet] of packets.entries()) await (index % 7 === 0 ? writer.writePacket(packet) : writer.queuePacket(packet));
      await writer.flushPackets();
    })();
    for (const packet of packets) assert.ok(packet.equals(reader.tryReadPacket() ?? await reader.readPacket()));
    await sending;
    assert.equal(reader.tryReadPacket(), undefined);
  });
}

test('a queued packet leaves without a flush', async () => {
  const [near, far] = duplexPair();
  new PacketChannel(near).queuePacket(Buffer.from('row'));
  assert.equal((await new PacketChannel(far).readPacket()).toString(), 'row');
});

test('a failed write reaches the caller, not the process', async () => {
  const [near] = duplexPair();
  near.on('error', () => undefined);
  const channel = new PacketChannel(near);
  near.destroy();
  channel.queuePacket(Buffer.from('row'));
  await new Promise((resolve) => setImmediate(() => setImmediate(resolve)));
  await assert.rejects(channel.writePacket(Buffer.from('next')));
});

test('a writer does not change bytes it has returned', () => {
  const writer = new BufferWriter().writeUInt8(1);
  const first = writer.toBuffer();
  writer.writeUInt8(2);
  assert.deepEqual([first, writer.toBuffer()], [Buffer.from([1]), Buffer.from([1, 2])]);
});

test('64-bit integers keep their value at the limits', () => {
  for (const value of [0n, 1n, -1n, 2n ** 53n - 1n, 2n ** 53n, 1n - 2n ** 53n, -(2n ** 53n) - 1n, 2n ** 63n - 1n, -(2n ** 63n)]) {
    assert.equal(BigInt(new BufferReader(new BufferWriter().writeBigInt64LE(value).toBuffer()).readInt64LE()), value);
  }
  for (const value of [0n, 2n ** 32n, 2n ** 53n - 1n, 2n ** 53n, 2n ** 64n - 1n]) {
    assert.equal(BigInt(new BufferReader(new BufferWriter().writeBigUInt64LE(value).toBuffer()).readUInt64LE()), value);
  }
});

test('text keeps its characters, and what a character set lacks is refused', () => {
  const [ascii, latin1, utf8mb3, utf8mb4] = [11, 8, 33, 45];
  for (const [text, characterSets] of [['plain', [ascii, latin1, utf8mb3, utf8mb4]], ['é€ÿ', [latin1, utf8mb3, utf8mb4]], ['漢\ufffd', [utf8mb3, utf8mb4]], ['😀', [utf8mb4]]]) {
    for (const characterSet of [ascii, latin1, utf8mb3, utf8mb4]) {
      if (characterSets.includes(characterSet)) assert.equal(decodeMySqlString(encodeMySqlString(text, characterSet), characterSet), text);
      else assert.throws(() => encodeMySqlString(text, characterSet), RangeError);
    }
  }
  assert.equal(decodeMySqlString(Buffer.from([0x80, 0x81, 0x92, 0x9f, 0xa0]), latin1), '€\x81’Ÿ\xa0');
  assert.throws(() => encodeMySqlString('\ud800', utf8mb4), RangeError);
  assert.throws(() => decodeMySqlString(Buffer.from([0x61, 0xff]), utf8mb4), { name: 'MySqlProtocolError' });
  assert.throws(() => decodeMySqlString(Buffer.from('😀'), utf8mb3), { name: 'MySqlProtocolError' });
});

test('only statements that can change the session are looked at closely', () => {
  for (const sql of ['SET NAMES latin1', '  /* a */ set names latin1', '-- a\nUSE other', '#a\n(SET x = 1)', '/*!80000 SET NAMES latin1 */', '/*M! SET x = 1 */', 'execute s', '', '/* open']) {
    assert.equal(mayChangeSession(sql, false), true, sql);
  }
  for (const sql of ['SELECT 1', 'UPDATE t SET a = 1', '/* SET */ SELECT 1', '--x\nSELECT']) assert.equal(mayChangeSession(sql, false), sql === '--x\nSELECT', sql);
  assert.equal(mayChangeSession('SELECT 1; SET NAMES latin1', true), true);
  assert.equal(mayChangeSession('SELECT 1; SELECT 2', true), false);
  for (const [sql, multiStatements, expected] of [['use a', false, true], ['/* x */ USE a', false, true], ['/*!80000 USE a */', false, true], ['SELECT 1; USE a', true, true],
    ["SET @a = 'use'", false, false], ["SELECT 'use'", false, false], ['/*!80000 SET x = 1 */', false, false], ['SELECT 1; SET x = 1', true, false]]) {
    assert.equal(maySelectDatabase(sql, multiStatements), expected, sql);
  }
  const started = performance.now();
  mayChangeSession(`${'/* a */ '.repeat(50_000)}SELECT '${'x'.repeat(5_000_000)}'`, false);
  assert.ok(performance.now() - started < 1000);
  assert.deepEqual(parseSetNamesCharacterSets('SET NAMES ascii', 45, 45, '8.0.46'), [11]);
});

test('numbers beyond the integers of MySQL are sent as DOUBLE', () => {
  for (const number of [2 ** 64, 1e300, -1e20]) {
    const packet = encodeStatementExecute(1, [number]);
    assert.equal(packet.readDoubleLE(packet.length - 8), number);
  }
  assert.throws(() => encodeStatementExecute(1, [2 ** 60]), RangeError);
});
