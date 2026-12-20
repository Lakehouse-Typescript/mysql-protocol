import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Duplex } from 'node:stream';
import { PacketChannel } from '../dist/protocol/packet.js';

function packet(sequence, value) {
  return Buffer.from([1, 0, 0, sequence, value]);
}

function compressedFrame(sequence, ...packets) {
  const payload = Buffer.concat(packets);
  const header = Buffer.alloc(7);
  header.writeUIntLE(payload.length, 0, 3);
  header[3] = sequence;
  return Buffer.concat([header, payload]);
}

function transport() {
  return new Duplex({
    read() {},
    write(_chunk, _encoding, callback) { callback(); },
  });
}

test('compressed flushes can synchronize the inner packet sequence', async () => {
  const stream = transport();
  const channel = new PacketChannel(stream, { maxMessageBytes: 1024 });
  channel.enableCompression('zlib');
  try {
    await channel.writePacket(Buffer.from([0x03]));
    stream.push(compressedFrame(1, packet(1, 10), packet(2, 11), packet(3, 12), packet(4, 13)));
    stream.push(compressedFrame(2, packet(2, 14), packet(3, 15)));
    for (const value of [10, 11, 12, 13, 14, 15]) {
      assert.deepEqual(await channel.readPacket(), Buffer.from([value]));
    }
  } finally {
    channel.detach();
    stream.destroy();
  }
});

test('compressed frames still validate unrelated inner sequences', async () => {
  const stream = transport();
  const channel = new PacketChannel(stream, { maxMessageBytes: 1024 });
  channel.enableCompression('zlib');
  try {
    await channel.writePacket(Buffer.from([0x03]));
    stream.push(compressedFrame(1, packet(42, 10)));
    await assert.rejects(channel.readPacket(), /Unexpected packet sequence ID/);
  } finally {
    channel.detach();
    stream.destroy();
  }
});

test('an inner packet header can span compressed frames', async () => {
  const stream = transport();
  const channel = new PacketChannel(stream, { maxMessageBytes: 1024 });
  channel.enableCompression('zlib');
  try {
    await channel.writePacket(Buffer.from([0x03]));
    const first = packet(1, 10);
    stream.push(compressedFrame(1, first.subarray(0, 2)));
    stream.push(compressedFrame(2, first.subarray(2), packet(2, 11)));
    assert.deepEqual(await channel.readPacket(), Buffer.from([10]));
    assert.deepEqual(await channel.readPacket(), Buffer.from([11]));
  } finally {
    channel.detach();
    stream.destroy();
  }
});
