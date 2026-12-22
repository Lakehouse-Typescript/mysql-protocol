import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect } from 'node:net';
import { test } from 'node:test';
import {
  createMySqlProtocolServer, decodeTextRow, encodeHandshakeResponse, isEofPacket,
  MYSQL_MAX_PACKET_PAYLOAD, MySqlCapability, MySqlColumnType, MySqlCommand, PacketChannel,
} from '../dist/index.js';

async function withAdvertisedPacketSize(maxPacketSize, value, run) {
  const server = createMySqlProtocolServer({
    host: '127.0.0.1', port: 0, authentication: { mode: 'trust' },
    execute: () => ({ columns: [{ name: 'value', type: MySqlColumnType.VarString }], rows: [[value]] }),
  });
  const address = await server.listen();
  const socket = connect(address.port, '127.0.0.1');
  try {
    await once(socket, 'connect');
    const channel = new PacketChannel(socket);
    await channel.readPacket();
    await channel.writePacket(encodeHandshakeResponse({
      capabilities: MySqlCapability.Protocol41 | MySqlCapability.SecureConnection | MySqlCapability.PluginAuth,
      maxPacketSize, user: 'test', authPluginName: 'mysql_native_password',
    }));
    assert.equal((await channel.readPacket())[0], 0);
    channel.resetSequenceId();
    await channel.writePacket(Buffer.concat([Buffer.from([MySqlCommand.Query]), Buffer.from('SELECT value')]));
    assert.deepEqual(await channel.readPacket(), Buffer.from([1]));
    await channel.readPacket();
    assert.ok(isEofPacket(await channel.readPacket()));
    await run(channel);
  } finally {
    socket.destroy();
    await server.close();
  }
}

test('sends a multi-frame result when a client advertises the maximum frame size', async () => {
  const value = 'x'.repeat(MYSQL_MAX_PACKET_PAYLOAD + 32);
  await withAdvertisedPacketSize(MYSQL_MAX_PACKET_PAYLOAD, value, async (channel) => {
    const [field] = decodeTextRow(await channel.readPacket(), 1);
    assert.equal(field.length, value.length);
    assert.equal(field.toString(), value);
    assert.ok(isEofPacket(await channel.readPacket()));
  });
});

test('honors smaller advertised message limits', async () => {
  await withAdvertisedPacketSize(512, 'x'.repeat(1024), async (channel) => {
    const error = await channel.readPacket();
    assert.equal(error[0], 0xff);
    assert.match(error.toString(), /maxWriteMessageBytes/);
  });
});
