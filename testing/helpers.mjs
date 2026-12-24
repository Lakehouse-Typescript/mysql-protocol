import { createServer } from 'node:net';
import { createMySqlProtocolServer, MySqlColumnType, MySqlProtocolClient } from '../dist/index.js';

export const value = (content, type = MySqlColumnType.VarString) => ({ columns: [{ name: 'value', type }], rows: [[content]] });

/** Starts a protocol server that accepts everyone, runs `use` with connection options for it, and stops it. */
export async function withServer(options, use) {
  const server = createMySqlProtocolServer({ port: 0, authentication: { mode: 'trust' }, execute: () => value('ok'), ...options });
  const { port } = await server.listen();
  try {
    return await use({ host: '127.0.0.1', port, user: 'test' }, server);
  } finally {
    await server.close();
  }
}

export async function withClient(connection, use) {
  const client = await MySqlProtocolClient.connect(connection);
  try {
    return await use(client);
  } finally {
    await client.close().catch(() => client.destroy());
  }
}

/** Starts a plain TCP server that treats each client with `handle`, for servers that misbehave. */
export async function withTcpServer(handle, use) {
  const sockets = new Set();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on('error', () => undefined);
    handle(socket);
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    return await use({ host: '127.0.0.1', port: server.address().port, user: 'test' });
  } finally {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => server.close(resolve));
  }
}
