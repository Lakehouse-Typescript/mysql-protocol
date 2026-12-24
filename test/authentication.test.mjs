import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { createCachingSha2PasswordResponse } from '../dist/auth.js';
import { MySqlProtocolClient } from '../dist/index.js';
import { withClient, withServer } from '../testing/helpers.mjs';

const sha256 = (...parts) => parts.reduce((hash, part) => hash.update(part), createHash('sha256')).digest();
const passwords = { app: 'secret', empty: '' };
const authentication = (plugin) => ({ mode: 'password', plugin, getPassword: ({ user }) => passwords[user] ?? null });

test('caching_sha2_password hashes the password as MySQL does', () => {
  const challenge = Buffer.from('0123456789abcdefghij');
  const once = sha256('secret');
  const mask = sha256(sha256(once), challenge);
  assert.deepEqual(createCachingSha2PasswordResponse('secret', challenge), Buffer.from(once.map((byte, index) => byte ^ mask[index])));
});

for (const plugin of ['caching_sha2_password', 'mysql_native_password', 'sha256_password']) {
  test(`${plugin} accepts the right password over a plain connection`, () =>
    withServer({ authentication: authentication(plugin) }, async (connection) => {
      for (const [user, password] of Object.entries(passwords)) {
        await withClient({ ...connection, user, password, allowPublicKeyRetrieval: true }, (client) => client.ping());
      }
    }));

  test(`${plugin} refuses a wrong password at once, and does not show which users exist`, () =>
    withServer({ authentication: authentication(plugin) }, async (connection) => {
      const refuse = (user, password) => MySqlProtocolClient.connect({ ...connection, user, password, allowPublicKeyRetrieval: true }).then(
        () => assert.fail('The login must fail'),
        ({ code, errno, sqlState, message }) => ({ code, errno, sqlState, message: message.replace(user, 'USER') }),
      );
      const refused = (used) => ({
        code: 'ER_ACCESS_DENIED_ERROR',
        errno: 1045,
        sqlState: '28000',
        message: `Access denied for user 'USER'@'127.0.0.1' (using password: ${used})`,
      });
      assert.deepEqual(await refuse('app', 'wrong'), refused('YES'));
      assert.deepEqual(await refuse('nobody', 'wrong'), refused('YES'));
      assert.deepEqual(await refuse('empty', 'wrong'), refused('YES'));
      assert.deepEqual(await refuse('app', ''), refused('NO'));
      assert.deepEqual(await refuse('nobody', ''), refused('NO'));
    }));
}
