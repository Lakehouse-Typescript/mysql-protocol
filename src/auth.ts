import {
  constants,
  createHash,
  createPublicKey,
  privateDecrypt,
  publicEncrypt,
  timingSafeEqual,
  type KeyObject,
} from 'node:crypto';
import { MySqlError } from './errors.js';
import type { MySqlAuthPlugin } from './types.js';

export type MySqlAuthenticationPlugin = MySqlAuthPlugin;

export function createMySqlNativePasswordResponse(password: string, challenge: Uint8Array): Buffer {
  if (password.length === 0) {
    return Buffer.alloc(0);
  }
  const first = createHash('sha1').update(password, 'utf8').digest();
  const second = createHash('sha1').update(first).digest();
  const challengeHash = createHash('sha1').update(challenge).update(second).digest();
  return xorBuffers(first, challengeHash);
}

export function verifyMySqlNativePasswordResponse(
  password: string,
  challenge: Uint8Array,
  response: Uint8Array,
): boolean {
  const expected = createMySqlNativePasswordResponse(password, challenge);
  return equalBuffers(expected, response);
}

export function createCachingSha2PasswordResponse(password: string, challenge: Uint8Array): Buffer {
  if (password.length === 0) {
    return Buffer.alloc(0);
  }
  const first = createHash('sha256').update(password, 'utf8').digest();
  const second = createHash('sha256').update(first).digest();
  const third = createHash('sha256').update(second).digest();
  const challengeHash = createHash('sha256').update(third).update(challenge).digest();
  return xorBuffers(first, challengeHash);
}

export function verifyCachingSha2PasswordResponse(
  password: string,
  challenge: Uint8Array,
  response: Uint8Array,
): boolean {
  const expected = createCachingSha2PasswordResponse(password, challenge);
  return equalBuffers(expected, response);
}

export function createSha256PasswordResponse(password: string): Buffer {
  return Buffer.concat([Buffer.from(password, 'utf8'), Buffer.from([0])]);
}

export function encryptCachingSha2Password(
  password: string,
  challenge: Uint8Array,
  publicKey: string | Buffer | KeyObject,
): Buffer {
  return encryptSha2Password(password, challenge, publicKey);
}

export function encryptSha256Password(
  password: string,
  challenge: Uint8Array,
  publicKey: string | Buffer | KeyObject,
): Buffer {
  return encryptSha2Password(password, challenge, publicKey);
}

function encryptSha2Password(
  password: string,
  challenge: Uint8Array,
  publicKey: string | Buffer | KeyObject,
): Buffer {
  const key = typeof publicKey === 'object' && !Buffer.isBuffer(publicKey)
    ? publicKey
    : createPublicKey(publicKey);
  const clearText = Buffer.from(password + '\0', 'utf8');
  const obscured = xorBuffers(clearText, challenge);
  return publicEncrypt({ key, padding: constants.RSA_PKCS1_OAEP_PADDING }, obscured);
}

export function decryptCachingSha2Password(
  encryptedPassword: Uint8Array,
  challenge: Uint8Array,
  privateKey: string | Buffer | KeyObject,
): string {
  return decryptCachingSha2PasswordBytes(encryptedPassword, challenge, privateKey).toString('utf8');
}

export function decryptCachingSha2PasswordBytes(
  encryptedPassword: Uint8Array,
  challenge: Uint8Array,
  privateKey: string | Buffer | KeyObject,
): Buffer {
  return decryptSha2PasswordBytes(encryptedPassword, challenge, privateKey, 'caching_sha2_password');
}

export function decryptSha256PasswordBytes(
  encryptedPassword: Uint8Array,
  challenge: Uint8Array,
  privateKey: string | Buffer | KeyObject,
): Buffer {
  return decryptSha2PasswordBytes(encryptedPassword, challenge, privateKey, 'sha256_password');
}

function decryptSha2PasswordBytes(
  encryptedPassword: Uint8Array,
  challenge: Uint8Array,
  privateKey: string | Buffer | KeyObject,
  plugin: 'caching_sha2_password' | 'sha256_password',
): Buffer {
  const key = typeof privateKey === 'object' && !Buffer.isBuffer(privateKey)
    ? privateKey
    : privateKey;
  const obscured = privateDecrypt({ key, padding: constants.RSA_PKCS1_OAEP_PADDING }, encryptedPassword);
  const clearText = xorBuffers(obscured, challenge);
  const terminator = clearText.indexOf(0);
  if (terminator < 0 || terminator !== clearText.length - 1) {
    throw new MySqlError(`Encrypted ${plugin} response is malformed`, { code: 1045, fatal: true });
  }
  return clearText.subarray(0, terminator);
}

export function getAuthenticationResponse(
  plugin: string,
  password: string,
  challenge: Uint8Array,
): Buffer {
  if (plugin === 'mysql_native_password') {
    return createMySqlNativePasswordResponse(password, challenge);
  }
  if (plugin === 'caching_sha2_password') {
    return createCachingSha2PasswordResponse(password, challenge);
  }
  if (plugin === 'sha256_password') {
    if (password.length === 0) {
      return createSha256PasswordResponse(password);
    }
    throw new MySqlError('sha256_password requires a secure or RSA-encrypted password response', {
      code: 2061,
      sqlState: 'HY000',
    });
  }
  throw new MySqlError(`Unsupported MySQL authentication plugin '${plugin}'`, { code: 2059, sqlState: 'HY000' });
}

export function verifyAuthenticationResponse(
  plugin: string,
  password: string,
  challenge: Uint8Array,
  response: Uint8Array,
): boolean {
  if (plugin === 'mysql_native_password') {
    return verifyMySqlNativePasswordResponse(password, challenge, response);
  }
  if (plugin === 'caching_sha2_password') {
    return verifyCachingSha2PasswordResponse(password, challenge, response);
  }
  if (plugin === 'sha256_password') {
    return password.length === 0 &&
      (response.length === 0 || (response.length === 1 && response[0] === 0));
  }
  return false;
}

function xorBuffers(value: Uint8Array, mask: Uint8Array): Buffer {
  if (mask.length === 0) {
    throw new RangeError('Authentication challenge cannot be empty');
  }
  const output = Buffer.allocUnsafe(value.length);
  for (let index = 0; index < value.length; index += 1) {
    output[index] = (value[index] ?? 0) ^ (mask[index % mask.length] ?? 0);
  }
  return output;
}

function equalBuffers(left: Uint8Array, right: Uint8Array): boolean {
  return left.length === right.length && timingSafeEqual(left, right);
}
