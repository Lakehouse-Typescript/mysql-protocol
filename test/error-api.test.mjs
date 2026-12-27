import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MySqlError, isMySqlError } from 'mysql-protocol/errors';
import { isMySqlError as fromRoot } from 'mysql-protocol';

test('MySqlError matches by class and code', () => {
  assert.equal(fromRoot, isMySqlError);
  const error = new MySqlError('Duplicate', { code: 'ER_DUP_ENTRY' });
  assert.equal(isMySqlError(error, 'other'), false);
  assert.equal(isMySqlError(error, 'other', 'ER_DUP_ENTRY'), true);
  assert.ok(isMySqlError(error, 'ER_DUP_ENTRY'));
  assert.ok(isMySqlError(error));
  assert.equal(isMySqlError({ code: 'ER_DUP_ENTRY' }), false);
  assert.equal(isMySqlError(null), false);
});
