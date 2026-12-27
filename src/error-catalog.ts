import { MySqlError } from './errors.js';

export { MySqlError, MySqlProtocolError } from './errors.js';
export type { MySqlErrorCode, MySqlErrorOptions } from './errors.js';

/** Match MySqlError and optionally narrow its code. */
export function isMySqlError<Code extends MySqlError['code']>(
  error: unknown, code: Code, ...others: Code[]
): error is MySqlError & { readonly code: Code };
export function isMySqlError(
  error: unknown, ...codes: MySqlError['code'][]
): error is MySqlError;
export function isMySqlError(
  error: unknown, ...codes: MySqlError['code'][]
): error is MySqlError {
  return error instanceof MySqlError &&
    (codes.length === 0 || codes.includes(error.code));
}
