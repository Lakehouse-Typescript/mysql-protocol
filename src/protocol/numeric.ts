import { MySqlProtocolError } from '../errors.js';

/** Round to the precision the binary protocol stores before formatting a text result. */
export function toWireFloat(value: unknown, single: boolean, unsigned: boolean): number {
  if (typeof value !== 'number' && typeof value !== 'string' && typeof value !== 'bigint') {
    throw new TypeError('Floating-point values must be numbers or numeric strings');
  }
  if (typeof value === 'string' && value.trim().length === 0) {
    throw new TypeError('Floating-point values must contain a number');
  }
  const number = Number(value);
  if (!Number.isFinite(number)) {
    throw new RangeError('Floating-point values must be finite');
  }
  if (unsigned && number < 0) {
    throw new RangeError('Unsigned floating-point result cannot be negative');
  }
  const stored = single ? Math.fround(number) : number;
  if (!Number.isFinite(stored)) {
    throw new RangeError('FLOAT result exceeds the representable single-precision range');
  }
  return stored;
}

export function formatZeroFill(value: string, width: number): string {
  if (width > 255) {
    throw new MySqlProtocolError('Numeric zero-fill width exceeds the MySQL column limit');
  }
  if (value.startsWith('-')) {
    return `-${value.slice(1).padStart(Math.max(0, width - 1), '0')}`;
  }
  return value.padStart(width, '0');
}

/** MySQL's my_fcvt pads the shortest decimal that reads back as the same value. */
function formatFixedFloat(value: number, decimals: number): string {
  const [mantissa = '', exponent = '0'] = Math.abs(value).toExponential().split('e');
  const digits = mantissa.replace('.', '');
  const point = Number(exponent) + 1;
  if (digits.length - point <= decimals) {
    const whole = point <= 0 ? '0' : digits.slice(0, point).padEnd(point, '0');
    const fraction = point < 0 ? '0'.repeat(-point) + digits : digits.slice(point);
    return (value < 0 ? '-' : '') + whole + (decimals === 0 ? '' : '.' + fraction.padEnd(decimals, '0'));
  }

  return roundHalfEven(value, decimals, value.toFixed(decimals));
}

// MySQL rounds exact ties to even. Correct JavaScript's rounding only when
// the last digit went up to an odd number. For a nonnegative scale, multiplying
// by 2^(scale + 1) detects midpoints exactly because powers of five are odd.
function roundHalfEven(value: number, scale: number, rounded: string): string {
  const last = Number(rounded.at(-1));
  if (last % 2 === 0) {
    return rounded;
  }
  const magnitude = Math.abs(value);
  const tie = scale >= 0
    ? (magnitude * 2 ** (scale + 1)) % 2 === 1
    : magnitude % 10 ** -scale === 10 ** -scale / 2;
  return tie ? rounded.slice(0, -1) + String(last - 1) : rounded;
}

/** MySQL displays a FLOAT with six significant digits when the column has no fixed scale. */
function roundSinglePrecision(value: number): number {
  const rounded = value.toPrecision(6);
  const exponent = rounded.indexOf('e');
  if (exponent < 0) {
    const point = rounded.indexOf('.');
    return Number(roundHalfEven(value, point < 0 ? 0 : rounded.length - point - 1, rounded));
  }
  const scale = 5 - Number(rounded.slice(exponent + 1));
  return Number(roundHalfEven(value, scale, rounded.slice(0, exponent)) + rounded.slice(exponent));
}

export function formatFloat(value: number, decimals: number, singlePrecision: boolean): string {
  if (!Number.isFinite(value)) {
    return String(value);
  }
  if (decimals <= 30) {
    return formatFixedFloat(value, decimals);
  }

  const rounded = singlePrecision ? roundSinglePrecision(value) : value;
  if (rounded === 0) {
    return '0';
  }
  // In this range JavaScript and MySQL write the same digits.
  const magnitude = Math.abs(rounded);
  if (magnitude >= 1e-6 && magnitude < 1e15) {
    return String(rounded);
  }
  const sign = rounded < 0 ? '-' : '';
  const [mantissa = '', exponentText = '0'] = Math.abs(rounded).toExponential().split('e');
  const exponent = Number(exponentText);
  const digits = mantissa.replace('.', '');
  if (exponent < -15 || (exponent >= 15 && digits.length <= exponent + 1)) {
    return `${sign}${mantissa}e${exponent}`;
  }
  const point = exponent + 1;
  if (point <= 0) {
    return `${sign}0.${'0'.repeat(-point)}${digits}`;
  }
  if (point >= digits.length) {
    return `${sign}${digits.padEnd(point, '0')}`;
  }
  return `${sign}${digits.slice(0, point)}.${digits.slice(point)}`;
}
