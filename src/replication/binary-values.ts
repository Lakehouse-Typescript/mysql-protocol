import { MySqlProtocolError } from '../errors.js';

const digitsPerWord = 9;
/** Bytes that hold a group of 0 to 9 decimal digits. */
const bytesForDigits = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4] as const;

export function getBinaryDecimalLength(precision: number, scale: number): number {
  return getDigitsLength(precision - scale) + getDigitsLength(scale);
}

function getDigitsLength(digits: number): number {
  return Math.floor(digits / digitsPerWord) * 4 + (bytesForDigits[digits % digitsPerWord] ?? 0);
}

/** Reads the storage form of DECIMAL: groups of nine digits, with the sign in the first bit. */
export function readBinaryDecimal(data: Buffer, precision: number, scale: number): string {
  const integerDigits = precision - scale;
  const length = getBinaryDecimalLength(precision, scale);
  if (integerDigits < 0 || length === 0 || data.length < length) throw new MySqlProtocolError('DECIMAL value is malformed');
  const bytes = Buffer.from(data.subarray(0, length));
  const negative = ((bytes[0] ?? 0) & 0x80) === 0;
  bytes[0] = (bytes[0] ?? 0) ^ 0x80;
  if (negative) for (let index = 0; index < length; index += 1) bytes[index] = (bytes[index] ?? 0) ^ 0xff;

  let position = 0;
  const readDigits = (count: number): string => {
    if (count === 0) return '';
    const size = bytesForDigits[count] ?? 4;
    const digits = String(bytes.readUIntBE(position, size)).padStart(count, '0');
    position += size;
    return digits;
  };
  let integer = readDigits(integerDigits % digitsPerWord);
  for (let left = Math.floor(integerDigits / digitsPerWord); left > 0; left -= 1) integer += readDigits(digitsPerWord);
  let fraction = '';
  for (let left = Math.floor(scale / digitsPerWord); left > 0; left -= 1) fraction += readDigits(digitsPerWord);
  fraction += readDigits(scale % digitsPerWord);
  const text = (integer.replace(/^0+/, '') || '0') + (scale === 0 ? '' : `.${fraction}`);
  return negative ? `-${text}` : text;
}

/** Formats a date and time that MySQL packed into bits. `fraction` counts units of the last digit in `digits`. */
export function formatPackedDateTime(packed: bigint, fraction: number, digits: number): string {
  const time = Number(packed & 0x1_ffffn);
  const date = Number(packed >> 17n);
  const yearMonth = date >> 5;
  return `${pad(Math.floor(yearMonth / 13), 4)}-${pad(yearMonth % 13, 2)}-${pad(date & 0x1f, 2)} ` +
    `${pad(time >> 12, 2)}:${pad((time >> 6) & 0x3f, 2)}:${pad(time & 0x3f, 2)}${formatFraction(fraction, digits)}`;
}

export function formatPackedTime(negative: boolean, packed: number, fraction: number, digits: number): string {
  return `${negative ? '-' : ''}${pad((packed >> 12) & 0x3ff, 2)}:${pad((packed >> 6) & 0x3f, 2)}:${pad(packed & 0x3f, 2)}${formatFraction(fraction, digits)}`;
}

export function formatUnixTime(seconds: number, fraction: number, digits: number): string {
  if (seconds === 0 && fraction === 0) return `0000-00-00 00:00:00${formatFraction(0, digits)}`;
  return new Date(seconds * 1000).toISOString().slice(0, 19).replace('T', ' ') + formatFraction(fraction, digits);
}

export function formatFraction(fraction: number, digits: number): string {
  return digits === 0 ? '' : `.${pad(fraction, digits)}`;
}

export function pad(value: number, length: number): string {
  return String(value).padStart(length, '0');
}
