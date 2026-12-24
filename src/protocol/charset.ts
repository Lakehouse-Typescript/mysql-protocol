import { TextDecoder } from 'node:util';
import { MySqlProtocolError } from '../errors.js';

export type MySqlCharacterEncoding = 'utf8mb3' | 'utf8mb4' | 'latin1' | 'ascii';

export const MYSQL_ASCII_COLLATION_ID = 11;
export const MYSQL_BINARY_COLLATION_ID = 63;
export const MYSQL_UTF8MB4_BINARY_COLLATION_ID = 46;

type MySqlCharacterSetCollation = {
  readonly collationName: string;
  readonly characterSetName: string;
};

const collationDefinitions: readonly (readonly [number, string, MySqlCharacterEncoding])[] = [
  [5, 'latin1_german1_ci', 'latin1'],
  [8, 'latin1_swedish_ci', 'latin1'],
  [MYSQL_ASCII_COLLATION_ID, 'ascii_general_ci', 'ascii'],
  [15, 'latin1_danish_ci', 'latin1'],
  [31, 'latin1_german2_ci', 'latin1'],
  [33, 'utf8mb3_general_ci', 'utf8mb3'],
  [45, 'utf8mb4_general_ci', 'utf8mb4'],
  [MYSQL_UTF8MB4_BINARY_COLLATION_ID, 'utf8mb4_bin', 'utf8mb4'],
  [47, 'latin1_bin', 'latin1'],
  [48, 'latin1_general_ci', 'latin1'],
  [49, 'latin1_general_cs', 'latin1'],
  [65, 'ascii_bin', 'ascii'],
  [76, 'utf8mb3_tolower_ci', 'utf8mb3'],
  [83, 'utf8mb3_bin', 'utf8mb3'],
  [94, 'latin1_spanish_ci', 'latin1'],
  [192, 'utf8mb3_unicode_ci', 'utf8mb3'],
  [193, 'utf8mb3_icelandic_ci', 'utf8mb3'],
  [194, 'utf8mb3_latvian_ci', 'utf8mb3'],
  [195, 'utf8mb3_romanian_ci', 'utf8mb3'],
  [196, 'utf8mb3_slovenian_ci', 'utf8mb3'],
  [197, 'utf8mb3_polish_ci', 'utf8mb3'],
  [198, 'utf8mb3_estonian_ci', 'utf8mb3'],
  [199, 'utf8mb3_spanish_ci', 'utf8mb3'],
  [200, 'utf8mb3_swedish_ci', 'utf8mb3'],
  [201, 'utf8mb3_turkish_ci', 'utf8mb3'],
  [202, 'utf8mb3_czech_ci', 'utf8mb3'],
  [203, 'utf8mb3_danish_ci', 'utf8mb3'],
  [204, 'utf8mb3_lithuanian_ci', 'utf8mb3'],
  [205, 'utf8mb3_slovak_ci', 'utf8mb3'],
  [206, 'utf8mb3_spanish2_ci', 'utf8mb3'],
  [207, 'utf8mb3_roman_ci', 'utf8mb3'],
  [208, 'utf8mb3_persian_ci', 'utf8mb3'],
  [209, 'utf8mb3_esperanto_ci', 'utf8mb3'],
  [210, 'utf8mb3_hungarian_ci', 'utf8mb3'],
  [211, 'utf8mb3_sinhala_ci', 'utf8mb3'],
  [212, 'utf8mb3_german2_ci', 'utf8mb3'],
  [213, 'utf8mb3_croatian_ci', 'utf8mb3'],
  [214, 'utf8mb3_unicode_520_ci', 'utf8mb3'],
  [215, 'utf8mb3_vietnamese_ci', 'utf8mb3'],
  [223, 'utf8mb3_general_mysql500_ci', 'utf8mb3'],
  [224, 'utf8mb4_unicode_ci', 'utf8mb4'],
  [225, 'utf8mb4_icelandic_ci', 'utf8mb4'],
  [226, 'utf8mb4_latvian_ci', 'utf8mb4'],
  [227, 'utf8mb4_romanian_ci', 'utf8mb4'],
  [228, 'utf8mb4_slovenian_ci', 'utf8mb4'],
  [229, 'utf8mb4_polish_ci', 'utf8mb4'],
  [230, 'utf8mb4_estonian_ci', 'utf8mb4'],
  [231, 'utf8mb4_spanish_ci', 'utf8mb4'],
  [232, 'utf8mb4_swedish_ci', 'utf8mb4'],
  [233, 'utf8mb4_turkish_ci', 'utf8mb4'],
  [234, 'utf8mb4_czech_ci', 'utf8mb4'],
  [235, 'utf8mb4_danish_ci', 'utf8mb4'],
  [236, 'utf8mb4_lithuanian_ci', 'utf8mb4'],
  [237, 'utf8mb4_slovak_ci', 'utf8mb4'],
  [238, 'utf8mb4_spanish2_ci', 'utf8mb4'],
  [239, 'utf8mb4_roman_ci', 'utf8mb4'],
  [240, 'utf8mb4_persian_ci', 'utf8mb4'],
  [241, 'utf8mb4_esperanto_ci', 'utf8mb4'],
  [242, 'utf8mb4_hungarian_ci', 'utf8mb4'],
  [243, 'utf8mb4_sinhala_ci', 'utf8mb4'],
  [244, 'utf8mb4_german2_ci', 'utf8mb4'],
  [245, 'utf8mb4_croatian_ci', 'utf8mb4'],
  [246, 'utf8mb4_unicode_520_ci', 'utf8mb4'],
  [247, 'utf8mb4_vietnamese_ci', 'utf8mb4'],
  [255, 'utf8mb4_0900_ai_ci', 'utf8mb4'],
  [256, 'utf8mb4_de_pb_0900_ai_ci', 'utf8mb4'],
  [257, 'utf8mb4_is_0900_ai_ci', 'utf8mb4'],
  [258, 'utf8mb4_lv_0900_ai_ci', 'utf8mb4'],
  [259, 'utf8mb4_ro_0900_ai_ci', 'utf8mb4'],
  [260, 'utf8mb4_sl_0900_ai_ci', 'utf8mb4'],
  [261, 'utf8mb4_pl_0900_ai_ci', 'utf8mb4'],
  [262, 'utf8mb4_et_0900_ai_ci', 'utf8mb4'],
  [263, 'utf8mb4_es_0900_ai_ci', 'utf8mb4'],
  [264, 'utf8mb4_sv_0900_ai_ci', 'utf8mb4'],
  [265, 'utf8mb4_tr_0900_ai_ci', 'utf8mb4'],
  [266, 'utf8mb4_cs_0900_ai_ci', 'utf8mb4'],
  [267, 'utf8mb4_da_0900_ai_ci', 'utf8mb4'],
  [268, 'utf8mb4_lt_0900_ai_ci', 'utf8mb4'],
  [269, 'utf8mb4_sk_0900_ai_ci', 'utf8mb4'],
  [270, 'utf8mb4_es_trad_0900_ai_ci', 'utf8mb4'],
  [271, 'utf8mb4_la_0900_ai_ci', 'utf8mb4'],
  [273, 'utf8mb4_eo_0900_ai_ci', 'utf8mb4'],
  [274, 'utf8mb4_hu_0900_ai_ci', 'utf8mb4'],
  [275, 'utf8mb4_hr_0900_ai_ci', 'utf8mb4'],
  [277, 'utf8mb4_vi_0900_ai_ci', 'utf8mb4'],
  [278, 'utf8mb4_0900_as_cs', 'utf8mb4'],
  [279, 'utf8mb4_de_pb_0900_as_cs', 'utf8mb4'],
  [280, 'utf8mb4_is_0900_as_cs', 'utf8mb4'],
  [281, 'utf8mb4_lv_0900_as_cs', 'utf8mb4'],
  [282, 'utf8mb4_ro_0900_as_cs', 'utf8mb4'],
  [283, 'utf8mb4_sl_0900_as_cs', 'utf8mb4'],
  [284, 'utf8mb4_pl_0900_as_cs', 'utf8mb4'],
  [285, 'utf8mb4_et_0900_as_cs', 'utf8mb4'],
  [286, 'utf8mb4_es_0900_as_cs', 'utf8mb4'],
  [287, 'utf8mb4_sv_0900_as_cs', 'utf8mb4'],
  [288, 'utf8mb4_tr_0900_as_cs', 'utf8mb4'],
  [289, 'utf8mb4_cs_0900_as_cs', 'utf8mb4'],
  [290, 'utf8mb4_da_0900_as_cs', 'utf8mb4'],
  [291, 'utf8mb4_lt_0900_as_cs', 'utf8mb4'],
  [292, 'utf8mb4_sk_0900_as_cs', 'utf8mb4'],
  [293, 'utf8mb4_es_trad_0900_as_cs', 'utf8mb4'],
  [294, 'utf8mb4_la_0900_as_cs', 'utf8mb4'],
  [296, 'utf8mb4_eo_0900_as_cs', 'utf8mb4'],
  [297, 'utf8mb4_hu_0900_as_cs', 'utf8mb4'],
  [298, 'utf8mb4_hr_0900_as_cs', 'utf8mb4'],
  [300, 'utf8mb4_vi_0900_as_cs', 'utf8mb4'],
  [303, 'utf8mb4_ja_0900_as_cs', 'utf8mb4'],
  [304, 'utf8mb4_ja_0900_as_cs_ks', 'utf8mb4'],
  [305, 'utf8mb4_0900_as_ci', 'utf8mb4'],
  [306, 'utf8mb4_ru_0900_ai_ci', 'utf8mb4'],
  [307, 'utf8mb4_ru_0900_as_cs', 'utf8mb4'],
  [308, 'utf8mb4_zh_0900_as_cs', 'utf8mb4'],
  [309, 'utf8mb4_0900_bin', 'utf8mb4'],
  [310, 'utf8mb4_nb_0900_ai_ci', 'utf8mb4'],
  [311, 'utf8mb4_nb_0900_as_cs', 'utf8mb4'],
  [312, 'utf8mb4_nn_0900_ai_ci', 'utf8mb4'],
  [313, 'utf8mb4_nn_0900_as_cs', 'utf8mb4'],
  [314, 'utf8mb4_sr_latn_0900_ai_ci', 'utf8mb4'],
  [315, 'utf8mb4_sr_latn_0900_as_cs', 'utf8mb4'],
  [316, 'utf8mb4_bs_0900_ai_ci', 'utf8mb4'],
  [317, 'utf8mb4_bs_0900_as_cs', 'utf8mb4'],
  [318, 'utf8mb4_bg_0900_ai_ci', 'utf8mb4'],
  [319, 'utf8mb4_bg_0900_as_cs', 'utf8mb4'],
  [320, 'utf8mb4_gl_0900_ai_ci', 'utf8mb4'],
  [321, 'utf8mb4_gl_0900_as_cs', 'utf8mb4'],
  [322, 'utf8mb4_mn_cyrl_0900_ai_ci', 'utf8mb4'],
  [323, 'utf8mb4_mn_cyrl_0900_as_cs', 'utf8mb4'],
];

const collationById = new Map<number, { readonly encoding: MySqlCharacterEncoding; readonly collation: MySqlCharacterSetCollation }>();
const collationIdByName = new Map<string, number>();
for (const [id, name, encoding] of collationDefinitions) {
  const collationName = encoding === 'utf8mb3' ? name.replace(/^utf8mb3_/, 'utf8_') : name;
  const characterSetName = encoding === 'utf8mb3' ? 'utf8' : encoding;
  collationById.set(id, { encoding, collation: { collationName, characterSetName } });
  collationIdByName.set(name, id);
  collationIdByName.set(collationName, id);
}

const mariaDbUca1400Tailorings: readonly (string | undefined)[] = [
  '',
  'icelandic',
  'latvian',
  'romanian',
  'slovenian',
  'polish',
  'estonian',
  'spanish',
  'swedish',
  'turkish',
  'czech',
  'danish',
  'lithuanian',
  'slovak',
  'spanish2',
  'roman',
  'persian',
  'esperanto',
  'hungarian',
  'sinhala',
  'german2',
  undefined,
  undefined,
  'vietnamese',
  'croatian',
  undefined,
];

for (const [charsetId, encoding] of [[0, 'utf8mb3'], [1, 'utf8mb4']] as const) {
  const characterSetName = encoding === 'utf8mb3' ? 'utf8' : 'utf8mb4';
  const collationCharacterSetName = encoding;
  for (let tailoringId = 0; tailoringId < mariaDbUca1400Tailorings.length; tailoringId += 1) {
    const tailoring = mariaDbUca1400Tailorings[tailoringId];
    if (tailoring === undefined) continue;
    for (const noPad of [false, true]) {
      for (const accentSensitive of [false, true]) {
        for (const caseSensitive of [false, true]) {
          const id = 2048 + (charsetId << 8) + (tailoringId << 3)
            + (noPad ? 4 : 0) + (accentSensitive ? 2 : 0) + (caseSensitive ? 1 : 0);
          const suffix = `${tailoring === '' ? '' : `_${tailoring}`}${noPad ? '_nopad' : ''}`
            + `_${accentSensitive ? 'as' : 'ai'}_${caseSensitive ? 'cs' : 'ci'}`;
          const collationName = `${collationCharacterSetName}_uca1400${suffix}`;
          collationById.set(id, { encoding, collation: { collationName, characterSetName } });
          collationIdByName.set(collationName, id);
          if (encoding === 'utf8mb3') {
            collationIdByName.set(collationName.replace(/^utf8mb3_/, 'utf8_'), id);
          }
        }
      }
    }
  }
}

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
/**
 * Characters of the bytes 0x80 to 0x9f in Windows-1252, which MySQL calls latin1. All other bytes equal their code point.
 * Not taken from TextDecoder, because that of Node.js 22 and 24.0 reads these bytes as control characters.
 */
const latin1SpecialCharacters = '\u20ac\x81\u201a\u0192\u201e\u2026\u2020\u2021\u02c6\u2030\u0160\u2039\u0152\x8d\u017d\x8f' +
  '\x90\u2018\u2019\u201c\u201d\u2022\u2013\u2014\u02dc\u2122\u0161\u203a\u0153\x9d\u017e\u0178';
const latin1CodePointToByte = new Map<number, number>(Array.from({ length: 256 }, (_, byte) =>
  [latin1SpecialCharacters.codePointAt(byte - 0x80) ?? byte, byte]));

/**
 * JSON for a session of the given character set, which is what MySQL uses for it. Where MySQL would replace characters that the
 * character set lacks, escapes keep them. They are the same bytes in every character set.
 */
export function toSessionJson(json: string, characterSet: number): string {
  return getMySqlCharacterEncoding(characterSet) === 'utf8mb4'
    ? json
    : json.replace(/[^\x00-\x7f]/g, (unit) => `\\u${unit.charCodeAt(0).toString(16).padStart(4, '0')}`);
}

/** Decodes Windows-1252 text. */
export function decodeLatin1(bytes: Buffer, start: number, end: number): string {
  const text = bytes.toString('latin1', start, end);
  return latin1Special.test(text)
    ? text.replace(latin1Specials, (character) => latin1SpecialCharacters[character.charCodeAt(0) - 0x80] ?? character)
    : text;
}

const latin1Special = /[\x80-\x9f]/;
const latin1Specials = /[\x80-\x9f]/g;
/** Characters whose Windows-1252 byte, which MySQL calls latin1, equals their code point. */
const latin1SameAsUnicode = /^[\x00-\x7f\xa0-\xff]*$/;
const surrogate = /[\ud800-\udfff]/;

export function isSupportedMySqlCharacterSet(characterSet: number): boolean {
  return Number.isInteger(characterSet) && characterSet >= 0 && collationById.has(characterSet);
}

export function getMySqlCharacterEncoding(characterSet: number): MySqlCharacterEncoding {
  const collation = collationById.get(characterSet);
  if (collation === undefined) throw new RangeError(`Unsupported MySQL character set collation ID ${characterSet}`);
  return collation.encoding;
}

export function getMySqlCharacterSetCollation(characterSet: number): MySqlCharacterSetCollation {
  const collation = collationById.get(characterSet)?.collation;
  if (collation === undefined) throw new RangeError(`Unsupported MySQL character set collation ID ${characterSet}`);
  return collation;
}

/** Returns a collation that stands for a character set the server names, such as `utf8mb4`, if this package knows it. */
export function getCollationIdOfCharacterSet(characterSetName: string): number | undefined {
  switch (characterSetName.toLowerCase()) {
    case 'utf8mb4': return 45;
    case 'utf8':
    case 'utf8mb3': return 33;
    case 'latin1': return 8;
    case 'ascii': return MYSQL_ASCII_COLLATION_ID;
    default: return undefined;
  }
}

export function getMySqlBinaryCollationId(characterSet: number): number {
  const definition = collationById.get(characterSet);
  if (definition === undefined) {
    throw new RangeError(`Unsupported MySQL character set collation ID ${characterSet}`);
  }
  if (definition.encoding === 'latin1') return 47;
  if (definition.encoding === 'ascii') return 65;
  if (definition.encoding === 'utf8mb3') return 83;
  return definition.collation.collationName.startsWith('utf8mb4_0900_') ? 309 : MYSQL_UTF8MB4_BINARY_COLLATION_ID;
}

export function getMySqlCharacterSetCollationId(
  collationName: string,
  encoding?: MySqlCharacterEncoding,
): number | undefined {
  const normalizedName = collationName.toLowerCase();
  const knownCollationId = collationIdByName.get(normalizedName);
  if (knownCollationId !== undefined) return knownCollationId;

  const match = /^(?:(utf8mb3|utf8mb4|utf8)_)?uca1400(?:_([a-z0-9]+))?(_nopad)?_(ai|as)_(ci|cs)$/.exec(normalizedName);
  if (match === null) return undefined;
  const namedEncoding = match[1] === 'utf8mb4'
    ? 'utf8mb4'
    : match[1] === 'utf8' || match[1] === 'utf8mb3'
      ? 'utf8mb3'
      : undefined;
  const selectedEncoding = namedEncoding ?? encoding ?? 'utf8mb4';
  if (encoding !== undefined && namedEncoding !== undefined && namedEncoding !== encoding) return undefined;
  if (selectedEncoding !== 'utf8mb3' && selectedEncoding !== 'utf8mb4') return undefined;

  const tailoringId = mariaDbUca1400Tailorings.indexOf(match[2] ?? '');
  if (tailoringId < 0 || mariaDbUca1400Tailorings[tailoringId] === undefined) return undefined;
  const charsetId = selectedEncoding === 'utf8mb3' ? 0 : 1;
  const noPad = match[3] === '_nopad';
  const accentSensitive = match[4] === 'as';
  const caseSensitive = match[5] === 'cs';
  return 2048 + (charsetId << 8) + (tailoringId << 3)
    + (noPad ? 4 : 0) + (accentSensitive ? 2 : 0) + (caseSensitive ? 1 : 0);
}

export function encodeMySqlString(value: string, characterSet: number): Buffer {
  const encoding = getMySqlCharacterEncoding(characterSet);
  if (encoding === 'latin1') {
    if (latin1SameAsUnicode.test(value)) return Buffer.from(value, 'latin1');
    const bytes = Buffer.allocUnsafe(value.length);
    let index = 0;
    for (const character of value) {
      const codePoint = character.codePointAt(0);
      const byte = codePoint === undefined ? undefined : latin1CodePointToByte.get(codePoint);
      if (byte === undefined) {
        throw new RangeError(`String contains a character that MySQL latin1 cannot encode: U+${(codePoint ?? 0).toString(16).toUpperCase()}`);
      }
      bytes[index++] = byte;
    }
    return bytes;
  }

  if (encoding === 'ascii' && !/^[\x00-\x7f]*$/.test(value)) {
    throw new RangeError('String contains a character that MySQL ascii cannot encode');
  }
  if (!value.isWellFormed()) {
    throw new RangeError('String contains an unpaired surrogate that UTF-8 cannot encode');
  }
  if (encoding === 'utf8mb3' && surrogate.test(value)) {
    throw new RangeError('String contains a supplementary character that MySQL utf8mb3 cannot encode');
  }
  return Buffer.from(value, 'utf8');
}

/** Encodes text for people to read, such as an error message. A character the encoding lacks becomes `?`. */
export function encodeMySqlStringLossy(value: string, characterSet: number): Buffer {
  const encoding = getMySqlCharacterEncoding(characterSet);
  const text = value.toWellFormed();
  if (encoding === 'utf8mb4') return Buffer.from(text, 'utf8');
  if (encoding === 'ascii') return Buffer.from(text.replace(/[^\x00-\x7f]/gu, '?'), 'latin1');
  if (encoding === 'utf8mb3') return Buffer.from(text.replace(/[\u{10000}-\u{10ffff}]/gu, '?'), 'utf8');
  return encodeMySqlString(text.replace(/[^\x00-\x7f\xa0-\xff]/gu, (character) =>
    latin1CodePointToByte.has(character.codePointAt(0) ?? 0) ? character : '?'), characterSet);
}

/** Decodes text for people to read, such as an error message or a column name. Invalid bytes become U+FFFD. */
export function decodeMySqlStringLossy(value: Uint8Array, characterSet: number): string {
  return getMySqlCharacterEncoding(characterSet) === 'latin1'
    ? decodeMySqlString(value, characterSet)
    : Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString('utf8');
}

export function decodeMySqlString(value: Uint8Array, characterSet: number): string {
  const encoding = getMySqlCharacterEncoding(characterSet);
  return decodeMySqlStringWithEncoding(value, encoding);
}

export function decodeMySqlBinlogQuery(value: Uint8Array, characterSet: number): string {
  return decodeMySqlStringWithEncoding(value, getMySqlCharacterEncoding(characterSet));
}

function decodeMySqlStringWithEncoding(value: Uint8Array, encoding: MySqlCharacterEncoding): string {
  const bytes = Buffer.isBuffer(value) ? value : Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  if (encoding === 'latin1') return decodeLatin1(bytes, 0, bytes.length);
  return decodeUtf8(bytes, 0, bytes.length, encoding === 'utf8mb3');
}

/** Decodes part of a buffer, and rejects invalid bytes instead of replacing them. */
export function decodeUtf8(bytes: Buffer, start: number, end: number, threeByteOnly = false): string {
  const decoded = bytes.toString('utf8', start, end);
  // The fast decoder writes U+FFFD for an invalid byte, but the text can contain that character itself.
  if (decoded.includes('\ufffd')) {
    try {
      utf8Decoder.decode(bytes.subarray(start, end));
    } catch (cause) {
      throw new MySqlProtocolError('MySQL string contains invalid UTF-8 bytes', { cause });
    }
  }
  if (threeByteOnly && surrogate.test(decoded)) {
    throw new MySqlProtocolError('MySQL utf8mb3 string contains a supplementary character');
  }
  return decoded;
}
