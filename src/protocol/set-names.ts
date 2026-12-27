import { MySqlError } from '../errors.js';
import { getMySqlCharacterEncoding, getMySqlCharacterSetCollationId } from './charset.js';

/**
 * Whether a statement could change session settings such as the character set, the default database or the SQL mode. It answers
 * without reading all of a long text, and says yes when in doubt.
 */
export function mayChangeSession(sql: string, multiStatements: boolean): boolean {
  if (multiStatements) return /\b(?:set|use|execute)\b|\/\*M?!/i.test(sql);
  // EXECUTE runs a statement that this one does not show.
  return ['', 'SET', 'USE', 'EXECUTE'].includes(readFirstWord(sql));
}

/** Whether a statement could select another default database. Says yes when in doubt. */
export function maySelectDatabase(sql: string, multiStatements: boolean): boolean {
  const word = multiStatements ? '' : readFirstWord(sql);
  return word === 'USE' || (word === '' && /\buse\b/i.test(sql));
}

/** Returns the first word in capitals, or nothing when the statement starts with something else, such as an executable comment. */
function readFirstWord(sql: string): string {
  const keyword = /[a-z]*/iy;
  keyword.lastIndex = skipCommentsAndSpace(sql);
  return keyword.exec(sql)?.[0].toUpperCase() ?? '';
}

/** Returns where the first word of a statement starts. An executable comment counts as a word. */
function skipCommentsAndSpace(sql: string): number {
  let position = 0;
  for (;;) {
    while (sql[position] === ' ' || /[\s(]/.test(sql[position] ?? '')) position += 1;
    let end: number;
    if (sql.startsWith('/*', position)) {
      // Executable comments can contain the first statement keyword.
      if (sql[position + 2] === '!' || sql.startsWith('M!', position + 2)) return position;
      end = sql.indexOf('*/', position + 2) + 2;
      if (end === 1) return sql.length;
    } else if (sql[position] === '#' || (sql.startsWith('--', position) && /^\s?$/.test(sql[position + 2] ?? ''))) {
      end = sql.indexOf('\n', position) + 1;
      if (end === 0) return sql.length;
    } else {
      return position;
    }
    position = end;
  }
}

export function parseSetNamesCharacterSets(
  sql: string,
  initialCharacterSet: number,
  defaultCharacterSet: number | undefined,
  serverVersion: string,
): readonly number[] {
  const mariaDb = /MariaDB|-maria-/i.test(serverVersion);
  const state: SqlTokenState = {
    mariaDb,
    serverVersionId: getSqlServerVersionId(serverVersion, mariaDb),
  };
  const resultCharacterSets: number[] = [];
  let characterSet = initialCharacterSet;
  let position = 0;
  let statementTokenCount = 0;
  let routineDefinition = false;
  const statementPrefix: string[] = [];

  const finishStatement = (): void => {
    if (statementTokenCount === 0) return;
    if (resultCharacterSets.length === 0 && isRoutineDefinition(statementPrefix)) {
      routineDefinition = true;
    }
    if (!routineDefinition) {
      try {
        const requestedCharacterSet = parseCharacterSetStatement(
          statementPrefix,
          defaultCharacterSet,
          serverVersion,
          state,
        );
        if (requestedCharacterSet !== undefined) characterSet = requestedCharacterSet;
      } catch (cause) {
        if (resultCharacterSets.length === 0 || !(cause instanceof MySqlError)) throw cause;
      }
    }
    resultCharacterSets.push(characterSet);
    statementTokenCount = 0;
    statementPrefix.length = 0;
  };

  for (;;) {
    const token = readSqlToken(sql, position, state);
    if (token === undefined) break;
    position = token.nextPosition;
    if (token.value === ';') {
      finishStatement();
    } else {
      statementTokenCount += 1;
      if (statementPrefix.length < 6) statementPrefix.push(token.value);
    }
  }
  finishStatement();
  return Object.freeze(resultCharacterSets);
}

function isRoutineDefinition(tokens: readonly string[]): boolean {
  return tokens[0]?.toUpperCase() === 'CREATE' &&
    tokens.some((token) => ['PROCEDURE', 'FUNCTION', 'TRIGGER', 'EVENT'].includes(token.toUpperCase()));
}

interface SqlTokenState {
  readonly mariaDb: boolean;
  readonly serverVersionId: number | undefined;
  activeCommentEnd?: number;
}

function parseCharacterSetStatement(
  tokens: readonly string[],
  defaultCharacterSet: number | undefined,
  serverVersion: string,
  state: SqlTokenState,
): number | undefined {
  if (tokens[0]?.toUpperCase() !== 'SET') return undefined;
  const operation = tokens[1]?.toUpperCase();
  let characterSetToken: string | undefined;
  let collationName: string | undefined;

  if (operation === 'NAMES') {
    if (tokens.length === 3) {
      characterSetToken = tokens[2];
    } else if (tokens.length === 5 && tokens[3]?.toUpperCase() === 'COLLATE') {
      characterSetToken = tokens[2];
      collationName = tokens[4];
    } else {
      return undefined;
    }
  } else if (operation === 'CHARACTER' && tokens[2]?.toUpperCase() === 'SET' && tokens.length === 4) {
    characterSetToken = tokens[3];
  } else {
    return undefined;
  }

  if (characterSetToken === undefined) return undefined;
  const requestedCharacterSet = characterSetToken.toLowerCase();
  if (requestedCharacterSet === 'default') {
    return operation === 'NAMES' && collationName === undefined
      ? defaultCharacterSet
      : undefined;
  }

  const requestedEncoding = requestedCharacterSet === 'utf8' || requestedCharacterSet === 'utf8mb3'
    ? 'utf8mb3'
    : requestedCharacterSet === 'utf8mb4' || requestedCharacterSet === 'latin1' || requestedCharacterSet === 'ascii'
      ? requestedCharacterSet
      : undefined;
  if (requestedEncoding === undefined) {
    throw new MySqlError(`MySQL character set '${characterSetToken}' is not supported`, { code: 'ER_UNKNOWN_CHARACTER_SET' });
  }

  if (collationName !== undefined) {
    const characterSet = getMySqlCharacterSetCollationId(collationName, requestedEncoding);
    if (characterSet === undefined) {
      throw new MySqlError(`Unknown MySQL collation '${collationName}'`, { code: 'ER_UNKNOWN_COLLATION' });
    }
    if (getMySqlCharacterEncoding(characterSet) !== requestedEncoding) {
      throw new MySqlError(`Collation '${collationName}' is not valid for character set '${characterSetToken}'`, {
        code: 'ER_COLLATION_CHARSET_MISMATCH',
      });
    }
    return characterSet;
  }

  if (state.mariaDb && (state.serverVersionId ?? 0) >= 110_500) {
    const defaultCollation = getMySqlCharacterSetCollationId('uca1400_ai_ci', requestedEncoding);
    if (defaultCollation !== undefined) return defaultCollation;
  }

  if (requestedEncoding === 'utf8mb3') return 33;
  if (requestedEncoding === 'latin1') return 8;
  if (requestedEncoding === 'ascii') return 11;
  return isMySql8OrNewer(serverVersion) ? 255 : 45;
}

function readSqlToken(
  sql: string,
  start: number,
  state: SqlTokenState,
): { readonly value: string; readonly nextPosition: number } | undefined {
  let position = start;
  for (;;) {
    const commentEnd = state.activeCommentEnd ?? sql.length;
    while (position < commentEnd && /\s/.test(sql[position] ?? '')) position += 1;
    if (state.activeCommentEnd !== undefined && position >= state.activeCommentEnd) {
      position = state.activeCommentEnd + 2;
      delete state.activeCommentEnd;
      continue;
    }
    if (sql[position] === '#') {
      while (position < sql.length && position < (state.activeCommentEnd ?? sql.length) &&
        sql[position] !== '\n' && sql[position] !== '\r') position += 1;
      continue;
    }
    if (sql.startsWith('/*', position)) {
      const end = sql.indexOf('*/', position + 2);
      if (end < 0) return undefined;
      const bodyStart = getExecutableCommentBodyStart(sql, position, end, state);
      if (bodyStart === undefined) {
        position = end + 2;
      } else {
        state.activeCommentEnd = end;
        position = bodyStart;
      }
      continue;
    }
    if (sql.startsWith('--', position) && (sql[position + 2] === undefined || /[\s\x00-\x20]/.test(sql[position + 2] ?? ''))) {
      while (position < sql.length && position < (state.activeCommentEnd ?? sql.length) &&
        sql[position] !== '\n' && sql[position] !== '\r') position += 1;
      continue;
    }
    break;
  }

  if (position >= sql.length) return undefined;
  const tokenEnd = state.activeCommentEnd ?? sql.length;
  const first = sql[position];
  if (first === ';') return { value: ';', nextPosition: position + 1 };
  if (first === '\'' || first === '"' || first === '`') {
    let value = '';
    let end = position + 1;
    while (end < tokenEnd) {
      const character = sql[end];
      if (character === '\\' && first !== '`' && end + 1 < tokenEnd) {
        value += sql[end + 1];
        end += 2;
      } else if (character === first) {
        if (sql[end + 1] === first && end + 1 < tokenEnd) {
          value += first;
          end += 2;
        } else {
          return { value, nextPosition: end + 1 };
        }
      } else {
        value += character;
        end += 1;
      }
    }
    return { value: '', nextPosition: tokenEnd };
  }
  let end = position;
  while (end < tokenEnd && !/[\s;]/.test(sql[end] ?? '') && !sql.startsWith('/*', end) && sql[end] !== '#') end += 1;
  if (end === position) return { value: sql[position] ?? '', nextPosition: position + 1 };
  return { value: sql.slice(position, end), nextPosition: end };
}

function getExecutableCommentBodyStart(
  sql: string,
  commentStart: number,
  commentEnd: number,
  state: SqlTokenState,
): number | undefined {
  const mariaDbComment = sql.startsWith('/*M!', commentStart);
  if (mariaDbComment ? !state.mariaDb : !sql.startsWith('/*!', commentStart)) {
    return undefined;
  }

  const versionStart = commentStart + (mariaDbComment ? 4 : 3);
  if (!isAsciiDigit(sql[versionStart])) {
    return versionStart;
  }

  let digitCount = 0;
  while (isAsciiDigit(sql[versionStart + digitCount])) digitCount += 1;
  if (digitCount < 5 || state.serverVersionId === undefined) {
    return undefined;
  }

  const versionLength = digitCount >= 6 && /\s/.test(sql[versionStart + 6] ?? '') ? 6 : 5;
  const minimumVersion = Number(sql.slice(versionStart, versionStart + versionLength));
  if (!mariaDbComment && state.mariaDb && minimumVersion >= 50_700 && minimumVersion <= 99_999) {
    return undefined;
  }
  return minimumVersion <= state.serverVersionId && versionStart + versionLength <= commentEnd
    ? versionStart + versionLength
    : undefined;
}

function getSqlServerVersionId(serverVersion: string, mariaDb: boolean): number | undefined {
  const versionString = mariaDb
    ? serverVersion.replace(/^5\.5\.5-(?=\d+\.\d+)/i, '')
    : serverVersion;
  const match = /(\d+)\.(\d+)(?:\.(\d+))?/.exec(versionString);
  if (match === null) return undefined;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  const patch = Number(match[3] ?? 0);
  if ([major, minor, patch].some((part) => !Number.isSafeInteger(part) || part < 0 || part >= 100)) {
    return undefined;
  }
  return major * 10_000 + minor * 100 + patch;
}

function isAsciiDigit(value: string | undefined): boolean {
  return value !== undefined && value >= '0' && value <= '9';
}

function isMySql8OrNewer(serverVersion: string): boolean {
  if (/mariadb/i.test(serverVersion)) return false;
  const version = /(?:^|\D)(\d+)\.(\d+)\.(\d+)/.exec(serverVersion);
  if (version === null) return false;
  return Number(version[1]) >= 8;
}
