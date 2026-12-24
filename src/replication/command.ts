import { BufferWriter } from '../protocol/codec.js';
import { encodeMySqlString } from '../protocol/charset.js';
import { MySqlCommand } from '../protocol/messages.js';
import { encodeGtidSet } from './gtid.js';

const binlogDumpNonBlock = 0x0001;
const binlogThroughGtid = 0x0004;

export interface MySqlBinlogReplicationOptions {
  /** A number no other replica of this source uses. */
  readonly serverId: number;
  /** Binary log file to start in, such as `mysql-bin.000001`. */
  readonly fileName?: string | undefined;
  /** Byte position in that file. Default: 4, its start. */
  readonly position?: number | bigint | undefined;
  /** Transactions you already have, such as `24bc7850-2c16-11e6-a073-0242ac110002:1-12`. The source sends the others. */
  readonly gtidSet?: string | undefined;
  /** Ends the stream at the end of the log instead of waiting for new events. */
  readonly nonBlocking?: boolean | undefined;
  /** Default: `true`. */
  readonly verifyChecksums?: boolean | undefined;
  readonly maxTransactionPayloadBytes?: number | undefined;
  readonly maxTransactionPayloadEvents?: number | undefined;
  /** Ends the stream and its connection. The waiting read rejects with the signal's reason. */
  readonly signal?: AbortSignal | undefined;
}

export function encodeBinlogDumpCommand(options: MySqlBinlogReplicationOptions, characterSet = 45): Buffer {
  const fileName = validateOptions(options, characterSet);
  const position = BigInt(options.position ?? 4);
  if (position > 0xffff_ffffn) {
    throw new RangeError('COM_BINLOG_DUMP position must fit in an unsigned 32-bit integer');
  }
  const flags = options.nonBlocking === true ? binlogDumpNonBlock : 0;
  return new BufferWriter()
    .writeUInt8(MySqlCommand.BinlogDump)
    .writeUInt32LE(Number(position))
    .writeUInt16LE(flags)
    .writeUInt32LE(options.serverId)
    .writeBytes(fileName)
    .toBuffer();
}

export function encodeBinlogDumpGtidCommand(options: MySqlBinlogReplicationOptions, characterSet = 45): Buffer {
  const fileName = validateOptions(options, characterSet);
  const position = BigInt(options.position ?? 4);
  if (position < 4n || position > 0xffff_ffff_ffff_ffffn) {
    throw new RangeError('COM_BINLOG_DUMP_GTID position must be between 4 and 18446744073709551615');
  }
  const gtidSet = encodeGtidSet(options.gtidSet ?? '');
  const flags = binlogThroughGtid | (options.nonBlocking === true ? binlogDumpNonBlock : 0);
  return new BufferWriter()
    .writeUInt8(MySqlCommand.BinlogDumpGtid)
    .writeUInt16LE(flags)
    .writeUInt32LE(options.serverId)
    .writeUInt32LE(fileName.length)
    .writeBytes(fileName)
    .writeBigUInt64LE(position)
    .writeUInt32LE(gtidSet.length)
    .writeBytes(gtidSet)
    .toBuffer();
}

function validateOptions(options: MySqlBinlogReplicationOptions, characterSet: number): Buffer {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new TypeError('Binlog replication options must be an object');
  }
  if (!Number.isInteger(options.serverId) || options.serverId < 0 || options.serverId > 0xffff_ffff) {
    throw new RangeError('serverId must be an unsigned 32-bit integer');
  }
  if (options.fileName !== undefined && typeof options.fileName !== 'string') {
    throw new TypeError('fileName must be a string');
  }
  if (options.fileName?.includes('\0')) {
    throw new TypeError('fileName must contain no zero byte and fit in an unsigned 32-bit length');
  }
  if (options.nonBlocking !== undefined && typeof options.nonBlocking !== 'boolean') {
    throw new TypeError('nonBlocking must be a boolean');
  }
  if (options.verifyChecksums !== undefined && typeof options.verifyChecksums !== 'boolean') {
    throw new TypeError('verifyChecksums must be a boolean');
  }
  if (options.maxTransactionPayloadBytes !== undefined &&
    (!Number.isSafeInteger(options.maxTransactionPayloadBytes) ||
      options.maxTransactionPayloadBytes < 1 || options.maxTransactionPayloadBytes > 0x7fff_ffff)) {
    throw new RangeError('maxTransactionPayloadBytes must be between 1 and 2147483647');
  }
  if (options.maxTransactionPayloadEvents !== undefined &&
    (!Number.isSafeInteger(options.maxTransactionPayloadEvents) || options.maxTransactionPayloadEvents < 1)) {
    throw new RangeError('maxTransactionPayloadEvents must be a positive safe integer');
  }
  const fileName = encodeMySqlString(options.fileName ?? '', characterSet);
  if (fileName.length > 0xffff_ffff) {
    throw new TypeError('fileName must contain no zero byte and fit in an unsigned 32-bit length');
  }
  if (options.position !== undefined) {
    if (typeof options.position === 'number' && !Number.isSafeInteger(options.position)) {
      throw new TypeError('position must be a safe integer or bigint');
    }
    if (typeof options.position !== 'number' && typeof options.position !== 'bigint') {
      throw new TypeError('position must be a safe integer or bigint');
    }
    const position = BigInt(options.position);
    if (position < 4n || position > 0xffff_ffff_ffff_ffffn) {
      throw new RangeError('position must be between 4 and 18446744073709551615');
    }
  }
  if (options.gtidSet !== undefined && typeof options.gtidSet !== 'string') {
    throw new TypeError('gtidSet must be a string');
  }
  return fileName;
}
