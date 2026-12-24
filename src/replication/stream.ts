import { MySqlProtocolError } from '../errors.js';
import { decodeErrorPacket, isEofPacket } from '../protocol/messages.js';
import { PacketChannel } from '../protocol/packet.js';
import { isClosedByPeerError } from '../protocol/socket-reader.js';
import { MySqlBinlogDecoder, type MySqlBinlogEvent, type MySqlBinlogDecoderOptions } from './binlog.js';

/** Decoded binary log events, in order. Read them with `for await`; leaving the loop closes the connection. */
export class MySqlBinlogReplicationStream implements AsyncIterableIterator<MySqlBinlogEvent> {
  private ended = false;
  private reading = false;
  private aborted: { readonly reason: unknown } | undefined;
  private ignoreSignal = (): void => undefined;

  constructor(
    private readonly channel: PacketChannel,
    private readonly decoder: MySqlBinlogDecoder,
    private readonly onEnd: (error?: Error) => void,
    private readonly characterSet = 45,
    private readonly capabilities?: number,
    private readonly endOnDisconnect = false,
    signal?: AbortSignal,
  ) {
    if (signal === undefined) return;
    const onAbort = (): void => {
      if (this.ended) return;
      this.aborted = { reason: signal.reason };
      this.finish();
    };
    signal.addEventListener('abort', onAbort, { once: true });
    this.ignoreSignal = () => signal.removeEventListener('abort', onAbort);
  }

  /** Binary log file the last event came from. */
  get fileName(): string | undefined {
    return this.decoder.fileName;
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<MySqlBinlogEvent> {
    return this;
  }

  async next(): Promise<IteratorResult<MySqlBinlogEvent>> {
    if (this.ended) {
      return this.end();
    }
    if (this.reading) {
      throw new MySqlProtocolError('Only one binlog event read may be active at a time');
    }

    this.reading = true;
    try {
      const packet = await this.channel.readPacket();
      if (this.ended) {
        return this.end();
      }
      if (isEofPacket(packet)) {
        this.finish();
        return { done: true, value: undefined };
      }
      if (packet[0] === 0xff) {
        throw decodeErrorPacket(packet, this.characterSet, this.capabilities);
      }
      if (packet[0] !== 0x00) {
        throw new MySqlProtocolError(`Expected a binlog event packet, received marker 0x${(packet[0] ?? 0).toString(16)}`);
      }
      return { done: false, value: this.decoder.decode(Buffer.from(packet.subarray(1))) };
    } catch (cause) {
      if (this.ended) {
        return this.end();
      }
      const error = cause instanceof Error ? cause : new Error(String(cause));
      if (this.endOnDisconnect && isClosedByPeerError(error)) {
        this.finish();
        return { done: true, value: undefined };
      }
      this.finish(error);
      throw cause;
    } finally {
      this.reading = false;
    }
  }

  async return(): Promise<IteratorResult<MySqlBinlogEvent>> {
    this.finish();
    return { done: true, value: undefined };
  }

  /** Ends the stream and closes its connection. */
  close(): void {
    this.finish();
  }

  /** Same as `close()`, for `await using`. */
  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }

  markClosed(): void {
    this.ended = true;
  }

  /** Reports an abort once, and the end of the stream afterwards. */
  private end(): IteratorResult<MySqlBinlogEvent> {
    const { aborted } = this;
    this.aborted = undefined;
    if (aborted !== undefined) throw aborted.reason;
    return { done: true, value: undefined };
  }

  private finish(error?: Error): void {
    if (this.ended) {
      return;
    }
    this.ended = true;
    this.ignoreSignal();
    this.onEnd(error);
  }
}

export type { MySqlBinlogDecoderOptions };
