import { MySqlProtocolError } from '../errors.js';
import { decodeErrorPacket, isEofPacket } from '../protocol/messages.js';
import { PacketChannel } from '../protocol/packet.js';
import { MySqlBinlogDecoder, type MySqlBinlogEvent, type MySqlBinlogDecoderOptions } from './binlog.js';

export class MySqlBinlogReplicationStream implements AsyncIterableIterator<MySqlBinlogEvent> {
  private ended = false;
  private reading = false;

  constructor(
    private readonly channel: PacketChannel,
    private readonly decoder: MySqlBinlogDecoder,
    private readonly onEnd: (error?: Error) => void,
    private readonly characterSet = 45,
    private readonly capabilities?: number,
    private readonly endOnDisconnect = false,
  ) {}

  get fileName(): string | undefined {
    return this.decoder.fileName;
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<MySqlBinlogEvent> {
    return this;
  }

  async next(): Promise<IteratorResult<MySqlBinlogEvent>> {
    if (this.ended) {
      return { done: true, value: undefined };
    }
    if (this.reading) {
      throw new MySqlProtocolError('Only one binlog event read may be active at a time');
    }

    this.reading = true;
    try {
      const packet = await this.channel.readPacket();
      if (this.ended) {
        return { done: true, value: undefined };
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
      return { done: false, value: this.decoder.decode(packet.subarray(1)) };
    } catch (cause) {
      if (this.ended) {
        return { done: true, value: undefined };
      }
      const error = cause instanceof Error ? cause : new Error(String(cause));
      if (this.endOnDisconnect && error.message === 'Peer closed the connection') {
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

  close(): void {
    this.finish();
  }

  markClosed(): void {
    this.ended = true;
  }

  private finish(error?: Error): void {
    if (this.ended) {
      return;
    }
    this.ended = true;
    this.onEnd(error);
  }
}

export type { MySqlBinlogDecoderOptions };
