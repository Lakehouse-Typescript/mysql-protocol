import type { Duplex } from 'node:stream';
import { MySqlProtocolError } from '../errors.js';

interface PendingRead {
  readonly length: number;
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
}

export class SocketReader {
  private readonly chunks: Buffer[] = [];
  private bufferedBytes = 0;
  private pending: PendingRead | undefined;
  private closedError: Error | undefined;
  private detached = false;
  private maxBufferedBytes: number;

  private readonly onData = (chunk: Buffer | string): void => {
    if (this.detached) {
      return;
    }
    if (!Buffer.isBuffer(chunk)) {
      const error = new MySqlProtocolError('Packet input stream must emit Buffer chunks');
      this.fail(error);
      this.chunks.length = 0;
      this.bufferedBytes = 0;
      this.stream.destroy(error);
      return;
    }
    const buffer = chunk;
    if (buffer.length > this.maxBufferedBytes - this.bufferedBytes) {
      const error = new MySqlProtocolError('Buffered input limit exceeded');
      this.fail(error);
      this.chunks.length = 0;
      this.bufferedBytes = 0;
      this.stream.destroy(error);
      return;
    }
    this.bufferedBytes += buffer.length;
    this.chunks.push(buffer);
    if (this.pending !== undefined && this.bufferedBytes >= this.pending.length) {
      this.stream.pause();
      this.pending.resolve();
    }
  };

  private readonly onEnd = (): void => {
    this.fail(new Error('Peer closed the connection'), true);
  };

  private readonly onClose = (): void => {
    this.fail(new Error('Connection closed'), true);
  };

  private readonly onError = (error: Error): void => {
    this.fail(error, true);
  };

  constructor(
    private readonly stream: Duplex,
    maxBufferedBytes: number,
  ) {
    if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes < 1) {
      throw new RangeError('maxBufferedBytes must be a positive safe integer');
    }
    this.maxBufferedBytes = maxBufferedBytes;
    if (stream.readableObjectMode) {
      throw new TypeError('Packet input streams must use byte mode');
    }
    if (stream.readableEncoding !== null) {
      throw new TypeError('Packet input streams must not have a readable encoding');
    }
    stream.on('data', this.onData);
    stream.once('end', this.onEnd);
    stream.once('close', this.onClose);
    stream.on('error', this.onError);
    stream.pause();
  }

  setMaxBufferedBytes(maxBufferedBytes: number): void {
    if (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes < 1) {
      throw new RangeError('maxBufferedBytes must be a positive safe integer');
    }
    if (maxBufferedBytes < this.bufferedBytes) {
      throw new RangeError('maxBufferedBytes cannot be smaller than the buffered input');
    }
    this.maxBufferedBytes = maxBufferedBytes;
  }

  get bufferedLength(): number {
    return this.bufferedBytes;
  }

  async readExactly(length: number): Promise<Buffer> {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new MySqlProtocolError('Invalid read length');
    }
    if (length > this.maxBufferedBytes) {
      throw new MySqlProtocolError('Requested read exceeds the buffered input limit');
    }
    if (length === 0) {
      return Buffer.alloc(0);
    }
    if (this.pending !== undefined) {
      throw new Error('SocketReader only supports one active read');
    }
    if (this.bufferedBytes >= length) {
      return this.take(length);
    }
    if (this.closedError !== undefined) {
      throw this.closedError;
    }

    this.stream.resume();
    try {
      while (this.bufferedBytes < length) {
        if (this.closedError !== undefined) {
          throw this.closedError;
        }
        await new Promise<void>((resolve, reject) => {
          this.pending = { length, resolve, reject };
          if (this.bufferedBytes >= length) {
            this.pending = undefined;
            resolve();
          } else if (this.closedError !== undefined) {
            this.pending = undefined;
            reject(this.closedError);
          }
        });
        this.pending = undefined;
      }
      return this.take(length);
    } finally {
      this.pending = undefined;
      this.stream.pause();
    }
  }

  detach(): number {
    if (this.detached) {
      return this.bufferedBytes;
    }
    const bufferedBytes = this.bufferedBytes;
    this.detached = true;
    this.fail(new Error('Socket reader detached'));
    this.stream.off('data', this.onData);
    this.stream.off('end', this.onEnd);
    this.stream.off('close', this.onClose);
    this.stream.off('error', this.onError);
    this.stream.pause();
    this.chunks.length = 0;
    this.bufferedBytes = 0;
    return bufferedBytes;
  }

  detachBuffered(): Buffer {
    if (!this.detached) {
      this.detached = true;
      this.fail(new Error('Socket reader detached'));
      this.stream.off('data', this.onData);
      this.stream.off('end', this.onEnd);
      this.stream.off('close', this.onClose);
      this.stream.off('error', this.onError);
      this.stream.pause();
    }
    const buffered = Buffer.concat(this.chunks, this.bufferedBytes);
    this.chunks.length = 0;
    this.bufferedBytes = 0;
    return buffered;
  }

  private take(length: number): Buffer {
    const output = Buffer.allocUnsafe(length);
    let written = 0;
    while (written < length) {
      const chunk = this.chunks[0];
      if (chunk === undefined) {
        throw new Error('SocketReader buffer accounting error');
      }
      const count = Math.min(chunk.length, length - written);
      chunk.copy(output, written, 0, count);
      written += count;
      this.bufferedBytes -= count;
      if (count === chunk.length) {
        this.chunks.shift();
      } else {
        this.chunks[0] = chunk.subarray(count);
      }
    }
    return output;
  }

  private fail(error: Error, allowCompleteRead = false): void {
    this.closedError ??= error;
    if (this.pending !== undefined) {
      if (allowCompleteRead && this.bufferedBytes >= this.pending.length) {
        this.pending.resolve();
      } else {
        this.pending.reject(this.closedError);
      }
    }
  }
}
