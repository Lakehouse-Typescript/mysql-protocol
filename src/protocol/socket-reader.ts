import type { Duplex } from 'node:stream';
import { MySqlProtocolError } from '../errors.js';
import { ByteQueue } from './byte-queue.js';

interface PendingRead {
  readonly length: number;
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
}

/** The other side ended the connection, or this side closed it, while bytes were still expected. */
class ConnectionClosedError extends Error {
  constructor(message: string, readonly endedByPeer: boolean) {
    super(message);
    this.name = 'ConnectionClosedError';
  }
}

export function connectionClosedError(message: string, endedByPeer = false): Error {
  return new ConnectionClosedError(message, endedByPeer);
}

/** Whether an operation failed because the connection was closed, by either side. */
export function isConnectionClosedError(error: unknown): boolean {
  return error instanceof ConnectionClosedError;
}

export function isClosedByPeerError(error: unknown): boolean {
  return error instanceof ConnectionClosedError && error.endedByPeer;
}

export class SocketReader {
  /** Bytes that arrived and were not read yet. */
  readonly buffered = new ByteQueue();
  private pending: PendingRead | undefined;
  private closedError: Error | undefined;
  private detached = false;
  private maxBufferedBytes: number;

  private readonly onData = (chunk: Buffer | string): void => {
    if (this.detached) {
      return;
    }
    if (!Buffer.isBuffer(chunk)) {
      this.reject(new MySqlProtocolError('Packet input stream must emit Buffer chunks'));
      return;
    }
    if (chunk.length > this.maxBufferedBytes - this.buffered.length) {
      this.reject(new MySqlProtocolError('Buffered input limit exceeded'));
      return;
    }
    this.buffered.push(chunk);
    if (this.pending !== undefined && this.buffered.length >= this.pending.length) {
      this.stream.pause();
      this.pending.resolve();
    }
  };

  private readonly onEnd = (): void => {
    this.fail(new ConnectionClosedError('Peer closed the connection', true), true);
  };

  private readonly onClose = (): void => {
    this.fail(new ConnectionClosedError('Connection closed', false), true);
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
    if (maxBufferedBytes < this.buffered.length) {
      throw new RangeError('maxBufferedBytes cannot be smaller than the buffered input');
    }
    this.maxBufferedBytes = maxBufferedBytes;
  }

  get bufferedLength(): number {
    return this.buffered.length;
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
    if (this.buffered.length < length) {
      if (this.closedError !== undefined) {
        throw this.closedError;
      }
      try {
        await new Promise<void>((resolve, reject) => {
          this.pending = { length, resolve, reject };
          this.stream.resume();
        });
      } finally {
        this.pending = undefined;
        this.stream.pause();
      }
      if (this.buffered.length < length) {
        throw this.closedError ?? new ConnectionClosedError('Connection closed', false);
      }
    }
    return this.buffered.take(length);
  }

  detach(): number {
    const bufferedBytes = this.buffered.length;
    this.stopListening();
    this.buffered.clear();
    return bufferedBytes;
  }

  detachBuffered(): Buffer {
    this.stopListening();
    return this.buffered.take(this.buffered.length);
  }

  private stopListening(): void {
    if (this.detached) return;
    this.detached = true;
    this.fail(new ConnectionClosedError('Socket reader detached', false));
    this.stream.off('data', this.onData);
    this.stream.off('end', this.onEnd);
    this.stream.off('close', this.onClose);
    this.stream.off('error', this.onError);
    this.stream.pause();
  }

  private reject(error: MySqlProtocolError): void {
    this.fail(error);
    this.buffered.clear();
    this.stream.destroy(error);
  }

  private fail(error: Error, allowCompleteRead = false): void {
    this.closedError ??= error;
    if (this.pending !== undefined) {
      if (allowCompleteRead && this.buffered.length >= this.pending.length) {
        this.pending.resolve();
      } else {
        this.pending.reject(this.closedError);
      }
    }
  }
}
