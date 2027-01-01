import type { Duplex } from 'node:stream';
import {
  constants as zlibConstants,
  deflateSync,
  inflateSync,
  zstdCompressSync,
  zstdDecompressSync,
} from 'node:zlib';
import { MySqlProtocolError } from '../errors.js';
import { ByteQueue } from './byte-queue.js';
import { connectionClosedError, SocketReader } from './socket-reader.js';

export const MYSQL_MAX_PACKET_PAYLOAD = 0xff_ffff;
export const MYSQL_PACKET_HEADER_LENGTH = 4;
export const MYSQL_COMPRESSED_PACKET_HEADER_LENGTH = 7;
export const MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES = 64 * 1024;

/** Queued packets are sent together once they fill this many bytes. */
const writeBatchBytes = 64 * 1024;

export function getDefaultMaximumBufferedBytes(
  maxMessageBytes: number,
  maxReadMessageBytes: number,
  readAheadBytes: number,
  compressionEnabled: boolean,
): number {
  const minimumBufferedBytes = Math.min(maxReadMessageBytes, MYSQL_MAX_PACKET_PAYLOAD) +
    MYSQL_COMPRESSED_PACKET_HEADER_LENGTH + readAheadBytes;
  const minimumCompressedFrameBytes = compressionEnabled
    ? getMinimumCompressedBufferedBytes(maxReadMessageBytes, readAheadBytes)
    : 0;
  return Math.max(
    maxMessageBytes + MYSQL_PACKET_HEADER_LENGTH,
    minimumBufferedBytes,
    minimumCompressedFrameBytes,
    1024 * 1024,
  );
}

export function getMinimumCompressedBufferedBytes(maxReadMessageBytes: number, readAheadBytes: number): number {
  return Math.min(maxReadMessageBytes, MYSQL_MAX_PACKET_PAYLOAD) + MYSQL_MAX_PACKET_PAYLOAD +
    MYSQL_COMPRESSED_PACKET_HEADER_LENGTH + readAheadBytes;
}

export type CompressionAlgorithm = 'zlib' | 'zstd';

interface CompressionSettings {
  readonly algorithm: CompressionAlgorithm;
  readonly zstdLevel: number;
}

export interface PacketChannelOptions {
  readonly maxMessageBytes?: number;
  readonly maxReadMessageBytes?: number;
  readonly maxBufferedBytes?: number;
  readonly validateSequenceIds?: boolean;
}

export class PacketChannel {
  private stream: Duplex;
  private reader: SocketReader;
  private readonly maxMessageBytes: number;
  private maxReadMessageBytes: number;
  private maxWriteMessageBytes: number;
  private maxBufferedBytes: number;
  private readonly hasExplicitMaxBufferedBytes: boolean;
  private readonly validateSequenceIds: boolean;
  private currentSequenceId = 0;
  private currentCompressedSequenceId = 0;
  private compression: CompressionSettings | undefined;
  private readonly decompressed = new ByteQueue();
  /** Total bytes ever added to `decompressed`, to locate the frame starts below. */
  private decompressedBytes = 0;
  private readonly decompressedFrames: { readonly start: number; readonly sequenceId: number }[] = [];
  private readTail: Promise<void> = Promise.resolve();
  private readFailure: Error | undefined;
  private writeTail: Promise<void> = Promise.resolve();
  private writeFailure: Error | undefined;
  private pendingReads = 0;
  private pendingWrites = 0;
  private batch: Buffer = Buffer.alloc(0);
  private batchLength = 0;
  private batchFlushScheduled = false;

  constructor(stream: Duplex, options: PacketChannelOptions = {}) {
    this.maxMessageBytes = options.maxMessageBytes ?? 64 * 1024 * 1024;
    if (!Number.isSafeInteger(this.maxMessageBytes) || this.maxMessageBytes < 0 || this.maxMessageBytes > 0x7fff_ffff) {
      throw new RangeError('maxMessageBytes must be between 0 and 2147483647');
    }
    const maxReadMessageBytes = options.maxReadMessageBytes ?? this.maxMessageBytes;
    if (!Number.isSafeInteger(maxReadMessageBytes) || maxReadMessageBytes < 0 || maxReadMessageBytes > 0x7fff_ffff) {
      throw new RangeError('maxReadMessageBytes must be between 0 and 2147483647');
    }
    this.maxReadMessageBytes = Math.min(maxReadMessageBytes, this.maxMessageBytes);
    this.maxWriteMessageBytes = this.maxMessageBytes;
    this.hasExplicitMaxBufferedBytes = options.maxBufferedBytes !== undefined;
    const minimumBufferedBytes = getMinimumBufferedBytes(this.maxReadMessageBytes, stream.readableHighWaterMark);
    this.maxBufferedBytes = options.maxBufferedBytes ?? getDefaultMaximumBufferedBytes(
      this.maxMessageBytes,
      this.maxReadMessageBytes,
      stream.readableHighWaterMark,
      false,
    );
    this.validateSequenceIds = options.validateSequenceIds ?? true;
    if (!Number.isSafeInteger(this.maxBufferedBytes) || this.maxBufferedBytes < MYSQL_PACKET_HEADER_LENGTH) {
      throw new RangeError('maxBufferedBytes must be at least 4');
    }
    if (this.maxBufferedBytes < minimumBufferedBytes) {
      throw new RangeError('maxBufferedBytes must fit one maximum-size packet frame plus stream read-ahead headroom');
    }
    this.stream = stream;
    this.reader = new SocketReader(stream, this.maxBufferedBytes);
  }

  get sequenceId(): number {
    return this.currentSequenceId;
  }

  get bufferedBytes(): number {
    return this.reader.bufferedLength + this.decompressed.length;
  }

  resetSequenceId(): void {
    if (this.pendingReads > 0 || this.hasPendingWrites) {
      throw new MySqlProtocolError('Cannot reset the packet sequence while reads or writes are pending');
    }
    this.currentSequenceId = 0;
    this.currentCompressedSequenceId = 0;
  }

  enableCompression(algorithm: CompressionAlgorithm, zstdLevel = 3): void {
    if (this.pendingReads > 0 || this.hasPendingWrites) {
      throw new MySqlProtocolError('Cannot enable compression while reads or writes are pending');
    }
    if (this.compression !== undefined) {
      throw new MySqlProtocolError('Packet compression is already enabled');
    }
    if (algorithm !== 'zlib' && algorithm !== 'zstd') {
      throw new TypeError('Compression algorithm must be zlib or zstd');
    }
    if (!Number.isInteger(zstdLevel) || zstdLevel < 1 || zstdLevel > 22) {
      throw new RangeError('zstdLevel must be between 1 and 22');
    }
    this.ensureCompressionBufferCapacity();
    this.compression = { algorithm, zstdLevel };
    this.currentCompressedSequenceId = 0;
  }

  ensureCompressionBufferCapacity(readAheadBytes = this.stream.readableHighWaterMark): void {
    this.growDefaultBuffer(readAheadBytes, true);
    const minimumBufferedBytes = getMinimumCompressedBufferedBytes(this.maxReadMessageBytes, readAheadBytes);
    if (this.maxBufferedBytes < minimumBufferedBytes) {
      throw new RangeError(`maxBufferedBytes must be at least ${minimumBufferedBytes} bytes to fit retained decompressed data, one maximum decompressed frame, and stream read-ahead headroom`);
    }
  }

  private get hasPendingWrites(): boolean {
    return this.pendingWrites > 0 || this.batchLength > 0;
  }

  /**
   * Returns the next packet if all of it has arrived, without waiting. Otherwise returns `undefined`, and `readPacket()` waits
   * for it. The packet shares memory with its neighbours, so copy a small part that is kept for long.
   */
  tryReadPacket(): Buffer | undefined {
    if (this.pendingReads > 0 || this.readFailure !== undefined) return undefined;
    const source = this.compression === undefined ? this.reader.buffered : this.decompressed;
    if (source.length < MYSQL_PACKET_HEADER_LENGTH) return undefined;
    const header = source.peekUInt32LE();
    const payloadLength = header & 0xff_ffff;
    const sequenceId = header >>> 24;
    // readPacket() handles everything out of the ordinary, and reports what is invalid.
    if (payloadLength === MYSQL_MAX_PACKET_PAYLOAD || payloadLength > this.maxReadMessageBytes ||
      source.length < MYSQL_PACKET_HEADER_LENGTH + payloadLength ||
      (this.validateSequenceIds && sequenceId !== this.currentSequenceId)) {
      return undefined;
    }
    this.currentSequenceId = (sequenceId + 1) & 0xff;
    source.skip(MYSQL_PACKET_HEADER_LENGTH);
    return source.take(payloadLength);
  }

  readPacket(): Promise<Buffer> {
    this.pendingReads += 1;
    const read = this.readTail.then(async () => {
      if (this.readFailure !== undefined) {
        throw this.readFailure;
      }
      try {
        return await this.readPacketNow();
      } catch (cause) {
        this.readFailure = cause instanceof Error ? cause : new Error(String(cause));
        // After a message that is too large, the owner can still tell the other side why the connection ends.
        const isTooLarge = cause instanceof MySqlProtocolError && cause.code === 'ER_NET_PACKET_TOO_LARGE';
        if (!isTooLarge) this.stream.destroy();
        throw this.readFailure;
      }
    });
    this.readTail = read.then(
      () => {
        this.pendingReads -= 1;
      },
      () => {
        this.pendingReads -= 1;
      },
    );
    return read;
  }

  private async readPacketNow(): Promise<Buffer> {
    const chunks: Buffer[] = [];
    let totalLength = 0;
    for (;;) {
      let compressedFrameSequence: number | undefined;
      if (this.compression !== undefined) {
        while (this.decompressed.length < MYSQL_PACKET_HEADER_LENGTH) {
          await this.readCompressedFrame();
        }
        compressedFrameSequence = this.takeFrameStart();
      }
      const header = await this.readPacketBytes(MYSQL_PACKET_HEADER_LENGTH);
      const payloadLength = header.readUIntLE(0, 3);
      const sequenceId = header.readUInt8(3);
      // MySQL synchronizes the inner sequence to the compressed sequence on flush.
      if (this.validateSequenceIds && sequenceId !== this.currentSequenceId && sequenceId !== compressedFrameSequence) {
        throw new MySqlProtocolError(`Unexpected packet sequence ID ${sequenceId}; expected ${this.currentSequenceId}`);
      }
      this.currentSequenceId = (sequenceId + 1) & 0xff;
      totalLength += payloadLength;
      if (!Number.isSafeInteger(totalLength) || totalLength > this.maxReadMessageBytes) {
        throw new MySqlProtocolError(`Received a message larger than the limit of ${this.maxReadMessageBytes} bytes`, { code: 'ER_NET_PACKET_TOO_LARGE' });
      }
      const chunk = await this.readPacketBytes(payloadLength);
      if (payloadLength < MYSQL_MAX_PACKET_PAYLOAD) {
        return chunks.length === 0 ? chunk : Buffer.concat([...chunks, chunk], totalLength);
      }
      chunks.push(chunk);
    }
  }

  /** Sends one packet, after those already queued. Resolves when the operating system has taken it. */
  writePacket(payload: Uint8Array): Promise<void> {
    if (payload.byteLength > this.maxWriteMessageBytes) {
      return Promise.reject(new MySqlProtocolError('Logical packet exceeds maxWriteMessageBytes'));
    }
    if (this.batchLength > 0) void this.flushPackets();
    return this.enqueueWrite(this.encodeFrames(payload));
  }

  /**
   * Adds a packet to the next write, which saves a system call for each small packet. Queued packets leave at the latest when
   * the event loop turns. Returns a promise when enough data is on its way that the caller should wait before adding more.
   */
  queuePacket(payload: Uint8Array): Promise<void> | undefined {
    const frameLength = MYSQL_PACKET_HEADER_LENGTH + payload.byteLength;
    if (payload.byteLength > this.maxWriteMessageBytes || frameLength > writeBatchBytes) {
      return this.writePacket(payload);
    }
    const sent = this.batchLength + frameLength > writeBatchBytes ? this.flushPackets() : undefined;
    if (this.batchLength + frameLength > this.batch.length) {
      const needed = (this.batchLength + frameLength) * 2;
      const grown = Buffer.allocUnsafeSlow(sent === undefined ? Math.min(Math.max(1024, needed), writeBatchBytes) : writeBatchBytes);
      this.batch.copy(grown, 0, 0, this.batchLength);
      this.batch = grown;
    }
    this.writeFrameHeader(this.batch, this.batchLength, payload.byteLength);
    this.batch.set(payload, this.batchLength + MYSQL_PACKET_HEADER_LENGTH);
    this.batchLength += frameLength;
    if (!this.batchFlushScheduled) {
      this.batchFlushScheduled = true;
      setImmediate(() => {
        this.batchFlushScheduled = false;
        if (this.batchLength > 0) void this.flushPackets();
      });
    }
    return sent;
  }

  /**
   * Whether two commands may be sent before the first response arrives. Compressed packets are numbered across a whole exchange,
   * so there each command has to wait for the previous response.
   */
  get canPipeline(): boolean {
    return this.compression === undefined;
  }

  /** Sends several commands at once. Call `expectResponse()` before reading the response to each of them. */
  writeCommands(commands: readonly Uint8Array[]): Promise<void> {
    this.resetSequenceId();
    const frames = commands.map((command) => {
      this.currentSequenceId = 0;
      return this.encodeFrames(command);
    });
    return this.enqueueWrite(Buffer.concat(frames));
  }

  expectResponse(): void {
    this.currentSequenceId = 1;
  }

  /** Sends the queued packets. Resolves when the operating system has taken them. */
  flushPackets(): Promise<void> {
    const packets = this.batch.subarray(0, this.batchLength);
    this.batch = Buffer.alloc(0);
    this.batchLength = 0;
    return this.enqueueWrite(packets);
  }

  private enqueueWrite(data: Buffer): Promise<void> {
    this.pendingWrites += 1;
    const write = this.pendingWrites === 1 ? this.writeNow(data) : this.writeTail.then(() => this.writeNow(data));
    const settle = (): void => {
      this.pendingWrites -= 1;
    };
    this.writeTail = write.then(settle, settle);
    return write;
  }

  private async writeNow(data: Buffer): Promise<void> {
    if (this.writeFailure !== undefined) {
      throw this.writeFailure;
    }
    if (data.length === 0) return;
    try {
      if (this.compression === undefined) await writeChunk(this.stream, data);
      else await this.writeCompressed(data, this.compression);
    } catch (cause) {
      this.writeFailure = cause instanceof Error ? cause : new Error(String(cause));
      this.stream.destroy();
      throw this.writeFailure;
    }
  }

  /** Changes the largest message accepted. It cannot grow beyond the `maxMessageBytes` of this channel. */
  setMaxReadMessageBytes(maximum: number): void {
    this.maxReadMessageBytes = Math.min(maximum, this.maxMessageBytes);
  }

  setMaxWriteMessageBytes(maximum: number): void {
    if (!Number.isSafeInteger(maximum) || maximum < 0 || maximum > 0xffff_ffff) {
      throw new RangeError('maxWriteMessageBytes must be between 0 and 4294967295');
    }
    if (this.hasPendingWrites) {
      throw new MySqlProtocolError('Cannot change the write limit while writes are pending');
    }
    this.maxWriteMessageBytes = Math.min(maximum, this.maxMessageBytes);
  }

  /** Copies a message into numbered frames. One that ends with a full frame needs an empty frame after it. */
  private encodeFrames(payload: Uint8Array): Buffer {
    const frameCount = Math.floor(payload.byteLength / MYSQL_MAX_PACKET_PAYLOAD) + 1;
    const frames = Buffer.allocUnsafe(payload.byteLength + frameCount * MYSQL_PACKET_HEADER_LENGTH);
    let position = 0;
    for (let index = 0; index < frameCount; index += 1) {
      const start = index * MYSQL_MAX_PACKET_PAYLOAD;
      const length = Math.min(MYSQL_MAX_PACKET_PAYLOAD, payload.byteLength - start);
      this.writeFrameHeader(frames, position, length);
      position += MYSQL_PACKET_HEADER_LENGTH;
      frames.set(frameCount === 1 ? payload : payload.subarray(start, start + length), position);
      position += length;
    }
    return frames;
  }

  private writeFrameHeader(target: Buffer, position: number, payloadLength: number): void {
    target.writeUInt32LE((payloadLength | (this.currentSequenceId << 24)) >>> 0, position);
    this.currentSequenceId = (this.currentSequenceId + 1) & 0xff;
  }

  replaceStream(stream: Duplex): void {
    if (this.pendingReads > 0 || this.hasPendingWrites) {
      throw new MySqlProtocolError('Cannot replace a stream while reads or writes are pending');
    }
    if (this.bufferedBytes !== 0) {
      throw new MySqlProtocolError('Cannot replace a stream while unread packet bytes remain');
    }
    this.growDefaultBuffer(stream.readableHighWaterMark, this.compression !== undefined);
    const minimumBufferedBytes = this.compression === undefined
      ? getMinimumBufferedBytes(this.maxReadMessageBytes, stream.readableHighWaterMark)
      : getMinimumCompressedBufferedBytes(this.maxReadMessageBytes, stream.readableHighWaterMark);
    if (this.maxBufferedBytes < minimumBufferedBytes) {
      throw new RangeError(this.compression === undefined
        ? 'maxBufferedBytes must fit one maximum-size packet frame plus stream read-ahead headroom'
        : `maxBufferedBytes must be at least ${minimumBufferedBytes} bytes to fit retained decompressed data, one maximum decompressed frame, and stream read-ahead headroom`);
    }
    this.reader.detach();
    this.stream = stream;
    this.reader = new SocketReader(stream, this.maxBufferedBytes);
  }

  detach(): number {
    const bufferedBytes = this.bufferedBytes;
    this.decompressed.clear();
    this.decompressedFrames.length = 0;
    this.batch = Buffer.alloc(0);
    this.batchLength = 0;
    this.reader.detach();
    return bufferedBytes;
  }

  detachBuffered(): Buffer {
    if (this.decompressed.length !== 0) {
      throw new MySqlProtocolError('Cannot detach compressed packet data');
    }
    return this.reader.detachBuffered();
  }

  private async readPacketBytes(length: number): Promise<Buffer> {
    if (this.compression === undefined) {
      return this.reader.readExactly(length);
    }
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new MySqlProtocolError('Invalid read length');
    }
    if (length > this.maxBufferedBytes) {
      throw new MySqlProtocolError('Requested read exceeds the buffered input limit');
    }
    while (this.decompressed.length < length) {
      await this.readCompressedFrame();
    }
    return this.decompressed.take(length);
  }

  /** Returns the sequence ID of the compressed frame that starts at the next byte, if one does. */
  private takeFrameStart(): number | undefined {
    const position = this.decompressedBytes - this.decompressed.length;
    while ((this.decompressedFrames[0]?.start ?? position) < position) this.decompressedFrames.shift();
    return this.decompressedFrames[0]?.start === position ? this.decompressedFrames[0].sequenceId : undefined;
  }

  private async readCompressedFrame(): Promise<void> {
    const header = await this.reader.readExactly(MYSQL_COMPRESSED_PACKET_HEADER_LENGTH);
    const compressedLength = header.readUIntLE(0, 3);
    const sequenceId = header.readUInt8(3);
    const uncompressedLength = header.readUIntLE(4, 3);
    if (this.validateSequenceIds && sequenceId !== this.currentCompressedSequenceId) {
      throw new MySqlProtocolError(`Unexpected compressed packet sequence ID ${sequenceId}; expected ${this.currentCompressedSequenceId}`);
    }
    this.currentCompressedSequenceId = (sequenceId + 1) & 0xff;
    if (compressedLength === 0) {
      throw new MySqlProtocolError('Compressed packet payload cannot be empty');
    }
    if (compressedLength > this.maxBufferedBytes) {
      throw new MySqlProtocolError('Compressed packet exceeds the buffered input limit');
    }
    if (uncompressedLength > this.maxBufferedBytes) {
      throw new MySqlProtocolError('Decompressed packet exceeds the buffered input limit');
    }
    const compressedPayload = await this.reader.readExactly(compressedLength);
    let payload: Buffer;
    if (uncompressedLength === 0) {
      payload = compressedPayload;
    } else {
      try {
        payload = this.compression?.algorithm === 'zstd'
          ? zstdDecompressSync(compressedPayload, {
              maxOutputLength: uncompressedLength,
              params: { [zlibConstants.ZSTD_d_windowLogMax]: 24 },
            })
          : inflateSync(compressedPayload, { maxOutputLength: uncompressedLength });
      } catch (cause) {
        throw new MySqlProtocolError('Invalid compressed MySQL packet payload', { cause });
      }
      if (payload.length !== uncompressedLength) {
        throw new MySqlProtocolError(`Decompressed packet length ${payload.length} does not match declared length ${uncompressedLength}`);
      }
    }
    if (payload.length > this.maxBufferedBytes - this.bufferedBytes) {
      throw new MySqlProtocolError('Buffered input limit exceeded after decompression');
    }
    if (payload.length > 0) {
      this.decompressedFrames.push({ start: this.decompressedBytes, sequenceId });
      this.decompressed.push(payload);
      this.decompressedBytes += payload.length;
    }
  }

  private growDefaultBuffer(readAheadBytes: number, compressionEnabled: boolean): void {
    if (this.hasExplicitMaxBufferedBytes) {
      return;
    }
    const maxBufferedBytes = getDefaultMaximumBufferedBytes(
      this.maxMessageBytes,
      this.maxReadMessageBytes,
      readAheadBytes,
      compressionEnabled,
    );
    if (maxBufferedBytes > this.maxBufferedBytes) {
      this.reader.setMaxBufferedBytes(maxBufferedBytes);
      this.maxBufferedBytes = maxBufferedBytes;
    }
  }

  private async writeCompressed(data: Buffer, compression: CompressionSettings): Promise<void> {
    for (let offset = 0; offset < data.length; offset += MYSQL_MAX_PACKET_PAYLOAD) {
      const uncompressedPayload = data.subarray(offset, offset + MYSQL_MAX_PACKET_PAYLOAD);
      let payload = uncompressedPayload;
      let uncompressedLength = 0;
      if (uncompressedPayload.length >= 50) {
        const compressedPayload = compression.algorithm === 'zstd'
          ? zstdCompressSync(uncompressedPayload, {
              pledgedSrcSize: uncompressedPayload.length,
              params: { [zlibConstants.ZSTD_c_compressionLevel]: compression.zstdLevel },
            })
          : deflateSync(uncompressedPayload);
        if (compressedPayload.length < uncompressedPayload.length) {
          payload = compressedPayload;
          uncompressedLength = uncompressedPayload.length;
        }
      }
      if (payload.length > MYSQL_MAX_PACKET_PAYLOAD) {
        throw new MySqlProtocolError('Compressed packet exceeds the MySQL frame limit');
      }
      const compressedFrame = Buffer.allocUnsafe(MYSQL_COMPRESSED_PACKET_HEADER_LENGTH + payload.length);
      compressedFrame.writeUIntLE(payload.length, 0, 3);
      compressedFrame.writeUInt8(this.currentCompressedSequenceId, 3);
      compressedFrame.writeUIntLE(uncompressedLength, 4, 3);
      this.currentCompressedSequenceId = (this.currentCompressedSequenceId + 1) & 0xff;
      payload.copy(compressedFrame, MYSQL_COMPRESSED_PACKET_HEADER_LENGTH);
      await writeChunk(this.stream, compressedFrame);
    }
  }
}

function getMinimumBufferedBytes(maxReadMessageBytes: number, readAheadBytes: number): number {
  return Math.min(maxReadMessageBytes, MYSQL_MAX_PACKET_PAYLOAD) + MYSQL_COMPRESSED_PACKET_HEADER_LENGTH + readAheadBytes;
}

function writeChunk(stream: Duplex, chunk: Buffer): Promise<void> {
  return new Promise((resolve, reject) => {
    if (stream.destroyed || !stream.writable) {
      reject(connectionClosedError('Cannot write to a closed connection'));
      return;
    }
    stream.write(chunk, (error?: Error | null) => {
      if (error !== undefined && error !== null) {
        reject(error);
      } else {
        resolve();
      }
    });
  });
}
