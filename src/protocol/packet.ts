import type { Duplex } from 'node:stream';
import {
  constants as zlibConstants,
  deflateSync,
  inflateSync,
  zstdCompressSync,
  zstdDecompressSync,
} from 'node:zlib';
import { MySqlProtocolError } from '../errors.js';
import { SocketReader } from './socket-reader.js';

export const MYSQL_MAX_PACKET_PAYLOAD = 0xff_ffff;
export const MYSQL_PACKET_HEADER_LENGTH = 4;
export const MYSQL_COMPRESSED_PACKET_HEADER_LENGTH = 7;
export const MYSQL_SOCKET_READ_AHEAD_HEADROOM_BYTES = 64 * 1024;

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

type CompressionAlgorithm = 'zlib' | 'zstd';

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
  private readonly maxReadMessageBytes: number;
  private maxWriteMessageBytes: number;
  private maxBufferedBytes: number;
  private readonly hasExplicitMaxBufferedBytes: boolean;
  private readonly validateSequenceIds: boolean;
  private currentSequenceId = 0;
  private currentCompressedSequenceId = 0;
  private compression: CompressionSettings | undefined;
  private readonly decompressedChunks: { readonly payload: Buffer; readonly sequenceId: number }[] = [];
  private decompressedChunkOffset = 0;
  private decompressedBufferedBytes = 0;
  private readTail: Promise<void> = Promise.resolve();
  private readFailure: Error | undefined;
  private writeTail: Promise<void> = Promise.resolve();
  private writeFailure: Error | undefined;
  private pendingReads = 0;
  private pendingWrites = 0;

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
    return this.reader.bufferedLength + this.decompressedBufferedBytes;
  }

  resetSequenceId(): void {
    if (this.pendingReads > 0 || this.pendingWrites > 0) {
      throw new MySqlProtocolError('Cannot reset the packet sequence while reads or writes are pending');
    }
    this.currentSequenceId = 0;
    this.currentCompressedSequenceId = 0;
  }

  enableCompression(algorithm: CompressionAlgorithm, zstdLevel = 3): void {
    if (this.pendingReads > 0 || this.pendingWrites > 0) {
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
        this.stream.destroy();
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
        while (this.decompressedBufferedBytes < MYSQL_PACKET_HEADER_LENGTH) {
          await this.readCompressedFrame();
        }
        if (this.decompressedChunkOffset === 0) {
          compressedFrameSequence = this.decompressedChunks[0]?.sequenceId;
        }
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
        throw new MySqlProtocolError('Logical packet exceeds maxReadMessageBytes');
      }
      chunks.push(await this.readPacketBytes(payloadLength));
      if (payloadLength < MYSQL_MAX_PACKET_PAYLOAD) {
        return Buffer.concat(chunks, totalLength);
      }
    }
  }

  writePacket(payloadInput: Uint8Array): Promise<void> {
    if (payloadInput.byteLength > this.maxWriteMessageBytes) {
      return Promise.reject(new MySqlProtocolError('Logical packet exceeds maxWriteMessageBytes'));
    }
    const payload = Buffer.from(payloadInput);

    this.pendingWrites += 1;
    const write = this.writeTail.then(async () => {
      if (this.writeFailure !== undefined) {
        throw this.writeFailure;
      }
      try {
        await this.writePacketNow(payload);
      } catch (cause) {
        this.writeFailure = cause instanceof Error ? cause : new Error(String(cause));
        this.stream.destroy();
        throw this.writeFailure;
      }
    });
    this.writeTail = write.then(
      () => {
        this.pendingWrites -= 1;
      },
      () => {
        this.pendingWrites -= 1;
      },
    );
    return write;
  }

  setMaxWriteMessageBytes(maximum: number): void {
    if (!Number.isSafeInteger(maximum) || maximum < 0 || maximum > 0xffff_ffff) {
      throw new RangeError('maxWriteMessageBytes must be between 0 and 4294967295');
    }
    if (this.pendingWrites > 0) {
      throw new MySqlProtocolError('Cannot change the write limit while writes are pending');
    }
    this.maxWriteMessageBytes = Math.min(maximum, this.maxMessageBytes);
  }

  private async writePacketNow(payload: Buffer): Promise<void> {
    let offset = 0;
    do {
      const payloadLength = Math.min(MYSQL_MAX_PACKET_PAYLOAD, payload.length - offset);
      const frame = Buffer.allocUnsafe(MYSQL_PACKET_HEADER_LENGTH + payloadLength);
      frame.writeUIntLE(payloadLength, 0, 3);
      frame.writeUInt8(this.currentSequenceId, 3);
      this.currentSequenceId = (this.currentSequenceId + 1) & 0xff;
      if (payloadLength > 0) {
        payload.copy(frame, MYSQL_PACKET_HEADER_LENGTH, offset, offset + payloadLength);
      }
      offset += payloadLength;
      await this.writePacketFrame(frame);
      if (payloadLength < MYSQL_MAX_PACKET_PAYLOAD) {
        break;
      }
    } while (offset <= payload.length);
  }

  replaceStream(stream: Duplex): void {
    if (this.pendingReads > 0 || this.pendingWrites > 0) {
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
    this.decompressedChunks.length = 0;
    this.decompressedChunkOffset = 0;
    this.decompressedBufferedBytes = 0;
    this.reader.detach();
    return bufferedBytes;
  }

  detachBuffered(): Buffer {
    if (this.decompressedBufferedBytes !== 0) {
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
    while (this.decompressedBufferedBytes < length) {
      await this.readCompressedFrame();
    }
    return this.takeDecompressedBytes(length);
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
      this.decompressedChunks.push({ payload, sequenceId });
      this.decompressedBufferedBytes += payload.length;
    }
  }

  private takeDecompressedBytes(length: number): Buffer {
    if (length === 0) {
      return Buffer.alloc(0);
    }
    const result = Buffer.allocUnsafe(length);
    let targetOffset = 0;
    while (targetOffset < length) {
      const chunk = this.decompressedChunks[0];
      if (chunk === undefined) {
        throw new MySqlProtocolError('Compressed packet buffer ended unexpectedly');
      }
      const available = chunk.payload.length - this.decompressedChunkOffset;
      const copied = Math.min(available, length - targetOffset);
      chunk.payload.copy(result, targetOffset, this.decompressedChunkOffset, this.decompressedChunkOffset + copied);
      targetOffset += copied;
      this.decompressedChunkOffset += copied;
      this.decompressedBufferedBytes -= copied;
      if (this.decompressedChunkOffset === chunk.payload.length) {
        this.decompressedChunks.shift();
        this.decompressedChunkOffset = 0;
      }
    }
    return result;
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

  private async writePacketFrame(frame: Buffer): Promise<void> {
    const compression = this.compression;
    if (compression === undefined) {
      await writeChunk(this.stream, frame);
      return;
    }
    for (let offset = 0; offset < frame.length; offset += MYSQL_MAX_PACKET_PAYLOAD) {
      const uncompressedPayload = frame.subarray(offset, offset + MYSQL_MAX_PACKET_PAYLOAD);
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
      reject(new Error('Cannot write to a closed connection'));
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
