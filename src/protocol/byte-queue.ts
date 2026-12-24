/** Bytes that have arrived and wait to be read, in order. */
export class ByteQueue {
  private readonly chunks: Buffer[] = [];
  /** Bytes of the first chunk that were read already. */
  private offset = 0;
  private bytes = 0;

  get length(): number {
    return this.bytes;
  }

  push(chunk: Buffer): void {
    if (chunk.length === 0) return;
    this.chunks.push(chunk);
    this.bytes += chunk.length;
  }

  /** Reads four bytes as a little-endian integer and leaves them in the queue. The queue must hold them. */
  peekUInt32LE(): number {
    const first = this.chunks[0];
    if (first !== undefined && first.length - this.offset >= 4) return first.readUInt32LE(this.offset);
    let value = 0;
    let read = 0;
    let offset = this.offset;
    for (const chunk of this.chunks) {
      for (; offset < chunk.length && read < 4; offset += 1, read += 1) {
        value += (chunk[offset] ?? 0) * 2 ** (8 * read);
      }
      if (read === 4) break;
      offset = 0;
    }
    return value;
  }

  skip(length: number): void {
    this.bytes -= length;
    let remaining = length;
    while (remaining > 0) {
      const available = (this.chunks[0]?.length ?? 0) - this.offset;
      if (remaining < available) {
        this.offset += remaining;
        return;
      }
      remaining -= available;
      this.chunks.shift();
      this.offset = 0;
    }
  }

  /**
   * Removes `length` bytes, which the queue must hold. The result shares memory with the chunk it arrived in, so copy a small
   * part that is kept for long.
   */
  take(length: number): Buffer {
    const first = this.chunks[0];
    if (first !== undefined && first.length - this.offset >= length) {
      const start = this.offset;
      this.skip(length);
      return first.subarray(start, start + length);
    }
    const output = Buffer.allocUnsafe(length);
    let written = 0;
    let offset = this.offset;
    for (const chunk of this.chunks) {
      written += chunk.copy(output, written, offset, Math.min(chunk.length, offset + length - written));
      if (written === length) break;
      offset = 0;
    }
    this.skip(length);
    return output;
  }

  clear(): void {
    this.chunks.length = 0;
    this.offset = 0;
    this.bytes = 0;
  }
}
