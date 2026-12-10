// 跨任意字节切分边界的增量 UTF-8 解码器与物理字节偏移游标
// 遵循 RFC 3629 与最大合法前缀重同步规则，在真正 EOF 前保持末尾不完整多字节序列待定

import { DecodedCharSpan, StreamDiagnostic, Utf8CursorSnapshot } from '../types/stream-types';

export interface Utf8StepOutcome {
  readonly chars: readonly DecodedCharSpan[];
  readonly diagnostics: readonly StreamDiagnostic[];
}

export class Utf8ByteCursor {
  private nextByteOffset = 0;
  private expectedLen = 0;
  private pendingBytes: number[] = [];
  private malformedCount = 0;

  public get totalBytesFed(): number { return this.nextByteOffset + this.pendingBytes.length; }
  public get pendingByteLength(): number { return this.pendingBytes.length; }
  public get malformedSequenceCount(): number { return this.malformedCount; }

  public feedByte(byte: number): Utf8StepOutcome {
    const chars: DecodedCharSpan[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    this.consumeSingleByte(byte & 0xff, chars, diagnostics);
    return { chars, diagnostics };
  }

  public feedChunk(chunk: Uint8Array): Utf8StepOutcome {
    const chars: DecodedCharSpan[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    for (let i = 0; i < chunk.length; i += 1) {
      this.consumeSingleByte(chunk[i]!, chars, diagnostics);
    }
    return { chars, diagnostics };
  }

  public finishEof(): Utf8StepOutcome {
    if (this.pendingBytes.length === 0) return { chars: [], diagnostics: [] };
    const spanStart = this.nextByteOffset;
    const spanEnd = spanStart + this.pendingBytes.length;
    const hexList = this.pendingBytes.map((b) => `0x${b.toString(16).padStart(2, '0')}`).join(' ');
    this.nextByteOffset = spanEnd;
    this.pendingBytes = [];
    this.expectedLen = 0;
    this.malformedCount += 1;

    const diagnostic: StreamDiagnostic = {
      code: 'UTF8_TRUNCATED_AT_EOF',
      severity: 'error',
      layer: 'utf8',
      startByteOffset: spanStart,
      endByteOffset: spanEnd,
      message: `流结束处存在未闭合的 UTF-8 多字节序列（${hexList}）`,
    };
    const replacement: DecodedCharSpan = { text: '\uFFFD', codePoint: 0xfffd, byteStart: spanStart, byteEnd: spanEnd };
    return { chars: [replacement], diagnostics: [diagnostic] };
  }

  public resetForResync(alignedByteOffset: number): void {
    this.nextByteOffset = alignedByteOffset;
    this.pendingBytes = [];
    this.expectedLen = 0;
  }

  public exportSnapshot(): Utf8CursorSnapshot {
    return {
      nextByteOffset: this.nextByteOffset,
      expectedLen: this.expectedLen,
      pendingBytes: [...this.pendingBytes],
      malformedCount: this.malformedCount,
    };
  }

  public restoreSnapshot(snapshot: Utf8CursorSnapshot): void {
    if (
      !Number.isInteger(snapshot.nextByteOffset) || snapshot.nextByteOffset < 0 ||
      !Number.isInteger(snapshot.expectedLen) || snapshot.expectedLen < 0 || snapshot.expectedLen > 4 ||
      snapshot.pendingBytes.length > 3
    ) {
      throw new Error('UTF-8 游标快照字段超出合法边界');
    }
    this.nextByteOffset = snapshot.nextByteOffset;
    this.expectedLen = snapshot.expectedLen;
    this.pendingBytes = [...snapshot.pendingBytes];
    this.malformedCount = snapshot.malformedCount;
  }

  private consumeSingleByte(byte: number, chars: DecodedCharSpan[], diagnostics: StreamDiagnostic[]): void {
    if (this.pendingBytes.length > 0) {
      if (this.isValidContinuation(byte)) {
        this.pendingBytes.push(byte);
        if (this.pendingBytes.length === this.expectedLen) {
          const codePoint = this.decodePendingCodePoint();
          const byteStart = this.nextByteOffset;
          const byteEnd = byteStart + this.expectedLen;
          this.nextByteOffset = byteEnd;
          this.pendingBytes = [];
          this.expectedLen = 0;
          chars.push({ text: String.fromCodePoint(codePoint), codePoint, byteStart, byteEnd });
        }
        return;
      }

      const brokenStart = this.nextByteOffset;
      const brokenEnd = brokenStart + this.pendingBytes.length;
      const hexSeq = this.pendingBytes.map((b) => `0x${b.toString(16).padStart(2, '0')}`).join(' ');
      this.nextByteOffset = brokenEnd;
      this.pendingBytes = [];
      this.expectedLen = 0;
      this.malformedCount += 1;

      diagnostics.push({
        code: 'UTF8_MALFORMED_SEQUENCE',
        severity: 'error',
        layer: 'utf8',
        startByteOffset: brokenStart,
        endByteOffset: brokenEnd,
        message: `UTF-8 多字节序列缺少有效续字节（已缓序列 ${hexSeq}，遇到 0x${byte.toString(16).padStart(2, '0')}）`,
      });
      chars.push({ text: '\uFFFD', codePoint: 0xfffd, byteStart: brokenStart, byteEnd: brokenEnd });
    }

    if (byte <= 0x7f) {
      const start = this.nextByteOffset;
      this.nextByteOffset += 1;
      chars.push({ text: String.fromCharCode(byte), codePoint: byte, byteStart: start, byteEnd: start + 1 });
      return;
    }
    if (byte >= 0xc2 && byte <= 0xdf) {
      this.pendingBytes = [byte];
      this.expectedLen = 2;
      return;
    }
    if (byte >= 0xe0 && byte <= 0xef) {
      this.pendingBytes = [byte];
      this.expectedLen = 3;
      return;
    }
    if (byte >= 0xf0 && byte <= 0xf4) {
      this.pendingBytes = [byte];
      this.expectedLen = 4;
      return;
    }

    const badStart = this.nextByteOffset;
    this.nextByteOffset += 1;
    this.malformedCount += 1;
    diagnostics.push({
      code: 'UTF8_INVALID_BYTE',
      severity: 'error',
      layer: 'utf8',
      startByteOffset: badStart,
      endByteOffset: badStart + 1,
      message: `遇到非法 UTF-8 起始字节 0x${byte.toString(16).padStart(2, '0')}`,
    });
    chars.push({ text: '\uFFFD', codePoint: 0xfffd, byteStart: badStart, byteEnd: badStart + 1 });
  }

  private isValidContinuation(byte: number): boolean {
    const lead = this.pendingBytes[0]!;
    if (this.pendingBytes.length === 1) {
      if (lead === 0xe0) return byte >= 0xa0 && byte <= 0xbf;
      if (lead === 0xed) return byte >= 0x80 && byte <= 0x9f;
      if (lead === 0xf0) return byte >= 0x90 && byte <= 0xbf;
      if (lead === 0xf4) return byte >= 0x80 && byte <= 0x8f;
    }
    return byte >= 0x80 && byte <= 0xbf;
  }

  private decodePendingCodePoint(): number {
    const [b0 = 0, b1 = 0, b2 = 0, b3 = 0] = this.pendingBytes;
    if (this.expectedLen === 2) return ((b0 & 0x1f) << 6) | (b1 & 0x3f);
    if (this.expectedLen === 3) return ((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f);
    return ((b0 & 0x07) << 18) | ((b1 & 0x3f) << 12) | ((b2 & 0x3f) << 6) | (b3 & 0x3f);
  }
}
