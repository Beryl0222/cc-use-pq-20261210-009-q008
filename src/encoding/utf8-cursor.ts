// 跨任意字节切分边界的增量 UTF-8 解码器与双坐标（物理/逻辑）字节偏移游标
// 输入为传输层还原后的逻辑字节，但每个逻辑字节都携带其在原始输入流中的物理字节区间；
// 产出字符与诊断的 byteStart/byteEnd 一律对应原始物理字节偏移，遵循 RFC 3629 与最大合法前缀重同步规则，
// 在真正 EOF 前保持末尾不完整多字节序列待定

import { DecodedCharSpan, StreamDiagnostic, Utf8CursorSnapshot } from '../types/stream-types';

export interface Utf8StepOutcome {
  readonly chars: readonly DecodedCharSpan[];
  readonly diagnostics: readonly StreamDiagnostic[];
}

interface PendingByte {
  readonly byte: number;
  readonly physicalStart: number;
  readonly physicalEnd: number;
}

export class Utf8ByteCursor {
  // 还原后逻辑字节流的虚拟偏移
  private nextByteOffset = 0;
  // 原始输入流的物理偏移（权威游标，断点续解以此为准）
  private nextPhysicalByteOffset = 0;
  private expectedLen = 0;
  private pending: PendingByte[] = [];
  private malformedCount = 0;

  /** 已消费的逻辑字节数（含待定序列） */
  public get totalBytesFed(): number { return this.nextByteOffset + this.pending.length; }
  /** 已消费的原始物理字节数（含待定序列各自占据的物理区间右端） */
  public get totalPhysicalBytesFed(): number {
    if (this.pending.length > 0) {
      const last = this.pending[this.pending.length - 1]!;
      return Math.max(this.nextPhysicalByteOffset, last.physicalEnd);
    }
    return this.nextPhysicalByteOffset;
  }
  public get pendingByteLength(): number { return this.pending.length; }
  /** 待定多字节序列在原始输入流上覆盖的物理字节预算（含序列之间可能存在的软换行等间隙） */
  public get pendingPhysicalByteLength(): number {
    if (this.pending.length === 0) return 0;
    const first = this.pending[0]!;
    const last = this.pending[this.pending.length - 1]!;
    return last.physicalEnd - first.physicalStart;
  }
  public get malformedSequenceCount(): number { return this.malformedCount; }

  /**
   * 喂入一个还原后的逻辑字节。
   * @param byte 逻辑字节值 0..255
   * @param physicalStart 该字节在原始输入流中的物理起始偏移；缺省按物理游标顺序占 1 个物理字节
   * @param physicalEnd 该字节在原始输入流中的物理末端偏移；QP 的 =XX 还原字节会占据 3 个物理字节
   */
  public feedByte(byte: number, physicalStart?: number, physicalEnd?: number): Utf8StepOutcome {
    const start = physicalStart ?? this.nextPhysicalByteOffset;
    const end = physicalEnd ?? start + 1;
    this.nextPhysicalByteOffset = Math.max(this.nextPhysicalByteOffset, end);
    const chars: DecodedCharSpan[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    this.consumeSingleByte(byte & 0xff, start, end, chars, diagnostics);
    return { chars, diagnostics };
  }

  /** 喂入一段连续逻辑字节，物理区间默认连续 */
  public feedChunk(chunk: Uint8Array, physicalBase?: number): Utf8StepOutcome {
    const base = physicalBase ?? this.nextPhysicalByteOffset;
    const chars: DecodedCharSpan[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    for (let i = 0; i < chunk.length; i += 1) {
      this.consumeSingleByte(chunk[i]!, base + i, base + i + 1, chars, diagnostics);
    }
    this.nextPhysicalByteOffset = Math.max(this.nextPhysicalByteOffset, base + chunk.length);
    return { chars, diagnostics };
  }

  public finishEof(): Utf8StepOutcome {
    if (this.pending.length === 0) return { chars: [], diagnostics: [] };
    const spanStart = this.pending[0]!.physicalStart;
    const spanEnd = this.pending[this.pending.length - 1]!.physicalEnd;
    const virtualStart = this.nextByteOffset;
    const hexList = this.pending.map((p) => `0x${p.byte.toString(16).padStart(2, '0')}`).join(' ');
    this.nextByteOffset = virtualStart + this.pending.length;
    this.nextPhysicalByteOffset = Math.max(this.nextPhysicalByteOffset, spanEnd);
    this.pending = [];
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
    const replacement: DecodedCharSpan = { text: '�', codePoint: 0xfffd, byteStart: spanStart, byteEnd: spanEnd };
    return { chars: [replacement], diagnostics: [diagnostic] };
  }

  /**
   * 故障重同步：清空半字符挂起，但保持物理偏移单调前进（不回退已消费字节）。
   * 逻辑虚拟偏移清零重建，物理偏移沿用当前权威游标。
   */
  public resetForResync(): void {
    this.nextByteOffset = 0;
    this.pending = [];
    this.expectedLen = 0;
  }

  public exportSnapshot(): Utf8CursorSnapshot {
    return {
      nextByteOffset: this.nextByteOffset,
      nextPhysicalByteOffset: this.nextPhysicalByteOffset,
      expectedLen: this.expectedLen,
      pendingBytes: this.pending.map((p) => p.byte),
      pendingPhysicalStarts: this.pending.map((p) => p.physicalStart),
      pendingPhysicalEnds: this.pending.map((p) => p.physicalEnd),
      malformedCount: this.malformedCount,
    };
  }

  public restoreSnapshot(snapshot: Utf8CursorSnapshot): void {
    if (
      !Number.isInteger(snapshot.nextByteOffset) || snapshot.nextByteOffset < 0 ||
      !Number.isInteger(snapshot.nextPhysicalByteOffset) || snapshot.nextPhysicalByteOffset < 0 ||
      !Number.isInteger(snapshot.expectedLen) || snapshot.expectedLen < 0 || snapshot.expectedLen > 4 ||
      snapshot.pendingBytes.length > 3 ||
      !Array.isArray(snapshot.pendingPhysicalStarts) ||
      snapshot.pendingPhysicalStarts.length !== snapshot.pendingBytes.length ||
      !Array.isArray(snapshot.pendingPhysicalEnds) ||
      snapshot.pendingPhysicalEnds.length !== snapshot.pendingBytes.length
    ) {
      throw new Error('UTF-8 游标快照字段超出合法边界');
    }
    this.nextByteOffset = snapshot.nextByteOffset;
    this.nextPhysicalByteOffset = snapshot.nextPhysicalByteOffset;
    this.expectedLen = snapshot.expectedLen;
    this.pending = snapshot.pendingBytes.map((byte, idx) => ({
      byte,
      physicalStart: snapshot.pendingPhysicalStarts[idx]!,
      physicalEnd: snapshot.pendingPhysicalEnds[idx]!,
    }));
    this.malformedCount = snapshot.malformedCount;
  }

  private consumeSingleByte(byte: number, physicalStart: number, physicalEnd: number, chars: DecodedCharSpan[], diagnostics: StreamDiagnostic[]): void {
    if (this.pending.length > 0) {
      if (this.isValidContinuation(byte)) {
        this.pending.push({ byte, physicalStart, physicalEnd });
        if (this.pending.length === this.expectedLen) {
          const codePoint = this.decodePendingCodePoint();
          const byteStart = this.pending[0]!.physicalStart;
          const byteEnd = this.pending[this.pending.length - 1]!.physicalEnd;
          this.nextByteOffset += this.expectedLen;
          this.nextPhysicalByteOffset = Math.max(this.nextPhysicalByteOffset, byteEnd);
          this.pending = [];
          this.expectedLen = 0;
          chars.push({ text: String.fromCodePoint(codePoint), codePoint, byteStart, byteEnd });
        }
        return;
      }

      const brokenStart = this.pending[0]!.physicalStart;
      const brokenEnd = this.pending[this.pending.length - 1]!.physicalEnd;
      const hexSeq = this.pending.map((p) => `0x${p.byte.toString(16).padStart(2, '0')}`).join(' ');
      this.nextByteOffset += this.pending.length;
      this.nextPhysicalByteOffset = Math.max(this.nextPhysicalByteOffset, brokenEnd);
      this.pending = [];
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
      chars.push({ text: '�', codePoint: 0xfffd, byteStart: brokenStart, byteEnd: brokenEnd });
    }

    if (byte <= 0x7f) {
      this.nextByteOffset += 1;
      this.nextPhysicalByteOffset = Math.max(this.nextPhysicalByteOffset, physicalEnd);
      chars.push({ text: String.fromCharCode(byte), codePoint: byte, byteStart: physicalStart, byteEnd: physicalEnd });
      return;
    }
    if (byte >= 0xc2 && byte <= 0xdf) {
      this.pending = [{ byte, physicalStart, physicalEnd }];
      this.expectedLen = 2;
      return;
    }
    if (byte >= 0xe0 && byte <= 0xef) {
      this.pending = [{ byte, physicalStart, physicalEnd }];
      this.expectedLen = 3;
      return;
    }
    if (byte >= 0xf0 && byte <= 0xf4) {
      this.pending = [{ byte, physicalStart, physicalEnd }];
      this.expectedLen = 4;
      return;
    }

    this.nextByteOffset += 1;
    this.nextPhysicalByteOffset = Math.max(this.nextPhysicalByteOffset, physicalEnd);
    this.malformedCount += 1;
    diagnostics.push({
      code: 'UTF8_INVALID_BYTE',
      severity: 'error',
      layer: 'utf8',
      startByteOffset: physicalStart,
      endByteOffset: physicalEnd,
      message: `遇到非法 UTF-8 起始字节 0x${byte.toString(16).padStart(2, '0')}`,
    });
    chars.push({ text: '�', codePoint: 0xfffd, byteStart: physicalStart, byteEnd: physicalEnd });
  }

  private isValidContinuation(byte: number): boolean {
    const lead = this.pending[0]!.byte;
    if (this.pending.length === 1) {
      if (lead === 0xe0) return byte >= 0xa0 && byte <= 0xbf;
      if (lead === 0xed) return byte >= 0x80 && byte <= 0x9f;
      if (lead === 0xf0) return byte >= 0x90 && byte <= 0xbf;
      if (lead === 0xf4) return byte >= 0x80 && byte <= 0x8f;
    }
    return byte >= 0x80 && byte <= 0xbf;
  }

  private decodePendingCodePoint(): number {
    const [b0 = 0, b1 = 0, b2 = 0, b3 = 0] = this.pending.map((p) => p.byte);
    if (this.expectedLen === 2) return ((b0 & 0x1f) << 6) | (b1 & 0x3f);
    if (this.expectedLen === 3) return ((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f);
    return ((b0 & 0x07) << 18) | ((b1 & 0x3f) << 12) | ((b2 & 0x3f) << 6) | (b3 & 0x3f);
  }
}
