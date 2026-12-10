// 流内传输编码即时切换层：物理字节 -> Quoted-Printable 还原 -> 逻辑字节
// 在逻辑字节流上扫描 <?sc-encoding mode="raw|qp"?> 处理指令并即时切换解码模式；
// 物理偏移（原始输入流）与逻辑偏移（还原后字节流）双坐标全程分离，
// 所有对外诊断与字节区间均标定原始物理字节区间，支持任意分块挂起与断点快照

import {
  StreamDiagnostic, TransportDecoderSnapshot, TransportEncodingMode,
} from '../types/stream-types';

export interface LogicalByte {
  readonly byte: number;
  readonly physicalStart: number;
  readonly physicalEnd: number;
}

export interface TransportStepOutcome {
  readonly logical: readonly LogicalByte[];
  readonly diagnostics: readonly StreamDiagnostic[];
}

type QpState = 'idle' | 'eq_seen' | 'eq_hex' | 'eq_cr';

type PiParserState =
  | 'idle' | 'lt' | 'pi_open' | 'target' | 'target_question'
  | 'ws' | 'ws_question' | 'attr_name' | 'attr_after_name' | 'attr_before_val'
  | 'attr_val_dq' | 'attr_val_sq' | 'attr_val_dq_question' | 'attr_val_sq_question';

const PI_TARGET = 'sc-encoding';
const PI_MAX_PROBE_BYTES = 256;

function isHexDigit(byte: number): boolean {
  return (byte >= 0x30 && byte <= 0x39) || (byte >= 0x41 && byte <= 0x46) || (byte >= 0x61 && byte <= 0x66);
}

function hexValue(byte: number): number {
  if (byte >= 0x30 && byte <= 0x39) return byte - 0x30;
  if (byte >= 0x41 && byte <= 0x46) return byte - 0x41 + 10;
  return byte - 0x61 + 10;
}

function isNameStart(byte: number): boolean {
  return (byte >= 0x41 && byte <= 0x5a) || (byte >= 0x61 && byte <= 0x7a) || byte === 0x5f;
}

function isNameChar(byte: number): boolean {
  return isNameStart(byte) || (byte >= 0x30 && byte <= 0x39) || byte === 0x2d || byte === 0x3a;
}

function isWhitespace(byte: number): boolean {
  return byte === 0x20 || byte === 0x09 || byte === 0x0d || byte === 0x0a;
}

export class TransportDecoder {
  private mode: TransportEncodingMode = 'raw';
  private physicalOffset = 0;
  private logicalOffset = 0;

  private qpState: QpState = 'idle';
  private qpHexNibble = 0;
  private qpEscapeStart = 0;

  private piProbeActive = false;
  private piProbeBytes: LogicalByte[] = [];
  private piParserState: PiParserState = 'idle';

  public get currentMode(): TransportEncodingMode { return this.mode; }
  /** 已消费的原始物理字节数（权威断点偏移） */
  public get totalPhysicalBytes(): number { return this.physicalOffset; }
  public get totalLogicalBytes(): number { return this.logicalOffset; }

  /** 传输层自身挂起（QP 残缺转义或 PI 探测前缀）占用的物理字节预算 */
  public get pendingPhysicalByteLength(): number {
    if (this.qpState !== 'idle') return this.physicalOffset - this.qpEscapeStart;
    if (this.piProbeActive && this.piProbeBytes.length > 0) {
      return this.physicalOffset - this.piProbeBytes[0]!.physicalStart;
    }
    return 0;
  }

  /**
   * 喂入一个原始物理字节。
   * @param shielded 当前物理字节对应的词法位置是否处于屏蔽上下文
   *                 （RAW 原文块 / 注释块 / tool_event JSON 字符串字面量 / 故障重同步等）；
   *                 屏蔽上下文中只做 QP 还原，绝不识别处理指令
   */
  public feedPhysicalByte(byte: number, shielded: boolean): TransportStepOutcome {
    const value = byte & 0xff;
    const physicalStart = this.physicalOffset;
    const physicalEnd = physicalStart + 1;
    this.physicalOffset = physicalEnd;

    const logical: LogicalByte[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    this.decodeStageQp(value, physicalStart, physicalEnd, shielded, logical, diagnostics);
    return { logical, diagnostics };
  }

  public finishEof(): TransportStepOutcome {
    const logical: LogicalByte[] = [];
    const diagnostics: StreamDiagnostic[] = [];

    if (this.qpState !== 'idle') {
      diagnostics.push(this.makeDiag(
        'QP_TRUNCATED_AT_EOF',
        this.qpEscapeStart,
        this.physicalOffset,
        '流结束处存在未闭合的 Quoted-Printable 转义残缺前缀（"="、"=X" 或 "=\\r"）',
      ));
      if (this.qpState === 'eq_hex') {
        this.emitLogical(0x3d, this.qpEscapeStart, this.qpEscapeStart + 1, logical);
        this.emitLogical(this.qpHexNibble <= 9 ? this.qpHexNibble + 0x30 : this.qpHexNibble + 0x61 - 10, this.qpEscapeStart + 1, this.qpEscapeStart + 2, logical);
      } else if (this.qpState === 'eq_cr') {
        this.emitLogical(0x3d, this.qpEscapeStart, this.qpEscapeStart + 1, logical);
        this.emitLogical(0x0d, this.qpEscapeStart + 1, this.qpEscapeStart + 2, logical);
      } else {
        this.emitLogical(0x3d, this.qpEscapeStart, this.qpEscapeStart + 1, logical);
      }
      this.qpState = 'idle';
    }

    if (this.piProbeActive) {
      const buffered = this.piProbeBytes;
      this.piProbeActive = false;
      this.piProbeBytes = [];
      this.piParserState = 'idle';
      for (const item of buffered) this.emitLogical(item.byte, item.physicalStart, item.physicalEnd, logical);
    }

    return { logical, diagnostics };
  }

  /**
   * 故障重同步：丢弃所有 QP/PI 挂起状态，但保持物理偏移单调前进（不回退已消费字节）；
   * 传输编码模式保持故障发生时的模式不变（屏障本身可能以该模式的转义形式书写）。
   */
  public resetForResync(): void {
    this.qpState = 'idle';
    this.piProbeActive = false;
    this.piProbeBytes = [];
    this.piParserState = 'idle';
  }

  public exportSnapshot(): TransportDecoderSnapshot {
    return {
      mode: this.mode,
      physicalOffset: this.physicalOffset,
      logicalOffset: this.logicalOffset,
      qpState: this.qpState,
      qpHexNibble: this.qpHexNibble,
      qpEscapeStart: this.qpEscapeStart,
      qpHeldPhysicalStart: this.qpEscapeStart,
      piProbeActive: this.piProbeActive,
      piProbeBytes: this.piProbeBytes.map((b) => b.byte),
      piProbePhysicalStarts: this.piProbeBytes.map((b) => b.physicalStart),
      piParserState: this.piParserState,
    };
  }

  public restoreSnapshot(snapshot: TransportDecoderSnapshot): void {
    if (snapshot.mode !== 'raw' && snapshot.mode !== 'qp') throw new Error('传输层快照编码模式非法');
    if (
      !Number.isInteger(snapshot.physicalOffset) || snapshot.physicalOffset < 0 ||
      !Number.isInteger(snapshot.logicalOffset) || snapshot.logicalOffset < 0 ||
      !Array.isArray(snapshot.piProbeBytes) ||
      snapshot.piProbeBytes.length !== snapshot.piProbePhysicalStarts.length
    ) {
      throw new Error('传输层快照字段超出合法边界');
    }
    this.mode = snapshot.mode;
    this.physicalOffset = snapshot.physicalOffset;
    this.logicalOffset = snapshot.logicalOffset;
    this.qpState = snapshot.qpState;
    this.qpHexNibble = snapshot.qpHexNibble;
    this.qpEscapeStart = snapshot.qpEscapeStart;
    this.piProbeActive = snapshot.piProbeActive;
    this.piProbeBytes = snapshot.piProbeBytes.map((byte, idx) => ({
      byte,
      physicalStart: snapshot.piProbePhysicalStarts[idx]!,
      physicalEnd: snapshot.piProbePhysicalStarts[idx]! + 1,
    }));
    this.piParserState = snapshot.piParserState as PiParserState;
  }

  // ---- 阶段 A：Quoted-Printable 传输解码（任何上下文都执行，仅 PI 识别受屏蔽约束） ----

  private decodeStageQp(byte: number, physicalStart: number, physicalEnd: number, shielded: boolean, logical: LogicalByte[], diagnostics: StreamDiagnostic[]): void {
    if (this.mode !== 'qp') {
      this.dispatchLogical(byte, physicalStart, physicalEnd, shielded, logical, diagnostics);
      return;
    }

    switch (this.qpState) {
      case 'idle':
        if (byte === 0x3d) {
          this.qpState = 'eq_seen';
          this.qpEscapeStart = physicalStart;
          return;
        }
        this.dispatchLogical(byte, physicalStart, physicalEnd, shielded, logical, diagnostics);
        return;

      case 'eq_seen':
        if (byte === 0x0d) { this.qpState = 'eq_cr'; return; }
        if (byte === 0x0a) { this.qpState = 'idle'; return; }
        if (isHexDigit(byte)) {
          this.qpState = 'eq_hex';
          this.qpHexNibble = hexValue(byte);
          return;
        }
        diagnostics.push(this.makeDiag(
          'QP_INVALID_ESCAPE',
          this.qpEscapeStart,
          physicalEnd,
          `遇到非法 Quoted-Printable 转义 "=${String.fromCharCode(byte)}"，已按普通字面量恢复`,
        ));
        this.qpState = 'idle';
        this.dispatchLogical(0x3d, this.qpEscapeStart, this.qpEscapeStart + 1, shielded, logical, diagnostics);
        this.dispatchLogical(byte, physicalStart, physicalEnd, shielded, logical, diagnostics);
        return;

      case 'eq_cr':
        if (byte === 0x0a) { this.qpState = 'idle'; return; }
        diagnostics.push(this.makeDiag(
          'QP_INVALID_ESCAPE',
          this.qpEscapeStart,
          physicalStart,
          '软换行前缀 "=\\r" 后缺少 "\\n"，已按普通字面量恢复',
        ));
        this.qpState = 'idle';
        this.dispatchLogical(0x3d, this.qpEscapeStart, this.qpEscapeStart + 1, shielded, logical, diagnostics);
        this.dispatchLogical(0x0d, this.qpEscapeStart + 1, this.qpEscapeStart + 2, shielded, logical, diagnostics);
        this.dispatchLogical(byte, physicalStart, physicalEnd, shielded, logical, diagnostics);
        return;

      case 'eq_hex': {
        if (isHexDigit(byte)) {
          const decoded = (this.qpHexNibble << 4) | hexValue(byte);
          const escapeStart = this.qpEscapeStart;
          this.qpState = 'idle';
          // 还原出的单字节占据整个 =XX 三物理字节区间，保证下游 UTF-8/词法坐标标定原始流
          this.dispatchLogical(decoded, escapeStart, physicalEnd, shielded, logical, diagnostics);
          return;
        }
        diagnostics.push(this.makeDiag(
          'QP_INVALID_ESCAPE',
          this.qpEscapeStart,
          physicalEnd,
          `遇到非法 Quoted-Printable 转义 "=${this.qpHexNibble.toString(16).toUpperCase()}${String.fromCharCode(byte)}"，已按普通字面量恢复`,
        ));
        const eqStart = this.qpEscapeStart;
        const nibbleChar = this.qpHexNibble <= 9 ? this.qpHexNibble + 0x30 : this.qpHexNibble + 0x61 - 10;
        this.qpState = 'idle';
        this.dispatchLogical(0x3d, eqStart, eqStart + 1, shielded, logical, diagnostics);
        this.dispatchLogical(nibbleChar, eqStart + 1, eqStart + 2, shielded, logical, diagnostics);
        this.dispatchLogical(byte, physicalStart, physicalEnd, shielded, logical, diagnostics);
        return;
      }
    }
  }

  // ---- 阶段 B：处理指令扫描（仅顶层/普通口播结构位置生效） ----

  private dispatchLogical(byte: number, physicalStart: number, physicalEnd: number, shielded: boolean, logical: LogicalByte[], diagnostics: StreamDiagnostic[]): void {
    if (shielded) {
      this.abortPiProbe(logical);
      this.emitLogical(byte, physicalStart, physicalEnd, logical);
      return;
    }
    if (!this.piProbeActive) {
      if (byte !== 0x3c) {
        this.emitLogical(byte, physicalStart, physicalEnd, logical);
        return;
      }
      this.piProbeActive = true;
      this.piParserState = 'lt';
      this.piProbeBytes = [{ byte, physicalStart, physicalEnd }];
      return;
    }
    this.advancePiProbe(byte, physicalStart, physicalEnd, logical, diagnostics);
  }

  private advancePiProbe(byte: number, physicalStart: number, physicalEnd: number, logical: LogicalByte[], diagnostics: StreamDiagnostic[]): void {
    const state = this.piParserState;

    if (this.piProbeBytes.length >= PI_MAX_PROBE_BYTES) {
      this.abortPiProbe(logical);
      this.emitLogical(byte, physicalStart, physicalEnd, logical);
      return;
    }

    switch (state) {
      case 'lt':
        if (byte === 0x3f) { this.piParserState = 'pi_open'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x3c) {
          const first = this.piProbeBytes[0]!;
          this.piProbeBytes = [{ byte, physicalStart, physicalEnd }];
          this.emitLogical(first.byte, first.physicalStart, first.physicalEnd, logical);
          return;
        }
        break;

      case 'pi_open':
        if (isNameStart(byte)) { this.piParserState = 'target'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        break;

      case 'target':
        if (isNameChar(byte)) { this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (isWhitespace(byte)) { this.piParserState = 'ws'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x3f) { this.piParserState = 'target_question'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        break;

      case 'target_question':
        if (byte === 0x3e) { this.bufferProbeByte(byte, physicalStart, physicalEnd); this.completePiProbe(diagnostics, logical); return; }
        break;

      case 'ws':
        if (isWhitespace(byte)) { this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x3f) { this.piParserState = 'ws_question'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (isNameStart(byte)) {
          this.piParserState = 'attr_name';
          this.bufferProbeByte(byte, physicalStart, physicalEnd);
          return;
        }
        break;

      case 'ws_question':
        if (byte === 0x3e) { this.bufferProbeByte(byte, physicalStart, physicalEnd); this.completePiProbe(diagnostics, logical); return; }
        break;

      case 'attr_name':
        if (isNameChar(byte)) { this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (isWhitespace(byte)) { this.piParserState = 'attr_after_name'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x3d) { this.piParserState = 'attr_before_val'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        break;

      case 'attr_after_name':
        if (isWhitespace(byte)) { this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x3d) { this.piParserState = 'attr_before_val'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        break;

      case 'attr_before_val':
        if (isWhitespace(byte)) { this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x22) { this.piParserState = 'attr_val_dq'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x27) { this.piParserState = 'attr_val_sq'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        break;

      case 'attr_val_dq':
        if (byte === 0x22) { this.piParserState = 'ws'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x3f) { this.piParserState = 'attr_val_dq_question'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        this.bufferProbeByte(byte, physicalStart, physicalEnd);
        return;

      case 'attr_val_sq':
        if (byte === 0x27) { this.piParserState = 'ws'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        if (byte === 0x3f) { this.piParserState = 'attr_val_sq_question'; this.bufferProbeByte(byte, physicalStart, physicalEnd); return; }
        this.bufferProbeByte(byte, physicalStart, physicalEnd);
        return;

      case 'attr_val_dq_question':
        if (byte === 0x3e) { this.bufferProbeByte(byte, physicalStart, physicalEnd); this.completePiProbe(diagnostics, logical); return; }
        // '?' 已在进入本子状态时缓冲过，这里只补当前字符并回到双引号值状态
        this.piParserState = 'attr_val_dq';
        this.bufferProbeByte(byte, physicalStart, physicalEnd);
        return;

      case 'attr_val_sq_question':
        if (byte === 0x3e) { this.bufferProbeByte(byte, physicalStart, physicalEnd); this.completePiProbe(diagnostics, logical); return; }
        this.piParserState = 'attr_val_sq';
        this.bufferProbeByte(byte, physicalStart, physicalEnd);
        return;

      default:
        break;
    }

    // 任何状态下出现不符合 PI 语法的字节：探测失败，整体按普通文本回放
    this.abortPiProbe(logical);
    this.emitLogical(byte, physicalStart, physicalEnd, logical);
  }

  private completePiProbe(diagnostics: StreamDiagnostic[], logical: LogicalByte[]): void {
    const buffered = this.piProbeBytes;
    const spanStart = buffered[0]!.physicalStart;
    const spanEnd = buffered[buffered.length - 1]!.physicalEnd;

    // 解析目标名：'<?' 之后到首个空白或 '?>' 之前
    let target = '';
    for (let i = 2; i < buffered.length; i += 1) {
      const b = buffered[i]!.byte;
      if (isWhitespace(b) || b === 0x3f) break;
      target += String.fromCharCode(b);
    }

    const attributes = this.parseProbeAttributes(buffered);
    const resetProbe = (): void => {
      this.piProbeActive = false;
      this.piProbeBytes = [];
      this.piParserState = 'idle';
    };

    if (target !== PI_TARGET) {
      diagnostics.push(this.makeDiag(
        'PI_UNKNOWN_TARGET',
        spanStart,
        spanEnd,
        `未知流内处理指令目标名 "<?${target}?>"，保持当前传输编码模式 ${this.mode} 不变`,
      ));
      const replayed = buffered;
      resetProbe();
      for (const item of replayed) this.emitLogical(item.byte, item.physicalStart, item.physicalEnd, logical);
      return;
    }

    const modeValue = attributes.mode;
    if (modeValue !== 'raw' && modeValue !== 'qp') {
      diagnostics.push(this.makeDiag(
        'PI_INVALID_MODE',
        spanStart,
        spanEnd,
        `处理指令 mode 属性值非法："${modeValue ?? ''}"，保持当前传输编码模式 ${this.mode} 不变`,
      ));
      const replayed = buffered;
      resetProbe();
      for (const item of replayed) this.emitLogical(item.byte, item.physicalStart, item.physicalEnd, logical);
      return;
    }

    // 合法指令：从闭合 ?> 后的紧邻下一个物理字节起切换模式，指令本身不产出任何逻辑字节
    resetProbe();
    this.mode = modeValue;
  }

  private parseProbeAttributes(buffered: readonly LogicalByte[]): Record<string, string> {
    const attrs: Record<string, string> = {};
    let i = 2;
    while (i < buffered.length && !isWhitespace(buffered[i]!.byte) && buffered[i]!.byte !== 0x3f) i += 1;
    while (i < buffered.length) {
      while (i < buffered.length && isWhitespace(buffered[i]!.byte)) i += 1;
      if (i >= buffered.length || buffered[i]!.byte === 0x3f) break;
      let name = '';
      while (i < buffered.length && isNameChar(buffered[i]!.byte)) {
        name += String.fromCharCode(buffered[i]!.byte);
        i += 1;
      }
      while (i < buffered.length && isWhitespace(buffered[i]!.byte)) i += 1;
      if (i >= buffered.length || buffered[i]!.byte !== 0x3d) break;
      i += 1;
      while (i < buffered.length && isWhitespace(buffered[i]!.byte)) i += 1;
      if (i >= buffered.length) break;
      const quote = buffered[i]!.byte;
      if (quote !== 0x22 && quote !== 0x27) break;
      i += 1;
      let value = '';
      while (i < buffered.length && buffered[i]!.byte !== quote && buffered[i]!.byte !== 0x3f) {
        value += String.fromCharCode(buffered[i]!.byte);
        i += 1;
      }
      if (i < buffered.length && buffered[i]!.byte === quote) i += 1;
      attrs[name] = value;
    }
    return attrs;
  }

  private abortPiProbe(logical: LogicalByte[]): void {
    if (!this.piProbeActive) return;
    const buffered = this.piProbeBytes;
    this.piProbeActive = false;
    this.piProbeBytes = [];
    this.piParserState = 'idle';
    for (const item of buffered) this.emitLogical(item.byte, item.physicalStart, item.physicalEnd, logical);
  }

  private bufferProbeByte(byte: number, physicalStart: number, physicalEnd: number): void {
    this.piProbeBytes.push({ byte, physicalStart, physicalEnd });
  }

  private emitLogical(byte: number, physicalStart: number, physicalEnd: number, logical: LogicalByte[]): void {
    this.logicalOffset += 1;
    logical.push({ byte, physicalStart, physicalEnd });
  }

  private makeDiag(code: StreamDiagnostic['code'], startByteOffset: number, endByteOffset: number, message: string): StreamDiagnostic {
    return { code, severity: 'error', layer: 'transport', startByteOffset, endByteOffset, message };
  }
}
