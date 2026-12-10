// 混合文本、场控标签、原文块与工具事件闭合边界的任意切分词法状态机
// 严格保证真正 EOF 前待定前缀不提前冲刷，追踪峰值待定缓冲字节并支持 @@CUE-SYNC@@ 重同步

import { IncrementalJsonMachine } from '../json/incremental-json-machine';
import { DecodedCharSpan, JsonValue, StreamDiagnostic, StreamProcessorConfig } from '../types/stream-types';

export type RawLexerToken =
  | { readonly kind: 'text'; readonly text: string; readonly isVerbatimRaw: boolean; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'open_tag'; readonly tagName: string; readonly attributes: Readonly<Record<string, string>>; readonly selfClosing: boolean; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'close_tag'; readonly tagName: string; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'tool_event'; readonly attributes: Readonly<Record<string, string>>; readonly jsonOk: boolean; readonly jsonValue?: JsonValue; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'sync_marker'; readonly discardedByteLength: number; readonly reason: 'explicit_barrier' | 'fault_recovery'; readonly startByteOffset: number; readonly endByteOffset: number };

export interface LexerStepOutcome { readonly tokens: readonly RawLexerToken[]; readonly diagnostics: readonly StreamDiagnostic[] }

type LexerMode =
  | 'plain_text' | 'lt_dispatch' | 'bang_dispatch' | 'raw_body' | 'comment_body'
  | 'tag_name' | 'close_tag_name' | 'close_tag_ws' | 'attr_ws' | 'attr_name'
  | 'attr_after_name' | 'attr_before_val' | 'attr_val' | 'tag_self_close'
  | 'tag_error_drain' | 'tool_body' | 'tool_close_probe' | 'fault_resync';

const SYNC_SENTINEL = '@@CUE-SYNC@@';
const TOOL_CLOSE_PREFIX = '</tool_event';
const NAMED_ENTITIES: Readonly<Record<string, string>> = { lt: '<', gt: '>', amp: '&', quot: '"', apos: "'" };

function buildKmpTable(pattern: string): readonly number[] {
  const table = new Array<number>(pattern.length).fill(0);
  let prefixLen = 0;
  for (let i = 1; i < pattern.length; i += 1) {
    while (prefixLen > 0 && pattern[i] !== pattern[prefixLen]) prefixLen = table[prefixLen - 1]!;
    if (pattern[i] === pattern[prefixLen]) prefixLen += 1;
    table[i] = prefixLen;
  }
  return table;
}

const SYNC_KMP_TABLE = buildKmpTable(SYNC_SENTINEL);

export class HybridTagLexer {
  private readonly config: StreamProcessorConfig;
  private readonly jsonMachine: IncrementalJsonMachine;
  private mode: LexerMode = 'plain_text';
  private pendingBytes = 0;
  private peakBytes = 0;
  private textBuffer = '';
  private textStartByte = -1;
  private textEndByte = -1;
  private entityActive = false;
  private entityBuffer = '';
  private entityStartByte = -1;
  private syncProbeSpans: DecodedCharSpan[] = [];
  private syncProbePendingLf = false;
  private tagStartByte = 0;
  private bangBuffer = '';
  private rawContent = '';
  private rawBracketCount = 0;
  private commentDashCount = 0;
  private currentTagName = '';
  private currentAttributes: Record<string, string> = {};
  private currentAttrName = '';
  private currentAttrQuote = '"';
  private currentAttrVal = '';
  private attrEntityActive = false;
  private attrEntityBuffer = '';
  private attrEntityStartByte = -1;
  private toolOpenStartByte = 0;
  private toolAttributes: Record<string, string> = {};
  private toolCloseProbeSpans: DecodedCharSpan[] = [];
  private toolJsonDiagnosticEmitted = false;
  private faultStartByte = 0;
  private resyncMatchLen = 0;
  private resyncTrailingCr = false;
  private pendingFaultEntry: { readonly faultStartByte: number } | null = null;

  public constructor(config: StreamProcessorConfig, jsonMachine: IncrementalJsonMachine) {
    this.config = config;
    this.jsonMachine = jsonMachine;
  }

  public get currentPendingBytes(): number { return this.pendingBytes; }
  public get peakPendingBytes(): number { return this.peakBytes; }

  /**
   * 当前词法位置是否处于传输处理指令屏蔽上下文。
   * 仅顶层普通口播文本（plain_text）允许识别 <?sc-encoding?>；
   * <![RAW[...]]>、<!--...-->、<tool_event> JSON 字符串字面量及故障重同步等位置一律屏蔽。
   */
  public isTransportPiShielded(): boolean {
    // <tool_event> 载荷（含 JSON 字符串内字面量与闭合探测）、RAW 原文块、注释块、故障重同步均屏蔽；
    // 仅顶层普通口播文本（plain_text）允许识别流内传输处理指令
    if (this.mode === 'tool_body' || this.mode === 'tool_close_probe') return true;
    if (this.mode === 'raw_body' || this.mode === 'comment_body' || this.mode === 'fault_resync') return true;
    return this.mode !== 'plain_text';
  }

  /**
   * 取出本次词法步骤是否刚进入 BUFFER_LIMIT_EXCEEDED 故障重同步。
   * 管道据此联动重置传输层 QP/PI 挂起与 UTF-8 半字符，避免屏障后状态污染。
   * 读取即清除该一次性信号。
   */
  public consumeFaultEntry(): { readonly faultStartByte: number } | null {
    const signal = this.pendingFaultEntry;
    this.pendingFaultEntry = null;
    return signal;
  }

  public observeExternalPending(extraUtf8PendingBytes: number): void {
    const combined = this.pendingBytes + extraUtf8PendingBytes;
    if (combined > this.peakBytes) this.peakBytes = combined;
  }

  public feedChar(span: DecodedCharSpan, extraUtf8PendingBytes = 0): LexerStepOutcome {
    const tokens: RawLexerToken[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    this.stepChar(span, false, tokens, diagnostics);
    this.recalculatePendingBytes(span.byteEnd, extraUtf8PendingBytes, tokens, diagnostics);
    return { tokens, diagnostics };
  }

  public finishEof(eofByteOffset: number): LexerStepOutcome {
    const tokens: RawLexerToken[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    if (this.syncProbeSpans.length > 0) {
      if (this.syncProbePendingLf) {
        // EOF 前已完整匹配 @@CUE-SYNC@@ 但没有行尾：仍按显式屏障收口
        const startByte = this.syncProbeSpans[0]!.byteStart;
        const endByte = this.syncProbeSpans[this.syncProbeSpans.length - 1]!.byteEnd;
        this.syncProbeSpans = [];
        this.syncProbePendingLf = false;
        tokens.push({ kind: 'sync_marker', discardedByteLength: 0, reason: 'explicit_barrier', startByteOffset: startByte, endByteOffset: endByte });
      } else {
        const pendingProbe = [...this.syncProbeSpans];
        this.syncProbeSpans = [];
        this.syncProbePendingLf = false;
        for (const item of pendingProbe) this.stepChar(item, true, tokens, diagnostics);
      }
    }
    if (this.entityActive) this.flushBrokenEntityToText(eofByteOffset, diagnostics);

    if (this.mode === 'plain_text') this.flushPlainText(tokens);
    else if (this.mode === 'lt_dispatch') {
      if (this.config.strictEntityCheck) diagnostics.push(this.makeDiag('LEXER_UNCLOSED_TAG_AT_EOF', 'error', this.tagStartByte, eofByteOffset, '流结束处存在未闭合的 "<" 标签起始符'));
      this.appendPlainChar('<', this.tagStartByte, eofByteOffset);
      this.flushPlainText(tokens);
    } else if (this.mode === 'raw_body') {
      this.flushPlainText(tokens);
      diagnostics.push(this.makeDiag('LEXER_UNCLOSED_RAW_AT_EOF', 'error', this.tagStartByte, eofByteOffset, '流结束处存在未闭合的 <![RAW[...]]> 原文块'));
    } else if (this.mode === 'comment_body') {
      this.flushPlainText(tokens);
      diagnostics.push(this.makeDiag('LEXER_UNCLOSED_COMMENT_AT_EOF', 'error', this.tagStartByte, eofByteOffset, '流结束处存在未闭合的注释块'));
    } else if (this.mode === 'tool_body' || this.mode === 'tool_close_probe') {
      diagnostics.push(this.makeDiag('LEXER_UNCLOSED_TOOL_EVENT_AT_EOF', 'error', this.toolOpenStartByte, eofByteOffset, '流结束处存在未闭合的 <tool_event> 载荷块'));
    } else if (this.mode !== 'fault_resync') {
      this.flushPlainText(tokens);
      diagnostics.push(this.makeDiag('LEXER_UNCLOSED_TAG_AT_EOF', 'error', this.tagStartByte, eofByteOffset, `流结束处标签头未闭合（状态=${this.mode}）`));
    }
    this.mode = 'plain_text';
    this.pendingBytes = 0;
    return { tokens, diagnostics };
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      mode: this.mode, pendingBytes: this.pendingBytes, peakBytes: this.peakBytes,
      textBuffer: this.textBuffer, textStartByte: this.textStartByte, textEndByte: this.textEndByte,
      entityActive: this.entityActive, entityBuffer: this.entityBuffer, entityStartByte: this.entityStartByte,
      syncProbeSpans: structuredClone(this.syncProbeSpans), syncProbePendingLf: this.syncProbePendingLf,
      tagStartByte: this.tagStartByte,
      bangBuffer: this.bangBuffer, rawContent: this.rawContent, rawBracketCount: this.rawBracketCount,
      commentDashCount: this.commentDashCount, currentTagName: this.currentTagName,
      currentAttributes: { ...this.currentAttributes }, currentAttrName: this.currentAttrName,
      currentAttrQuote: this.currentAttrQuote, currentAttrVal: this.currentAttrVal,
      attrEntityActive: this.attrEntityActive, attrEntityBuffer: this.attrEntityBuffer,
      attrEntityStartByte: this.attrEntityStartByte, toolOpenStartByte: this.toolOpenStartByte,
      toolAttributes: { ...this.toolAttributes }, toolCloseProbeSpans: structuredClone(this.toolCloseProbeSpans),
      toolJsonDiagnosticEmitted: this.toolJsonDiagnosticEmitted,
      faultStartByte: this.faultStartByte, resyncMatchLen: this.resyncMatchLen, resyncTrailingCr: this.resyncTrailingCr,
      pendingFaultEntry: this.pendingFaultEntry ? { ...this.pendingFaultEntry } : null,
    };
  }

  public restoreSnapshot(raw: Record<string, unknown>): void {
    this.mode = raw.mode as LexerMode; this.pendingBytes = Number(raw.pendingBytes ?? 0); this.peakBytes = Number(raw.peakBytes ?? 0);
    this.textBuffer = String(raw.textBuffer ?? ''); this.textStartByte = Number(raw.textStartByte ?? -1); this.textEndByte = Number(raw.textEndByte ?? -1);
    this.entityActive = Boolean(raw.entityActive); this.entityBuffer = String(raw.entityBuffer ?? ''); this.entityStartByte = Number(raw.entityStartByte ?? -1);
    this.syncProbeSpans = structuredClone((raw.syncProbeSpans as DecodedCharSpan[]) ?? []);
    this.syncProbePendingLf = Boolean(raw.syncProbePendingLf);
    this.tagStartByte = Number(raw.tagStartByte ?? 0);
    this.bangBuffer = String(raw.bangBuffer ?? ''); this.rawContent = String(raw.rawContent ?? '');
    this.rawBracketCount = Number(raw.rawBracketCount ?? 0); this.commentDashCount = Number(raw.commentDashCount ?? 0);
    this.currentTagName = String(raw.currentTagName ?? ''); this.currentAttributes = { ...((raw.currentAttributes as Record<string, string>) ?? {}) };
    this.currentAttrName = String(raw.currentAttrName ?? ''); this.currentAttrQuote = String(raw.currentAttrQuote ?? '"');
    this.currentAttrVal = String(raw.currentAttrVal ?? ''); this.attrEntityActive = Boolean(raw.attrEntityActive);
    this.attrEntityBuffer = String(raw.attrEntityBuffer ?? ''); this.attrEntityStartByte = Number(raw.attrEntityStartByte ?? -1);
    this.toolOpenStartByte = Number(raw.toolOpenStartByte ?? 0); this.toolAttributes = { ...((raw.toolAttributes as Record<string, string>) ?? {}) };
    this.toolCloseProbeSpans = structuredClone((raw.toolCloseProbeSpans as DecodedCharSpan[]) ?? []);
    this.toolJsonDiagnosticEmitted = Boolean(raw.toolJsonDiagnosticEmitted);
    this.faultStartByte = Number(raw.faultStartByte ?? 0); this.resyncMatchLen = Number(raw.resyncMatchLen ?? 0);
    this.resyncTrailingCr = Boolean(raw.resyncTrailingCr);
    this.pendingFaultEntry = (raw.pendingFaultEntry as { faultStartByte: number } | null) ?? null;
  }

  private stepChar(span: DecodedCharSpan, bypassSyncProbe: boolean, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    switch (this.mode) {
      case 'plain_text': this.consumePlainText(span, bypassSyncProbe, tokens, diagnostics); return;
      case 'lt_dispatch': this.consumeLtDispatch(span, tokens, diagnostics); return;
      case 'bang_dispatch': this.consumeBangDispatch(span, tokens, diagnostics); return;
      case 'raw_body': this.consumeRawBody(span, tokens); return;
      case 'comment_body': this.consumeCommentBody(span); return;
      case 'tag_name': this.consumeTagName(span, tokens, diagnostics); return;
      case 'close_tag_name': this.consumeCloseTagName(span, tokens, diagnostics); return;
      case 'close_tag_ws': this.consumeCloseTagWs(span, tokens, diagnostics); return;
      case 'attr_ws': this.consumeAttrWs(span, tokens, diagnostics); return;
      case 'attr_name': this.consumeAttrName(span, diagnostics); return;
      case 'attr_after_name': this.consumeAttrAfterName(span, diagnostics); return;
      case 'attr_before_val': this.consumeAttrBeforeVal(span, diagnostics); return;
      case 'attr_val': this.consumeAttrVal(span, diagnostics); return;
      case 'tag_self_close': this.consumeTagSelfClose(span, tokens, diagnostics); return;
      case 'tag_error_drain': if (span.text === '>') this.mode = 'plain_text'; return;
      case 'tool_body': this.consumeToolBody(span, diagnostics); return;
      case 'tool_close_probe': this.consumeToolCloseProbe(span, tokens, diagnostics); return;
      case 'fault_resync': this.consumeFaultResync(span, tokens); return;
    }
  }

  private consumePlainText(span: DecodedCharSpan, bypassSyncProbe: boolean, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    const ch = span.text;
    if (!bypassSyncProbe && this.textBuffer.length === 0 && !this.entityActive && (this.syncProbeSpans.length > 0 || ch === '@')) {
      if (!this.syncProbePendingLf && ch === SYNC_SENTINEL[this.syncProbeSpans.length]) {
        this.syncProbeSpans.push(span);
        if (this.syncProbeSpans.length === SYNC_SENTINEL.length) this.syncProbePendingLf = true;
        return;
      }
      if (this.syncProbePendingLf) {
        // 已完整匹配 @@CUE-SYNC@@，仅接受 \n 或 \r\n 行尾；\r 先挂起等待 \n
        if (ch === '\n') {
          const startByte = this.syncProbeSpans[0]!.byteStart;
          this.syncProbeSpans = [];
          this.syncProbePendingLf = false;
          tokens.push({ kind: 'sync_marker', discardedByteLength: 0, reason: 'explicit_barrier', startByteOffset: startByte, endByteOffset: span.byteEnd });
          return;
        }
        if (ch === '\r') return;
      }
      const replay = [...this.syncProbeSpans];
      this.syncProbeSpans = [];
      this.syncProbePendingLf = false;
      for (const item of replay) this.consumePlainText(item, true, tokens, diagnostics);
    }
    if (this.entityActive) {
      if (ch === ';') {
        this.appendPlainChar(this.resolveEntityValue(this.entityBuffer, this.entityStartByte, span.byteEnd, diagnostics), this.entityStartByte, span.byteEnd);
        this.entityActive = false; this.entityBuffer = ''; this.entityStartByte = -1;
        return;
      }
      if (this.isEntityNameChar(ch, this.entityBuffer.length) && this.entityBuffer.length < 12) { this.entityBuffer += ch; return; }
      this.flushBrokenEntityToText(span.byteStart, diagnostics);
    }
    if (ch === '<') { this.tagStartByte = span.byteStart; this.mode = 'lt_dispatch'; return; }
    if (ch === '&') { this.entityActive = true; this.entityBuffer = ''; this.entityStartByte = span.byteStart; return; }
    this.appendPlainChar(ch, span.byteStart, span.byteEnd);
    if (ch === '\n') this.flushPlainText(tokens);
  }

  private consumeLtDispatch(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    const ch = span.text;
    if (ch === '/') { this.flushPlainText(tokens); this.currentTagName = ''; this.mode = 'close_tag_name'; return; }
    if (ch === '!') { this.bangBuffer = ''; this.mode = 'bang_dispatch'; return; }
    if (this.isTagNameStart(ch)) { this.flushPlainText(tokens); this.currentTagName = ch; this.currentAttributes = {}; this.mode = 'tag_name'; return; }
    diagnostics.push(this.makeDiag('LEXER_UNESCAPED_LT', 'warning', this.tagStartByte, this.tagStartByte + 1, '正文中出现未转义的 "<"，已按普通文本保留'));
    this.appendPlainChar('<', this.tagStartByte, this.tagStartByte + 1);
    this.mode = 'plain_text';
    this.consumePlainText(span, true, tokens, diagnostics);
  }

  private consumeBangDispatch(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    this.bangBuffer += span.text;
    if (this.bangBuffer === '--') { this.flushPlainText(tokens); this.commentDashCount = 0; this.mode = 'comment_body'; return; }
    if (this.bangBuffer === '[RAW[') { this.flushPlainText(tokens); this.rawContent = ''; this.rawBracketCount = 0; this.mode = 'raw_body'; return; }
    if ('--'.startsWith(this.bangBuffer) || '[RAW['.startsWith(this.bangBuffer)) return;
    this.flushPlainText(tokens);
    diagnostics.push(this.makeDiag('LEXER_MALFORMED_TAG', 'error', this.tagStartByte, span.byteEnd, `无法识别的声明块前缀 "<!${this.bangBuffer}"`));
    this.mode = span.text === '>' ? 'plain_text' : 'tag_error_drain';
  }

  private consumeRawBody(span: DecodedCharSpan, tokens: RawLexerToken[]): void {
    const ch = span.text;
    if (ch === ']') {
      if (this.rawBracketCount < 2) this.rawBracketCount += 1;
      else this.rawContent += ']';
      return;
    }
    if (ch === '>' && this.rawBracketCount === 2) {
      tokens.push({ kind: 'text', text: this.rawContent, isVerbatimRaw: true, startByteOffset: this.tagStartByte, endByteOffset: span.byteEnd });
      this.rawContent = ''; this.rawBracketCount = 0; this.mode = 'plain_text';
      return;
    }
    if (this.rawBracketCount > 0) { this.rawContent += ']'.repeat(this.rawBracketCount); this.rawBracketCount = 0; }
    this.rawContent += ch;
  }

  private consumeCommentBody(span: DecodedCharSpan): void {
    if (span.text === '-') this.commentDashCount = Math.min(2, this.commentDashCount + 1);
    else if (span.text === '>' && this.commentDashCount === 2) { this.commentDashCount = 0; this.mode = 'plain_text'; }
    else this.commentDashCount = 0;
  }

  private consumeTagName(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    const ch = span.text;
    if (this.isTagNameChar(ch)) this.currentTagName += ch;
    else if (this.isWhitespace(ch)) this.mode = 'attr_ws';
    else if (ch === '/') this.mode = 'tag_self_close';
    else if (ch === '>') this.completeOpenTag(false, span.byteEnd, tokens);
    else this.failMalformedTag(span, `标签名 "${this.currentTagName}" 后遇到非法字符 "${ch}"`, diagnostics);
  }

  private consumeCloseTagName(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    const ch = span.text;
    if (this.currentTagName.length === 0) {
      if (this.isTagNameStart(ch)) this.currentTagName = ch;
      else this.failMalformedTag(span, `闭合标签缺少合法名称起始符 "${ch}"`, diagnostics);
      return;
    }
    if (this.isTagNameChar(ch)) this.currentTagName += ch;
    else if (this.isWhitespace(ch)) this.mode = 'close_tag_ws';
    else if (ch === '>') {
      tokens.push({ kind: 'close_tag', tagName: this.currentTagName, startByteOffset: this.tagStartByte, endByteOffset: span.byteEnd });
      this.mode = 'plain_text';
    } else this.failMalformedTag(span, `闭合标签 "</${this.currentTagName}" 含非法字符 "${ch}"`, diagnostics);
  }

  private consumeCloseTagWs(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    if (this.isWhitespace(span.text)) return;
    if (span.text === '>') {
      tokens.push({ kind: 'close_tag', tagName: this.currentTagName, startByteOffset: this.tagStartByte, endByteOffset: span.byteEnd });
      this.mode = 'plain_text';
    } else this.failMalformedTag(span, `闭合标签 "</${this.currentTagName}" 期望 ">"，遇到 "${span.text}"`, diagnostics);
  }

  private consumeAttrWs(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    const ch = span.text;
    if (this.isWhitespace(ch)) return;
    if (ch === '/') this.mode = 'tag_self_close';
    else if (ch === '>') this.completeOpenTag(false, span.byteEnd, tokens);
    else if (this.isTagNameStart(ch)) { this.currentAttrName = ch; this.mode = 'attr_name'; }
    else this.failMalformedTag(span, `标签 "<${this.currentTagName}" 属性名起始字符非法："${ch}"`, diagnostics);
  }

  private consumeAttrName(span: DecodedCharSpan, diagnostics: StreamDiagnostic[]): void {
    if (this.isTagNameChar(span.text)) this.currentAttrName += span.text;
    else if (span.text === '=') this.mode = 'attr_before_val';
    else if (this.isWhitespace(span.text)) this.mode = 'attr_after_name';
    else this.failMalformedTag(span, `属性 "${this.currentAttrName}" 后期望 "="，遇到 "${span.text}"`, diagnostics);
  }

  private consumeAttrAfterName(span: DecodedCharSpan, diagnostics: StreamDiagnostic[]): void {
    if (this.isWhitespace(span.text)) return;
    if (span.text === '=') this.mode = 'attr_before_val';
    else this.failMalformedTag(span, `属性 "${this.currentAttrName}" 缺少 "="`, diagnostics);
  }

  private consumeAttrBeforeVal(span: DecodedCharSpan, diagnostics: StreamDiagnostic[]): void {
    if (this.isWhitespace(span.text)) return;
    if (span.text === '"' || span.text === "'") {
      this.currentAttrQuote = span.text; this.currentAttrVal = '';
      this.attrEntityActive = false; this.attrEntityBuffer = ''; this.mode = 'attr_val';
    } else this.failMalformedTag(span, `属性 "${this.currentAttrName}" 的值须加引号`, diagnostics);
  }

  private consumeAttrVal(span: DecodedCharSpan, diagnostics: StreamDiagnostic[]): void {
    const ch = span.text;
    if (this.attrEntityActive) {
      if (ch === ';') {
        this.currentAttrVal += this.resolveEntityValue(this.attrEntityBuffer, this.attrEntityStartByte, span.byteEnd, diagnostics);
        this.attrEntityActive = false; this.attrEntityBuffer = '';
        return;
      }
      if (this.isEntityNameChar(ch, this.attrEntityBuffer.length) && this.attrEntityBuffer.length < 12) { this.attrEntityBuffer += ch; return; }
      if (this.config.strictEntityCheck) diagnostics.push(this.makeDiag('LEXER_UNKNOWN_ENTITY', 'warning', this.attrEntityStartByte, span.byteStart, `属性值含未闭合实体前缀 "&${this.attrEntityBuffer}"`));
      this.currentAttrVal += `&${this.attrEntityBuffer}`; this.attrEntityActive = false; this.attrEntityBuffer = '';
    }
    if (ch === this.currentAttrQuote) {
      this.currentAttributes[this.currentAttrName] = this.currentAttrVal;
      this.currentAttrName = ''; this.currentAttrVal = ''; this.mode = 'attr_ws';
    } else if (ch === '&') {
      this.attrEntityActive = true; this.attrEntityBuffer = ''; this.attrEntityStartByte = span.byteStart;
    } else this.currentAttrVal += ch;
  }

  private consumeTagSelfClose(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    if (span.text === '>') this.completeOpenTag(true, span.byteEnd, tokens);
    else this.failMalformedTag(span, `自闭合标签 "<${this.currentTagName}/" 后必须紧跟 ">"`, diagnostics);
  }

  private completeOpenTag(selfClosing: boolean, endByteOffset: number, tokens: RawLexerToken[]): void {
    const attrs = { ...this.currentAttributes };
    if (this.currentTagName === 'tool_event' && !selfClosing) {
      this.toolOpenStartByte = this.tagStartByte; this.toolAttributes = attrs;
      this.toolCloseProbeSpans = []; this.toolJsonDiagnosticEmitted = false;
      this.jsonMachine.reset(this.config.maxJsonDepth); this.mode = 'tool_body';
      return;
    }
    tokens.push({ kind: 'open_tag', tagName: this.currentTagName, attributes: attrs, selfClosing, startByteOffset: this.tagStartByte, endByteOffset });
    this.mode = 'plain_text';
  }

  private consumeToolBody(span: DecodedCharSpan, diagnostics: StreamDiagnostic[]): void {
    if (!this.jsonMachine.isInsideStringLiteral() && span.text === '<') {
      this.toolCloseProbeSpans = [span]; this.mode = 'tool_close_probe';
      return;
    }
    const diag = this.jsonMachine.feedChar(span);
    if (diag && !this.toolJsonDiagnosticEmitted) { this.toolJsonDiagnosticEmitted = true; diagnostics.push(diag); }
  }

  private consumeToolCloseProbe(span: DecodedCharSpan, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    this.toolCloseProbeSpans.push(span);
    const probeText = this.toolCloseProbeSpans.map((s) => s.text).join('');
    if (probeText.length <= TOOL_CLOSE_PREFIX.length && TOOL_CLOSE_PREFIX.startsWith(probeText)) return;
    if (probeText.length > TOOL_CLOSE_PREFIX.length && probeText.startsWith(TOOL_CLOSE_PREFIX)) {
      const tail = probeText.slice(TOOL_CLOSE_PREFIX.length);
      if (/^[ \t\r\n]*$/.test(tail)) return;
      if (/^[ \t\r\n]*>$/.test(tail)) {
        const finishRes = this.jsonMachine.finishPayload(this.toolCloseProbeSpans[0]!.byteStart);
        if (!finishRes.ok && finishRes.diagnostic && !this.toolJsonDiagnosticEmitted) {
          this.toolJsonDiagnosticEmitted = true; diagnostics.push(finishRes.diagnostic);
        }
        tokens.push({ kind: 'tool_event', attributes: { ...this.toolAttributes }, jsonOk: finishRes.ok, jsonValue: finishRes.value, startByteOffset: this.toolOpenStartByte, endByteOffset: span.byteEnd });
        this.toolCloseProbeSpans = []; this.mode = 'plain_text';
        return;
      }
    }
    const buffered = [...this.toolCloseProbeSpans];
    this.toolCloseProbeSpans = []; this.mode = 'tool_body';
    for (let i = 0; i < buffered.length - 1; i += 1) {
      const diag = this.jsonMachine.feedChar(buffered[i]!);
      if (diag && !this.toolJsonDiagnosticEmitted) { this.toolJsonDiagnosticEmitted = true; diagnostics.push(diag); }
    }
    this.consumeToolBody(buffered[buffered.length - 1]!, diagnostics);
  }

  private consumeFaultResync(span: DecodedCharSpan, tokens: RawLexerToken[]): void {
    const ch = span.text;
    if (this.resyncMatchLen < SYNC_SENTINEL.length) {
      while (this.resyncMatchLen > 0 && ch !== SYNC_SENTINEL[this.resyncMatchLen]) this.resyncMatchLen = SYNC_KMP_TABLE[this.resyncMatchLen - 1]!;
      if (ch === SYNC_SENTINEL[this.resyncMatchLen]) {
        this.resyncMatchLen += 1;
        if (this.resyncMatchLen === SYNC_SENTINEL.length) this.resyncTrailingCr = false;
      }
      return;
    }
    // 核心屏障已命中：无行尾也接受，\n 或 \r\n 行尾则继续吞并入屏障区间
    if (!this.resyncTrailingCr && ch === '\r') { this.resyncTrailingCr = true; return; }
    if (ch === '\n' || !this.resyncTrailingCr) {
      tokens.push({ kind: 'sync_marker', discardedByteLength: span.byteEnd - this.faultStartByte, reason: 'fault_recovery', startByteOffset: this.faultStartByte, endByteOffset: span.byteEnd });
      this.resyncMatchLen = 0;
      this.resyncTrailingCr = false;
      this.mode = 'plain_text';
      if (ch !== '\n') this.consumePlainText(span, true, tokens, []);
      return;
    }
    // 挂起的 \r 后并非 \n：屏障止于 \r 之前，\r 与当前字符回退为普通文本
    const crSpan: DecodedCharSpan = { text: '\r', codePoint: 0x0d, byteStart: span.byteStart - 1, byteEnd: span.byteStart };
    this.resyncTrailingCr = false;
    tokens.push({ kind: 'sync_marker', discardedByteLength: span.byteStart - this.faultStartByte, reason: 'fault_recovery', startByteOffset: this.faultStartByte, endByteOffset: span.byteStart });
    this.resyncMatchLen = 0;
    this.mode = 'plain_text';
    this.consumePlainText(crSpan, true, tokens, []);
    this.consumePlainText(span, true, tokens, []);
  }

  private recalculatePendingBytes(currentByteEnd: number, extraUtf8PendingBytes: number, tokens: RawLexerToken[], diagnostics: StreamDiagnostic[]): void {
    let earliestPending = -1;
    if (this.mode === 'plain_text') {
      if (this.textStartByte >= 0) earliestPending = this.textStartByte;
      else if (this.syncProbeSpans.length > 0) earliestPending = this.syncProbeSpans[0]!.byteStart;
      else if (this.entityActive) earliestPending = this.entityStartByte;
      this.pendingBytes = earliestPending >= 0 ? currentByteEnd - earliestPending : 0;
    } else if (this.mode === 'tool_body' || this.mode === 'tool_close_probe') {
      earliestPending = this.toolOpenStartByte;
      this.pendingBytes = currentByteEnd - this.toolOpenStartByte;
    } else if (this.mode === 'fault_resync') {
      this.pendingBytes = this.resyncMatchLen;
    } else {
      earliestPending = this.textStartByte >= 0 ? Math.min(this.textStartByte, this.tagStartByte) : this.tagStartByte;
      this.pendingBytes = currentByteEnd - earliestPending;
    }
    const totalPending = this.pendingBytes + extraUtf8PendingBytes;
    if (totalPending > this.peakBytes) this.peakBytes = totalPending;
    if (this.mode !== 'fault_resync' && totalPending > this.config.maxPendingBytes) {
      const overflowStart = earliestPending >= 0 ? earliestPending : currentByteEnd;
      this.flushPlainText(tokens);
      diagnostics.push(this.makeDiag('BUFFER_LIMIT_EXCEEDED', 'error', overflowStart, currentByteEnd, `待定缓冲区字节数（${totalPending}）超过上限 ${this.config.maxPendingBytes}`));
      this.clearAllBuffersForFault(overflowStart);
    }
  }

  private clearAllBuffersForFault(faultStart: number): void {
    this.textBuffer = ''; this.textStartByte = -1; this.textEndByte = -1;
    this.entityActive = false; this.entityBuffer = ''; this.entityStartByte = -1;
    this.syncProbeSpans = []; this.syncProbePendingLf = false;
    this.bangBuffer = ''; this.rawContent = '';
    this.rawBracketCount = 0; this.commentDashCount = 0; this.currentTagName = '';
    this.currentAttributes = {}; this.currentAttrName = ''; this.currentAttrVal = '';
    this.attrEntityActive = false; this.attrEntityBuffer = ''; this.toolAttributes = {};
    this.toolCloseProbeSpans = []; this.jsonMachine.reset(this.config.maxJsonDepth);
    this.faultStartByte = faultStart; this.resyncMatchLen = 0; this.resyncTrailingCr = false;
    this.pendingBytes = 0;
    this.pendingFaultEntry = { faultStartByte: faultStart };
    this.mode = 'fault_resync';
  }

  private failMalformedTag(span: DecodedCharSpan, message: string, diagnostics: StreamDiagnostic[]): void {
    diagnostics.push(this.makeDiag('LEXER_MALFORMED_TAG', 'error', this.tagStartByte, span.byteEnd, message));
    this.mode = span.text === '>' ? 'plain_text' : 'tag_error_drain';
  }

  private appendPlainChar(text: string, byteStart: number, byteEnd: number): void {
    if (this.textBuffer.length === 0) this.textStartByte = byteStart;
    this.textBuffer += text; this.textEndByte = byteEnd;
  }

  private flushPlainText(tokens: RawLexerToken[]): void {
    if (this.textBuffer.length === 0) return;
    tokens.push({ kind: 'text', text: this.textBuffer, isVerbatimRaw: false, startByteOffset: this.textStartByte, endByteOffset: this.textEndByte });
    this.textBuffer = ''; this.textStartByte = -1; this.textEndByte = -1;
  }

  private flushBrokenEntityToText(endByteOffset: number, diagnostics: StreamDiagnostic[]): void {
    if (this.config.strictEntityCheck) diagnostics.push(this.makeDiag('LEXER_UNKNOWN_ENTITY', 'warning', this.entityStartByte, endByteOffset, `正文中存在未闭合实体引用 "&${this.entityBuffer}"`));
    this.appendPlainChar(`&${this.entityBuffer}`, this.entityStartByte, endByteOffset);
    this.entityActive = false; this.entityBuffer = ''; this.entityStartByte = -1;
  }

  private resolveEntityValue(rawEntity: string, startByte: number, endByte: number, diagnostics: StreamDiagnostic[]): string {
    const named = NAMED_ENTITIES[rawEntity];
    if (named !== undefined) return named;
    if ((rawEntity.startsWith('#x') || rawEntity.startsWith('#X')) && /^[0-9a-fA-F]{1,6}$/.test(rawEntity.slice(2))) {
      const cp = Number.parseInt(rawEntity.slice(2), 16);
      if (cp > 0 && cp <= 0x10ffff && (cp < 0xd800 || cp > 0xdfff)) return String.fromCodePoint(cp);
    } else if (rawEntity.startsWith('#') && /^[0-9]{1,7}$/.test(rawEntity.slice(1))) {
      const cp = Number.parseInt(rawEntity.slice(1), 10);
      if (cp > 0 && cp <= 0x10ffff && (cp < 0xd800 || cp > 0xdfff)) return String.fromCodePoint(cp);
    }
    if (this.config.strictEntityCheck) diagnostics.push(this.makeDiag('LEXER_UNKNOWN_ENTITY', 'warning', startByte, endByte, `无法解析未知字符实体 "&${rawEntity};"`));
    return `&${rawEntity};`;
  }

  private makeDiag(code: StreamDiagnostic['code'], severity: StreamDiagnostic['severity'], startByteOffset: number, endByteOffset: number, message: string): StreamDiagnostic {
    return { code, severity, layer: 'lexer', startByteOffset, endByteOffset, message };
  }

  private isWhitespace(ch: string): boolean { return ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n'; }
  private isTagNameStart(ch: string): boolean { return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch === '_'; }
  private isTagNameChar(ch: string): boolean { return this.isTagNameStart(ch) || (ch >= '0' && ch <= '9') || ch === '-' || ch === ':'; }
  private isEntityNameChar(ch: string, index: number): boolean { return (index === 0 && ch === '#') || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch === '_'; }
}
