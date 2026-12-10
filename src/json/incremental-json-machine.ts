// 面向内嵌工具事件载荷的栈式增量 JSON 状态机
// 逐字符追踪容器深度、字符串转义与 \uXXXX 跨块边界，实时反馈字符串字面量屏蔽信号

import { DecodedCharSpan, JsonValue, StreamDiagnostic } from '../types/stream-types';

type ExpectState = 'expect_value' | 'expect_value_or_array_end' | 'expect_key_or_end' | 'expect_key' | 'expect_colon' | 'expect_comma_or_end' | 'expect_eof' | 'faulted';
type LexMode = 'structural' | 'string_body' | 'string_escape' | 'string_unicode' | 'number' | 'literal';
type StringTarget = 'value' | 'object_key';

interface ObjectFrame { readonly kind: 'object'; readonly entries: Record<string, JsonValue>; pendingKey: string | null; readonly openByteOffset: number }
interface ArrayFrame { readonly kind: 'array'; readonly items: JsonValue[]; readonly openByteOffset: number }
type ContainerFrame = ObjectFrame | ArrayFrame;

export interface JsonFinishResult { readonly ok: boolean; readonly value?: JsonValue; readonly diagnostic?: StreamDiagnostic }

const STRICT_JSON_NUMBER_RE = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;
const ESCAPE_MAP: Readonly<Record<string, string>> = { '"': '"', '\\': '\\', '/': '/', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' };

export class IncrementalJsonMachine {
  private maxDepth: number;
  private expectState: ExpectState = 'expect_value';
  private lexMode: LexMode = 'structural';
  private stringTarget: StringTarget = 'value';
  private containerStack: ContainerFrame[] = [];
  private tokenBuffer = '';
  private expectedLiteral = '';
  private unicodeHexBuffer = '';
  private tokenStartByte = 0;
  private lastSeenByteEnd = 0;
  private hasCompletedRoot = false;
  private completedValue: JsonValue = null;
  private faultDiagnostic: StreamDiagnostic | null = null;

  public constructor(maxDepth = 24) { this.maxDepth = maxDepth; }

  public reset(maxDepth?: number): void {
    if (typeof maxDepth === 'number') this.maxDepth = maxDepth;
    this.expectState = 'expect_value';
    this.lexMode = 'structural';
    this.stringTarget = 'value';
    this.containerStack = [];
    this.tokenBuffer = '';
    this.expectedLiteral = '';
    this.unicodeHexBuffer = '';
    this.tokenStartByte = 0;
    this.lastSeenByteEnd = 0;
    this.hasCompletedRoot = false;
    this.completedValue = null;
    this.faultDiagnostic = null;
  }

  public isInsideStringLiteral(): boolean {
    return this.expectState !== 'faulted' && (this.lexMode === 'string_body' || this.lexMode === 'string_escape' || this.lexMode === 'string_unicode');
  }

  public hasFault(): boolean { return this.expectState === 'faulted'; }
  public getFaultDiagnostic(): StreamDiagnostic | null { return this.faultDiagnostic; }
  public get currentDepth(): number { return this.containerStack.length; }

  public feedChar(span: DecodedCharSpan): StreamDiagnostic | null {
    this.lastSeenByteEnd = span.byteEnd;
    if (this.hasFault()) return this.faultDiagnostic;
    if (this.lexMode === 'string_body') { this.consumeStringBody(span); return this.faultDiagnostic; }
    if (this.lexMode === 'string_escape') { this.consumeStringEscape(span); return this.faultDiagnostic; }
    if (this.lexMode === 'string_unicode') { this.consumeStringUnicode(span); return this.faultDiagnostic; }
    if (this.lexMode === 'literal') { this.consumeLiteralChar(span); return this.faultDiagnostic; }
    if (this.lexMode === 'number') {
      if (this.isNumberContinuationChar(span.text)) { this.tokenBuffer += span.text; return null; }
      this.finalizeNumberToken(span.byteStart);
      if (this.hasFault()) return this.faultDiagnostic;
    }
    this.consumeStructuralChar(span);
    return this.faultDiagnostic;
  }

  public finishPayload(closingBoundaryByteOffset: number): JsonFinishResult {
    if (this.hasFault() && this.faultDiagnostic) return { ok: false, diagnostic: this.faultDiagnostic };
    if (this.lexMode === 'number') {
      this.finalizeNumberToken(closingBoundaryByteOffset);
      if (this.hasFault() && this.faultDiagnostic) return { ok: false, diagnostic: this.faultDiagnostic };
    } else if (this.lexMode !== 'structural') {
      this.recordFault('JSON_SYNTAX_ERROR', this.tokenStartByte, closingBoundaryByteOffset, `工具事件 JSON 载荷结束时仍有未闭合词法单元（${this.lexMode}）`);
      return { ok: false, diagnostic: this.faultDiagnostic! };
    }
    if (this.containerStack.length > 0) {
      const top = this.containerStack[this.containerStack.length - 1]!;
      this.recordFault('JSON_SYNTAX_ERROR', top.openByteOffset, closingBoundaryByteOffset, `工具事件 JSON 容器未闭合（深度=${this.containerStack.length}）`);
      return { ok: false, diagnostic: this.faultDiagnostic! };
    }
    if (!this.hasCompletedRoot || this.expectState !== 'expect_eof') {
      this.recordFault('JSON_SYNTAX_ERROR', this.lastSeenByteEnd, closingBoundaryByteOffset, '工具事件 JSON 载荷为空或缺少完整根值');
      return { ok: false, diagnostic: this.faultDiagnostic! };
    }
    return { ok: true, value: this.completedValue };
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      maxDepth: this.maxDepth, expectState: this.expectState, lexMode: this.lexMode, stringTarget: this.stringTarget,
      containerStack: structuredClone(this.containerStack), tokenBuffer: this.tokenBuffer,
      expectedLiteral: this.expectedLiteral, unicodeHexBuffer: this.unicodeHexBuffer,
      tokenStartByte: this.tokenStartByte, lastSeenByteEnd: this.lastSeenByteEnd,
      hasCompletedRoot: this.hasCompletedRoot, completedValue: structuredClone(this.completedValue),
      faultDiagnostic: this.faultDiagnostic ? { ...this.faultDiagnostic } : null,
    };
  }

  public restoreSnapshot(raw: Record<string, unknown>): void {
    this.maxDepth = Number(raw.maxDepth ?? 24);
    this.expectState = raw.expectState as ExpectState;
    this.lexMode = raw.lexMode as LexMode;
    this.stringTarget = raw.stringTarget as StringTarget;
    this.containerStack = structuredClone(raw.containerStack as ContainerFrame[]);
    this.tokenBuffer = String(raw.tokenBuffer ?? '');
    this.expectedLiteral = String(raw.expectedLiteral ?? '');
    this.unicodeHexBuffer = String(raw.unicodeHexBuffer ?? '');
    this.tokenStartByte = Number(raw.tokenStartByte ?? 0);
    this.lastSeenByteEnd = Number(raw.lastSeenByteEnd ?? 0);
    this.hasCompletedRoot = Boolean(raw.hasCompletedRoot);
    this.completedValue = structuredClone(raw.completedValue as JsonValue);
    this.faultDiagnostic = raw.faultDiagnostic ? structuredClone(raw.faultDiagnostic as StreamDiagnostic) : null;
  }

  private consumeStructuralChar(span: DecodedCharSpan): void {
    const ch = span.text;
    if (ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n') return;

    if (this.expectState === 'expect_value_or_array_end') {
      if (ch === ']') {
        const popped = this.containerStack.pop();
        if (!popped || popped.kind !== 'array') { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 数组闭合括号不匹配'); return; }
        this.attachCompletedValue(popped.items, span.byteStart, span.byteEnd);
        return;
      }
      this.expectState = 'expect_value';
      this.startValueToken(span);
      return;
    }
    if (this.expectState === 'expect_value') { this.startValueToken(span); return; }
    if (this.expectState === 'expect_key_or_end') {
      if (ch === '}') {
        const popped = this.containerStack.pop();
        if (!popped || popped.kind !== 'object') { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 对象闭合花括号不匹配'); return; }
        this.attachCompletedValue(popped.entries, span.byteStart, span.byteEnd);
        return;
      }
      if (ch === '"') { this.beginString('object_key', span.byteStart); return; }
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 对象期望属性名或 "}"，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_key') {
      if (ch === '"') { this.beginString('object_key', span.byteStart); return; }
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 逗号后期望属性名字符串，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_colon') {
      if (ch === ':') { this.expectState = 'expect_value'; return; }
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 属性名后期望 ":"，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_comma_or_end') {
      const top = this.containerStack[this.containerStack.length - 1];
      if (!top) { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 容器栈为空'); return; }
      if (top.kind === 'object') {
        if (ch === ',') this.expectState = 'expect_key';
        else if (ch === '}') { this.containerStack.pop(); this.attachCompletedValue(top.entries, span.byteStart, span.byteEnd); }
        else this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 对象成员后期望 "," 或 "}"，遇到 "${ch}"`);
        return;
      }
      if (ch === ',') this.expectState = 'expect_value';
      else if (ch === ']') { this.containerStack.pop(); this.attachCompletedValue(top.items, span.byteStart, span.byteEnd); }
      else this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 数组元素后期望 "," 或 "]"，遇到 "${ch}"`);
      return;
    }
    if (this.expectState === 'expect_eof') {
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 根值结束后出现多余字符 "${ch}"`);
    }
  }

  private startValueToken(span: DecodedCharSpan): void {
    const ch = span.text;
    if (ch === '{' || ch === '[') {
      if (this.containerStack.length + 1 > this.maxDepth) {
        this.recordFault('JSON_DEPTH_EXCEEDED', span.byteStart, span.byteEnd, `JSON 嵌套深度超过上限 ${this.maxDepth}`);
        return;
      }
      if (ch === '{') {
        this.containerStack.push({ kind: 'object', entries: {}, pendingKey: null, openByteOffset: span.byteStart });
        this.expectState = 'expect_key_or_end';
      } else {
        this.containerStack.push({ kind: 'array', items: [], openByteOffset: span.byteStart });
        this.expectState = 'expect_value_or_array_end';
      }
      return;
    }
    if (ch === '"') { this.beginString('value', span.byteStart); return; }
    if (ch === '-' || (ch >= '0' && ch <= '9')) { this.lexMode = 'number'; this.tokenBuffer = ch; this.tokenStartByte = span.byteStart; return; }
    if (ch === 't' || ch === 'f' || ch === 'n') {
      this.lexMode = 'literal';
      this.tokenBuffer = ch;
      this.expectedLiteral = ch === 't' ? 'true' : ch === 'f' ? 'false' : 'null';
      this.tokenStartByte = span.byteStart;
      return;
    }
    this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 值起始遇到非法字符 "${ch}"`);
  }

  private beginString(target: StringTarget, startByte: number): void {
    this.lexMode = 'string_body';
    this.stringTarget = target;
    this.tokenBuffer = '';
    this.tokenStartByte = startByte;
  }

  private consumeStringBody(span: DecodedCharSpan): void {
    if (span.codePoint < 0x20) {
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 字符串含未转义控制字符 0x${span.codePoint.toString(16)}`);
      return;
    }
    if (span.text === '\\') { this.lexMode = 'string_escape'; return; }
    if (span.text === '"') {
      const value = this.tokenBuffer;
      this.tokenBuffer = '';
      this.lexMode = 'structural';
      if (this.stringTarget === 'object_key') {
        const top = this.containerStack[this.containerStack.length - 1];
        if (!top || top.kind !== 'object') { this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, 'JSON 属性名缺少所属对象帧'); return; }
        top.pendingKey = value;
        this.expectState = 'expect_colon';
      } else {
        this.attachCompletedValue(value, this.tokenStartByte, span.byteEnd);
      }
      return;
    }
    this.tokenBuffer += span.text;
  }

  private consumeStringEscape(span: DecodedCharSpan): void {
    const mapped = ESCAPE_MAP[span.text];
    if (mapped !== undefined) { this.tokenBuffer += mapped; this.lexMode = 'string_body'; return; }
    if (span.text === 'u') { this.unicodeHexBuffer = ''; this.lexMode = 'string_unicode'; return; }
    this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON 字符串含非法转义 "\\${span.text}"`);
  }

  private consumeStringUnicode(span: DecodedCharSpan): void {
    if (!/^[0-9a-fA-F]$/.test(span.text)) {
      this.recordFault('JSON_SYNTAX_ERROR', span.byteStart, span.byteEnd, `JSON \\uXXXX 含非十六进制字符 "${span.text}"`);
      return;
    }
    this.unicodeHexBuffer += span.text;
    if (this.unicodeHexBuffer.length === 4) {
      this.tokenBuffer += String.fromCharCode(Number.parseInt(this.unicodeHexBuffer, 16));
      this.unicodeHexBuffer = '';
      this.lexMode = 'string_body';
    }
  }

  private consumeLiteralChar(span: DecodedCharSpan): void {
    if (span.text !== this.expectedLiteral[this.tokenBuffer.length]) {
      this.recordFault('JSON_SYNTAX_ERROR', this.tokenStartByte, span.byteEnd, `JSON 字面量错误，期望 "${this.expectedLiteral}"`);
      return;
    }
    this.tokenBuffer += span.text;
    if (this.tokenBuffer.length === this.expectedLiteral.length) {
      const raw = this.tokenBuffer;
      this.tokenBuffer = '';
      this.expectedLiteral = '';
      this.lexMode = 'structural';
      this.attachCompletedValue(raw === 'true' ? true : raw === 'false' ? false : null, this.tokenStartByte, span.byteEnd);
    }
  }

  private finalizeNumberToken(endByteOffset: number): void {
    const raw = this.tokenBuffer;
    this.tokenBuffer = '';
    this.lexMode = 'structural';
    const parsed = Number(raw);
    if (!STRICT_JSON_NUMBER_RE.test(raw) || !Number.isFinite(parsed)) {
      this.recordFault('JSON_SYNTAX_ERROR', this.tokenStartByte, endByteOffset, `JSON 数值格式非法："${raw}"`);
      return;
    }
    this.attachCompletedValue(parsed, this.tokenStartByte, endByteOffset);
  }

  private attachCompletedValue(value: JsonValue, startByte: number, endByte: number): void {
    if (this.containerStack.length === 0) {
      this.completedValue = value;
      this.hasCompletedRoot = true;
      this.expectState = 'expect_eof';
      return;
    }
    const top = this.containerStack[this.containerStack.length - 1]!;
    if (top.kind === 'array') { top.items.push(value); this.expectState = 'expect_comma_or_end'; return; }
    if (top.pendingKey === null) { this.recordFault('JSON_SYNTAX_ERROR', startByte, endByte, 'JSON 对象缺少待赋值属性键'); return; }
    top.entries[top.pendingKey] = value;
    top.pendingKey = null;
    this.expectState = 'expect_comma_or_end';
  }

  private isNumberContinuationChar(ch: string): boolean {
    return (ch >= '0' && ch <= '9') || ch === '.' || ch === 'e' || ch === 'E' || ch === '+' || ch === '-';
  }

  private recordFault(code: 'JSON_SYNTAX_ERROR' | 'JSON_DEPTH_EXCEEDED', startByteOffset: number, endByteOffset: number, message: string): void {
    this.expectState = 'faulted';
    this.lexMode = 'structural';
    this.faultDiagnostic = { code, severity: 'error', layer: 'json', startByteOffset, endByteOffset: Math.max(startByteOffset, endByteOffset), message };
  }
}
