// 流式事件解析主管道处理器：串联 UTF-8 游标、词法状态机、增量 JSON、契约归一化、时间线与快照

import { CheckpointSnapshotStore } from '../checkpoint/snapshot-store';
import { Utf8ByteCursor } from '../encoding/utf8-cursor';
import { IncrementalJsonMachine } from '../json/incremental-json-machine';
import { HybridTagLexer, RawLexerToken } from '../lexer/hybrid-tag-lexer';
import { ContractNormalizer } from '../protocol/contract-normalizer';
import { TimelineSessionEngine } from '../session/timeline-engine';
import {
  DEFAULT_PROCESSOR_CONFIG, ProcessorCheckpointEnvelope, SessionSummary,
  StageCueEvent, StepPushResult, StreamDiagnostic, StreamProcessorConfig,
} from '../types/stream-types';

export interface CompleteStreamRun {
  readonly events: readonly StageCueEvent[];
  readonly diagnostics: readonly StreamDiagnostic[];
  readonly summary: SessionSummary;
}

export class StageCueStreamProcessor {
  public readonly config: StreamProcessorConfig;
  private readonly utf8Cursor: Utf8ByteCursor;
  private readonly jsonMachine: IncrementalJsonMachine;
  private readonly lexer: HybridTagLexer;
  private readonly normalizer: ContractNormalizer;
  private readonly timeline: TimelineSessionEngine;
  private readonly snapshotStore: CheckpointSnapshotStore;
  private finished = false;

  public constructor(partialConfig?: Partial<StreamProcessorConfig>) {
    this.config = { ...DEFAULT_PROCESSOR_CONFIG, ...partialConfig };
    if (!Number.isInteger(this.config.maxPendingBytes) || this.config.maxPendingBytes < 32) {
      throw new Error('maxPendingBytes 必须是不少于 32 的整数');
    }
    if (!Number.isInteger(this.config.maxJsonDepth) || this.config.maxJsonDepth < 2) {
      throw new Error('maxJsonDepth 必须是不少于 2 的整数');
    }
    this.utf8Cursor = new Utf8ByteCursor();
    this.jsonMachine = new IncrementalJsonMachine(this.config.maxJsonDepth);
    this.lexer = new HybridTagLexer(this.config, this.jsonMachine);
    this.normalizer = new ContractNormalizer();
    this.timeline = new TimelineSessionEngine();
    this.snapshotStore = new CheckpointSnapshotStore();
  }

  public static fromCheckpoint(serializedSnapshot: string, expectedConfig?: Partial<StreamProcessorConfig>): StageCueStreamProcessor {
    const store = new CheckpointSnapshotStore();
    const fullExpected = expectedConfig ? { ...DEFAULT_PROCESSOR_CONFIG, ...expectedConfig } : undefined;
    const envelope = store.parseAndVerify(serializedSnapshot, fullExpected);
    const processor = new StageCueStreamProcessor(envelope.config);
    store.restoreInto(envelope, processor.utf8Cursor, processor.lexer, processor.jsonMachine, processor.timeline);
    return processor;
  }

  public get resumeByteOffset(): number { return this.utf8Cursor.totalBytesFed; }
  public get currentPendingBytes(): number { return this.lexer.currentPendingBytes + this.utf8Cursor.pendingByteLength; }
  public get peakPendingBytes(): number { return this.lexer.peakPendingBytes; }
  public get isFinished(): boolean { return this.finished; }

  public push(chunk: Uint8Array | string): StepPushResult {
    if (this.finished) throw new Error('流已调用 finish() 结束，不能继续写入字节块');
    const bytes = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
    const stepEvents: StageCueEvent[] = [];
    const stepDiagnostics: StreamDiagnostic[] = [];

    for (let i = 0; i < bytes.length; i += 1) {
      const utf8Step = this.utf8Cursor.feedByte(bytes[i]!);
      if (utf8Step.diagnostics.length > 0) {
        this.timeline.recordExternalDiagnostics(utf8Step.diagnostics);
        stepDiagnostics.push(...utf8Step.diagnostics);
      }
      if (utf8Step.chars.length === 0) {
        this.lexer.observeExternalPending(this.utf8Cursor.pendingByteLength);
        continue;
      }
      for (let c = 0; c < utf8Step.chars.length; c += 1) {
        const extraPending = c === utf8Step.chars.length - 1 ? this.utf8Cursor.pendingByteLength : 0;
        const lexStep = this.lexer.feedChar(utf8Step.chars[c]!, extraPending);
        if (lexStep.diagnostics.length > 0) {
          this.timeline.recordExternalDiagnostics(lexStep.diagnostics);
          stepDiagnostics.push(...lexStep.diagnostics);
        }
        this.processRawTokens(lexStep.tokens, stepEvents, stepDiagnostics);
      }
    }
    return { events: stepEvents, diagnostics: stepDiagnostics, currentPendingBytes: this.currentPendingBytes, peakPendingBytes: this.peakPendingBytes };
  }

  public finish(): StepPushResult {
    if (this.finished) throw new Error('finish() 不能重复调用');
    this.finished = true;
    const stepEvents: StageCueEvent[] = [];
    const stepDiagnostics: StreamDiagnostic[] = [];

    const utf8Tail = this.utf8Cursor.finishEof();
    if (utf8Tail.diagnostics.length > 0) {
      this.timeline.recordExternalDiagnostics(utf8Tail.diagnostics);
      stepDiagnostics.push(...utf8Tail.diagnostics);
    }
    for (const span of utf8Tail.chars) {
      const lexStep = this.lexer.feedChar(span, 0);
      if (lexStep.diagnostics.length > 0) {
        this.timeline.recordExternalDiagnostics(lexStep.diagnostics);
        stepDiagnostics.push(...lexStep.diagnostics);
      }
      this.processRawTokens(lexStep.tokens, stepEvents, stepDiagnostics);
    }

    const eofOffset = this.utf8Cursor.totalBytesFed;
    const lexTail = this.lexer.finishEof(eofOffset);
    if (lexTail.diagnostics.length > 0) {
      this.timeline.recordExternalDiagnostics(lexTail.diagnostics);
      stepDiagnostics.push(...lexTail.diagnostics);
    }
    this.processRawTokens(lexTail.tokens, stepEvents, stepDiagnostics);

    const timelineTail = this.timeline.finishEof(eofOffset);
    stepEvents.push(...timelineTail.events);
    stepDiagnostics.push(...timelineTail.diagnostics);
    return { events: stepEvents, diagnostics: stepDiagnostics, currentPendingBytes: this.currentPendingBytes, peakPendingBytes: this.peakPendingBytes };
  }

  public captureCheckpointEnvelope(): ProcessorCheckpointEnvelope {
    if (this.finished) throw new Error('已结束的流不支持导出中途断点快照');
    return this.snapshotStore.capture(this.config, this.utf8Cursor, this.lexer, this.jsonMachine, this.timeline);
  }

  public exportCheckpoint(): string {
    return this.snapshotStore.serialize(this.captureCheckpointEnvelope());
  }

  public getSummary(): SessionSummary {
    return this.timeline.buildSummary(this.utf8Cursor.totalBytesFed, this.lexer.peakPendingBytes);
  }

  public static runChunks(chunks: Iterable<Uint8Array>, config?: Partial<StreamProcessorConfig>): CompleteStreamRun {
    const processor = new StageCueStreamProcessor(config);
    const events: StageCueEvent[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    for (const chunk of chunks) {
      const step = processor.push(chunk);
      events.push(...step.events);
      diagnostics.push(...step.diagnostics);
    }
    const tail = processor.finish();
    events.push(...tail.events);
    diagnostics.push(...tail.diagnostics);
    return { events, diagnostics, summary: processor.getSummary() };
  }

  private processRawTokens(rawTokens: readonly RawLexerToken[], stepEvents: StageCueEvent[], stepDiagnostics: StreamDiagnostic[]): void {
    for (const rawToken of rawTokens) {
      const normalized = this.normalizer.normalize(rawToken, this.timeline.activeCueMode, this.timeline.activeCueId);
      if (normalized.diagnostics.length > 0) {
        this.timeline.recordExternalDiagnostics(normalized.diagnostics);
        stepDiagnostics.push(...normalized.diagnostics);
      }
      for (const domainToken of normalized.domainTokens) {
        const applied = this.timeline.applyToken(domainToken);
        stepEvents.push(...applied.events);
        stepDiagnostics.push(...applied.diagnostics);
      }
    }
  }
}
