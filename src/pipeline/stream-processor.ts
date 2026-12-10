// 流式事件解析主管道处理器：串联传输编码层、UTF-8 游标、词法状态机、增量 JSON、契约归一化、时间线与快照
// 物理字节先经 TransportDecoder 完成流内 raw/qp 即时切换与 Quoted-Printable 还原，
// 再进入双坐标 UTF-8 游标；所有事件/诊断/快照偏移对应原始物理字节，文本计量对应还原后真实 UTF-8 文本

import { CheckpointSnapshotStore } from '../checkpoint/snapshot-store';
import { TransportDecoder } from '../encoding/transport-decoder';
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
  private readonly transport: TransportDecoder;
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
    this.transport = new TransportDecoder();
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
    store.restoreInto(envelope, processor.transport, processor.utf8Cursor, processor.lexer, processor.jsonMachine, processor.timeline);
    return processor;
  }

  /** 断点偏移：严格对应未经还原的原始输入流物理字节偏移 */
  public get resumeByteOffset(): number { return this.transport.totalPhysicalBytes; }
  public get currentPendingBytes(): number {
    return this.transport.pendingPhysicalByteLength + this.lexer.currentPendingBytes + this.utf8Cursor.pendingPhysicalByteLength;
  }
  public get peakPendingBytes(): number { return this.lexer.peakPendingBytes; }
  public get isFinished(): boolean { return this.finished; }

  public push(chunk: Uint8Array | string): StepPushResult {
    if (this.finished) throw new Error('流已调用 finish() 结束，不能继续写入字节块');
    const bytes = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
    const stepEvents: StageCueEvent[] = [];
    const stepDiagnostics: StreamDiagnostic[] = [];

    for (let i = 0; i < bytes.length; i += 1) {
      // 屏蔽信号在消费物理字节前按当前词法位置确定：RAW/注释/tool_event 字符串等上下文不识别处理指令
      const shielded = this.lexer.isTransportPiShielded();
      const transportStep = this.transport.feedPhysicalByte(bytes[i]!, shielded);
      if (transportStep.diagnostics.length > 0) {
        this.timeline.recordExternalDiagnostics(transportStep.diagnostics);
        stepDiagnostics.push(...transportStep.diagnostics);
      }
      for (const logical of transportStep.logical) {
        const utf8Step = this.utf8Cursor.feedByte(logical.byte, logical.physicalStart, logical.physicalEnd);
        if (utf8Step.diagnostics.length > 0) {
          this.timeline.recordExternalDiagnostics(utf8Step.diagnostics);
          stepDiagnostics.push(...utf8Step.diagnostics);
        }
        if (utf8Step.chars.length === 0) {
          this.observePendingPeak();
          continue;
        }
        for (let c = 0; c < utf8Step.chars.length; c += 1) {
          const extraPending =
            this.transport.pendingPhysicalByteLength +
            (c === utf8Step.chars.length - 1 ? this.utf8Cursor.pendingPhysicalByteLength : 0);
          const lexStep = this.lexer.feedChar(utf8Step.chars[c]!, extraPending);
          if (lexStep.diagnostics.length > 0) {
            this.timeline.recordExternalDiagnostics(lexStep.diagnostics);
            stepDiagnostics.push(...lexStep.diagnostics);
          }
          this.handleFaultEntry();
          this.processRawTokens(lexStep.tokens, stepEvents, stepDiagnostics);
        }
      }
      this.observePendingPeak();
    }
    return { events: stepEvents, diagnostics: stepDiagnostics, currentPendingBytes: this.currentPendingBytes, peakPendingBytes: this.peakPendingBytes };
  }

  public finish(): StepPushResult {
    if (this.finished) throw new Error('finish() 不能重复调用');
    this.finished = true;
    const stepEvents: StageCueEvent[] = [];
    const stepDiagnostics: StreamDiagnostic[] = [];

    // 1. 传输层 EOF：冲刷残缺 QP 转义与挂起 PI 前缀（诊断标定物理区间）
    const transportTail = this.transport.finishEof();
    if (transportTail.diagnostics.length > 0) {
      this.timeline.recordExternalDiagnostics(transportTail.diagnostics);
      stepDiagnostics.push(...transportTail.diagnostics);
    }
    for (const logical of transportTail.logical) {
      const utf8Step = this.utf8Cursor.feedByte(logical.byte, logical.physicalStart, logical.physicalEnd);
      if (utf8Step.diagnostics.length > 0) {
        this.timeline.recordExternalDiagnostics(utf8Step.diagnostics);
        stepDiagnostics.push(...utf8Step.diagnostics);
      }
      for (const span of utf8Step.chars) {
        const lexStep = this.lexer.feedChar(span, this.transport.pendingPhysicalByteLength + this.utf8Cursor.pendingPhysicalByteLength);
        if (lexStep.diagnostics.length > 0) {
          this.timeline.recordExternalDiagnostics(lexStep.diagnostics);
          stepDiagnostics.push(...lexStep.diagnostics);
        }
        this.handleFaultEntry();
        this.processRawTokens(lexStep.tokens, stepEvents, stepDiagnostics);
      }
    }

    // 2. UTF-8 层 EOF：未闭合多字节序列诊断（物理区间）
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
      this.handleFaultEntry();
      this.processRawTokens(lexStep.tokens, stepEvents, stepDiagnostics);
    }

    // 3. 词法层 EOF
    const eofOffset = this.transport.totalPhysicalBytes;
    const lexTail = this.lexer.finishEof(eofOffset);
    if (lexTail.diagnostics.length > 0) {
      this.timeline.recordExternalDiagnostics(lexTail.diagnostics);
      stepDiagnostics.push(...lexTail.diagnostics);
    }
    this.processRawTokens(lexTail.tokens, stepEvents, stepDiagnostics);

    // 4. 时间线层 EOF
    const timelineTail = this.timeline.finishEof(eofOffset);
    stepEvents.push(...timelineTail.events);
    stepDiagnostics.push(...timelineTail.diagnostics);
    return { events: stepEvents, diagnostics: stepDiagnostics, currentPendingBytes: this.currentPendingBytes, peakPendingBytes: this.peakPendingBytes };
  }

  public captureCheckpointEnvelope(): ProcessorCheckpointEnvelope {
    if (this.finished) throw new Error('已结束的流不支持导出中途断点快照');
    return this.snapshotStore.capture(this.config, this.transport, this.utf8Cursor, this.lexer, this.jsonMachine, this.timeline);
  }

  public exportCheckpoint(): string {
    return this.snapshotStore.serialize(this.captureCheckpointEnvelope());
  }

  public getSummary(): SessionSummary {
    return this.timeline.buildSummary(this.transport.totalPhysicalBytes, this.lexer.peakPendingBytes);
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

  private observePendingPeak(): void {
    this.lexer.observeExternalPending(this.transport.pendingPhysicalByteLength + this.utf8Cursor.pendingPhysicalByteLength);
  }

  /**
   * 词法器触发 BUFFER_LIMIT_EXCEEDED 进入故障重同步时，联动丢弃传输层与 UTF-8 层
   * 在故障起点之后的所有挂起状态（残缺 QP 转义、PI 探测前缀、半字符），
   * 物理偏移对齐到故障起点，保证 @@CUE-SYNC@@ 屏障（含 QP 转义形式）能被干净识别。
   */
  private handleFaultEntry(): void {
    const signal = this.lexer.consumeFaultEntry();
    if (!signal) return;
    // 仅丢弃故障起点之后的 QP/PI 挂起与 UTF-8 半字符，物理偏移保持单调前进；
    // 传输编码模式保持不变，屏障（含该模式的转义形式）随后由传输层正常解码识别
    this.transport.resetForResync();
    this.utf8Cursor.resetForResync();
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
