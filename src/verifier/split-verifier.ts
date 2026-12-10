// 任意切分调度构造器与多切分流式输出等价性、峰值缓冲及断点续解核验引擎

import { CompleteStreamRun, StageCueStreamProcessor } from '../pipeline/stream-processor';
import {
  DEFAULT_PROCESSOR_CONFIG, SessionSummary, StageCueEvent,
  StreamDiagnostic, StreamProcessorConfig,
} from '../types/stream-types';

export type SplitScheduleKind = 'whole' | 'single-byte' | 'half-tag' | 'utf8-mid-char' | 'burst-jitter' | 'checkpoint-resume';

export interface ScheduleCheckDetail {
  readonly schedule: SplitScheduleKind;
  readonly chunkCount: number;
  readonly peakPendingBytes: number;
  readonly withinPendingBudget: boolean;
  readonly eventsEquivalent: boolean;
  readonly diagnosticsEquivalent: boolean;
  readonly summaryEquivalent: boolean;
  readonly firstMismatchReason?: string;
}

export interface SplitVerificationReport {
  readonly passed: boolean;
  readonly inputByteLength: number;
  readonly maxPendingBytes: number;
  readonly baselineEventCount: number;
  readonly baselineDiagnosticCount: number;
  readonly baselineFinalDigest: string;
  readonly baselinePeakPendingBytes: number;
  readonly schedules: readonly ScheduleCheckDetail[];
}

export function buildChunkSchedule(input: Uint8Array, kind: Exclude<SplitScheduleKind, 'checkpoint-resume'>, seed = 20261210): Uint8Array[] {
  if (input.length === 0) return [];
  if (kind === 'whole') return [input];

  if (kind === 'single-byte') {
    const out: Uint8Array[] = [];
    for (let i = 0; i < input.length; i += 1) out.push(input.subarray(i, i + 1));
    return out;
  }
  if (kind === 'half-tag') {
    const cutPoints = new Set<number>();
    // 0x3d '=' 同时覆盖场控标签属性等号与 Quoted-Printable 转义起始；0x0d '\r' 覆盖软换行折行
    const triggers = new Set<number>([0x3c, 0x2f, 0x3d, 0x22, 0x5d, 0x7d, 0x5c, 0x26, 0x40, 0x0d]);
    for (let i = 0; i < input.length - 1; i += 1) {
      if (triggers.has(input[i]!)) {
        cutPoints.add(i + 1);
        if (i + 2 < input.length) cutPoints.add(i + 2);
      }
    }
    return sliceByCutPoints(input, cutPoints);
  }
  if (kind === 'utf8-mid-char') {
    const cutPoints = new Set<number>();
    for (let i = 0; i < input.length - 1; i += 1) {
      const b = input[i]!;
      // 覆盖原始多字节字节，以及 QP 十六进制转义内的 A-F/a-f 数字与 \uXXXX 中段
      if (b >= 0x80) cutPoints.add(i + 1);
      else if (b === 0x5c && i + 3 < input.length && input[i + 1] === 0x75) cutPoints.add(i + 3);
      else if (b === 0x3d && i + 1 < input.length) cutPoints.add(i + 2);
    }
    return sliceByCutPoints(input, cutPoints);
  }

  const out: Uint8Array[] = [];
  let state = seed >>> 0 || 1;
  let offset = 0;
  let trickleTurn = true;
  while (offset < input.length) {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    const rand = state >>> 0;
    const step = trickleTurn ? (rand % 3) + 1 : (rand % 193) + 32;
    trickleTurn = !trickleTurn;
    const next = Math.min(input.length, offset + step);
    out.push(input.subarray(offset, next));
    offset = next;
  }
  return out;
}

function sliceByCutPoints(input: Uint8Array, cuts: Set<number>): Uint8Array[] {
  const sorted = Array.from(cuts).filter((idx) => idx > 0 && idx < input.length).sort((a, b) => a - b);
  if (sorted.length === 0) {
    const mid = Math.max(1, Math.floor(input.length / 2));
    return [input.subarray(0, mid), input.subarray(mid)];
  }
  const chunks: Uint8Array[] = [];
  let prev = 0;
  for (const idx of sorted) {
    chunks.push(input.subarray(prev, idx));
    prev = idx;
  }
  if (prev < input.length) chunks.push(input.subarray(prev));
  return chunks;
}

export function runWithCheckpoints(
  input: Uint8Array,
  checkpointOffsets: readonly number[],
  config?: Partial<StreamProcessorConfig>,
): { readonly run: CompleteStreamRun; readonly chunkCount: number } {
  const validCuts = Array.from(new Set(checkpointOffsets)).filter((n) => n > 0 && n < input.length).sort((a, b) => a - b);
  let processor = new StageCueStreamProcessor(config);
  const events: StageCueEvent[] = [];
  const diagnostics: StreamDiagnostic[] = [];
  let prev = 0;
  let chunkCount = 0;

  for (const cut of validCuts) {
    const step = processor.push(input.subarray(prev, cut));
    events.push(...step.events);
    diagnostics.push(...step.diagnostics);
    chunkCount += 1;

    const serialized = processor.exportCheckpoint();
    processor = StageCueStreamProcessor.fromCheckpoint(serialized, config);
    if (processor.resumeByteOffset !== cut) {
      throw new Error(`快照恢复字节偏移异常：期望 ${cut}，实际 ${processor.resumeByteOffset}`);
    }
    prev = processor.resumeByteOffset;
  }

  for (let pos = prev; pos < input.length; pos += 3) {
    const step = processor.push(input.subarray(pos, Math.min(input.length, pos + 3)));
    events.push(...step.events);
    diagnostics.push(...step.diagnostics);
    chunkCount += 1;
  }

  const tail = processor.finish();
  events.push(...tail.events);
  diagnostics.push(...tail.diagnostics);
  return { run: { events, diagnostics, summary: processor.getSummary() }, chunkCount };
}

function compareArrays<T>(label: string, baseline: readonly T[], candidate: readonly T[]): string | undefined {
  if (baseline.length !== candidate.length) return `${label}总数不一致：基线=${baseline.length}，当前=${candidate.length}`;
  for (let i = 0; i < baseline.length; i += 1) {
    const a = JSON.stringify(baseline[i]);
    const b = JSON.stringify(candidate[i]);
    if (a !== b) return `第 ${i + 1} 条${label}不一致：基线=${a}，当前=${b}`;
  }
  return undefined;
}

function compareSummaries(baseline: SessionSummary, candidate: SessionSummary): string | undefined {
  return JSON.stringify(baseline) === JSON.stringify(candidate)
    ? undefined
    : `会话摘要或回放索引不一致（基线=${baseline.finalStateDigest}，当前=${candidate.finalStateDigest}）`;
}

export class SplitEquivalenceVerifier {
  public verifyAllSchedules(input: Uint8Array, partialConfig?: Partial<StreamProcessorConfig>): SplitVerificationReport {
    const config: StreamProcessorConfig = { ...DEFAULT_PROCESSOR_CONFIG, ...partialConfig };
    const baseline = StageCueStreamProcessor.runChunks(buildChunkSchedule(input, 'whole'), config);
    const scheduleKinds: Array<Exclude<SplitScheduleKind, 'checkpoint-resume'>> = ['whole', 'single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'];
    const details: ScheduleCheckDetail[] = [];

    for (const kind of scheduleKinds) {
      const chunks = buildChunkSchedule(input, kind);
      const run = StageCueStreamProcessor.runChunks(chunks, config);
      details.push(this.inspectCandidate(kind, chunks.length, config.maxPendingBytes, baseline, run));
    }

    const checkpointCuts = this.selectInterestingCheckpointOffsets(input);
    const resumed = runWithCheckpoints(input, checkpointCuts, config);
    details.push(this.inspectCandidate('checkpoint-resume', resumed.chunkCount, config.maxPendingBytes, baseline, resumed.run));

    const passed = details.every((d) => d.withinPendingBudget && d.eventsEquivalent && d.diagnosticsEquivalent && d.summaryEquivalent);
    return {
      passed,
      inputByteLength: input.length,
      maxPendingBytes: config.maxPendingBytes,
      baselineEventCount: baseline.events.length,
      baselineDiagnosticCount: baseline.diagnostics.length,
      baselineFinalDigest: baseline.summary.finalStateDigest,
      baselinePeakPendingBytes: baseline.summary.peakPendingBytes,
      schedules: details,
    };
  }

  private inspectCandidate(schedule: SplitScheduleKind, chunkCount: number, maxPendingBytes: number, baseline: CompleteStreamRun, candidate: CompleteStreamRun): ScheduleCheckDetail {
    const eventDiff = compareArrays('事件', baseline.events, candidate.events);
    const diagDiff = compareArrays('诊断', baseline.diagnostics, candidate.diagnostics);
    const summaryDiff = compareSummaries(baseline.summary, candidate.summary);
    const hasOverflowDiag = candidate.diagnostics.some((d) => d.code === 'BUFFER_LIMIT_EXCEEDED');
    const withinPendingBudget = hasOverflowDiag || candidate.summary.peakPendingBytes <= maxPendingBytes;
    const budgetDiff = withinPendingBudget ? undefined : `峰值待定缓冲 ${candidate.summary.peakPendingBytes} 超过预算 ${maxPendingBytes}`;
    const firstMismatchReason = budgetDiff ?? eventDiff ?? diagDiff ?? summaryDiff;
    return {
      schedule, chunkCount, peakPendingBytes: candidate.summary.peakPendingBytes, withinPendingBudget,
      eventsEquivalent: !eventDiff, diagnosticsEquivalent: !diagDiff, summaryEquivalent: !summaryDiff,
      ...(firstMismatchReason ? { firstMismatchReason } : {}),
    };
  }

  private selectInterestingCheckpointOffsets(input: Uint8Array): number[] {
    const cuts: number[] = [];
    for (let i = 1; i < input.length - 1; i += 1) {
      const b = input[i]!;
      if (cuts.length === 0 && b >= 0x80 && b <= 0xbf) cuts.push(i);
      else if (cuts.length === 1 && b === 0x3d) cuts.push(i);
      else if (cuts.length === 2 && b === 0x3a) cuts.push(i + 1);
    }
    // 追加 Quoted-Printable 亚转义切点：'=' 之后、'=X' 之后、'=' 后紧跟 '\r' 的软换行半途
    let qpCuts = 0;
    for (let i = 0; i < input.length - 1 && qpCuts < 3; i += 1) {
      if (input[i] === 0x3d) {
        if (!cuts.includes(i + 1)) { cuts.push(i + 1); qpCuts += 1; }
        if (input[i + 1] !== 0x0d && input[i + 1] !== 0x0a && i + 2 < input.length && !cuts.includes(i + 2)) {
          cuts.push(i + 2); qpCuts += 1;
        }
        if (input[i + 1] === 0x0d && i + 2 < input.length && !cuts.includes(i + 2)) {
          cuts.push(i + 2); qpCuts += 1;
        }
      }
    }
    if (input.length > 8) cuts.push(Math.floor(input.length / 3), Math.floor((input.length * 2) / 3));
    return cuts;
  }
}
