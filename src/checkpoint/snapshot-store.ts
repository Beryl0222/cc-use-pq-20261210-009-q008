// 跨层原子状态快照封装、规范化 SHA-256 完整性摘要校验与断点恢复协调器

import { createHash } from 'node:crypto';
import { Utf8ByteCursor } from '../encoding/utf8-cursor';
import { TransportDecoder } from '../encoding/transport-decoder';
import { IncrementalJsonMachine } from '../json/incremental-json-machine';
import { HybridTagLexer } from '../lexer/hybrid-tag-lexer';
import { TimelineSessionEngine } from '../session/timeline-engine';
import { ProcessorCheckpointEnvelope, StreamProcessorConfig } from '../types/stream-types';

export type CheckpointReasonCode = 'INVALID_FORMAT' | 'SCHEMA_MISMATCH' | 'CHECKSUM_MISMATCH' | 'CONFIG_MISMATCH';

export class CheckpointIntegrityError extends Error {
  public readonly reasonCode: CheckpointReasonCode;

  public constructor(reasonCode: CheckpointReasonCode, message: string) {
    super(message);
    this.name = 'CheckpointIntegrityError';
    this.reasonCode = reasonCode;
  }
}

function canonicalizeValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map((item) => canonicalizeValue(item));
  if (value !== null && typeof value === 'object') {
    const record = value as Record<string, unknown>;
    const sorted: Record<string, unknown> = {};
    for (const key of Object.keys(record).sort()) sorted[key] = canonicalizeValue(record[key]);
    return sorted;
  }
  return value;
}

function computeEnvelopeChecksum(body: Omit<ProcessorCheckpointEnvelope, 'checksum'>): string {
  return createHash('sha256').update(JSON.stringify(canonicalizeValue(body)), 'utf8').digest('hex');
}

export class CheckpointSnapshotStore {
  public capture(
    config: StreamProcessorConfig,
    transport: TransportDecoder,
    utf8Cursor: Utf8ByteCursor,
    lexer: HybridTagLexer,
    jsonMachine: IncrementalJsonMachine,
    timeline: TimelineSessionEngine,
  ): ProcessorCheckpointEnvelope {
    const transportState = transport.exportSnapshot();
    const utf8State = utf8Cursor.exportSnapshot();
    // 续解偏移严格对应未经还原的原始输入流物理字节偏移
    const resumeByteOffset = transportState.physicalOffset;
    const unsignedBody: Omit<ProcessorCheckpointEnvelope, 'checksum'> = {
      schemaVersion: 1,
      resumeByteOffset,
      config: { ...config },
      transportState,
      utf8State,
      lexerState: lexer.exportSnapshot(),
      jsonState: jsonMachine.exportSnapshot(),
      timelineState: timeline.exportSnapshot(),
    };
    return { ...unsignedBody, checksum: computeEnvelopeChecksum(unsignedBody) };
  }

  public serialize(envelope: ProcessorCheckpointEnvelope): string {
    return JSON.stringify(envelope, null, 2);
  }

  public parseAndVerify(serialized: string, expectedConfig?: StreamProcessorConfig): ProcessorCheckpointEnvelope {
    let parsed: unknown;
    try {
      parsed = JSON.parse(serialized);
    } catch {
      throw new CheckpointIntegrityError('INVALID_FORMAT', '快照文本不是合法的 UTF-8 JSON 格式');
    }
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new CheckpointIntegrityError('INVALID_FORMAT', '快照根节点必须是对象结构');
    }
    const candidate = parsed as Partial<ProcessorCheckpointEnvelope>;
    if (candidate.schemaVersion !== 1) {
      throw new CheckpointIntegrityError('SCHEMA_MISMATCH', `不支持的快照版本号：${String(candidate.schemaVersion)}`);
    }
    if (
      typeof candidate.resumeByteOffset !== 'number' || !Number.isInteger(candidate.resumeByteOffset) || candidate.resumeByteOffset < 0 ||
      !candidate.config || !candidate.transportState || !candidate.utf8State || !candidate.lexerState || !candidate.jsonState || !candidate.timelineState ||
      typeof candidate.checksum !== 'string'
    ) {
      throw new CheckpointIntegrityError('INVALID_FORMAT', '快照缺少必要的跨层状态字段或校验值');
    }

    const unsignedBody: Omit<ProcessorCheckpointEnvelope, 'checksum'> = {
      schemaVersion: 1,
      resumeByteOffset: candidate.resumeByteOffset,
      config: candidate.config,
      transportState: candidate.transportState,
      utf8State: candidate.utf8State,
      lexerState: candidate.lexerState,
      jsonState: candidate.jsonState,
      timelineState: candidate.timelineState,
    };
    if (computeEnvelopeChecksum(unsignedBody) !== candidate.checksum) {
      throw new CheckpointIntegrityError('CHECKSUM_MISMATCH', '快照 SHA-256 完整性摘要不匹配，状态可能已被篡改');
    }
    if (
      expectedConfig &&
      (expectedConfig.maxPendingBytes !== candidate.config.maxPendingBytes ||
        expectedConfig.maxJsonDepth !== candidate.config.maxJsonDepth ||
        expectedConfig.strictEntityCheck !== candidate.config.strictEntityCheck)
    ) {
      throw new CheckpointIntegrityError('CONFIG_MISMATCH', '恢复配置与快照生成时的缓冲上限或嵌套深度配置不一致');
    }
    return candidate as ProcessorCheckpointEnvelope;
  }

  public restoreInto(
    envelope: ProcessorCheckpointEnvelope,
    transport: TransportDecoder,
    utf8Cursor: Utf8ByteCursor,
    lexer: HybridTagLexer,
    jsonMachine: IncrementalJsonMachine,
    timeline: TimelineSessionEngine,
  ): void {
    transport.restoreSnapshot(envelope.transportState);
    utf8Cursor.restoreSnapshot(envelope.utf8State);
    jsonMachine.restoreSnapshot(envelope.jsonState);
    lexer.restoreSnapshot(envelope.lexerState);
    timeline.restoreSnapshot(envelope.timelineState);
  }
}
