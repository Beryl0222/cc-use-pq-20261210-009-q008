// StageCue Stream 公共库入口导出

export * from './types/stream-types';
export { Utf8ByteCursor, Utf8StepOutcome } from './encoding/utf8-cursor';
export { TransportDecoder, TransportStepOutcome, LogicalByte } from './encoding/transport-decoder';
export { IncrementalJsonMachine, JsonFinishResult } from './json/incremental-json-machine';
export { HybridTagLexer, LexerStepOutcome, RawLexerToken } from './lexer/hybrid-tag-lexer';
export { ContractNormalizer, NormalizationOutcome, NormalizedDomainToken } from './protocol/contract-normalizer';
export { TimelineSessionEngine, TimelineStepOutcome } from './session/timeline-engine';
export { CheckpointIntegrityError, CheckpointReasonCode, CheckpointSnapshotStore } from './checkpoint/snapshot-store';
export { CompleteStreamRun, StageCueStreamProcessor } from './pipeline/stream-processor';
export { buildChunkSchedule, runWithCheckpoints, ScheduleCheckDetail, SplitEquivalenceVerifier, SplitScheduleKind, SplitVerificationReport } from './verifier/split-verifier';
export { executeCli } from './cli/stagecue-cli';
