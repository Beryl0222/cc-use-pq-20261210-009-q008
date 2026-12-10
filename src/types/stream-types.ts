// 流式事件解析状态机的公共数据契约、诊断编码与快照结构定义

export type SchemaVersion = 'v1' | 'v2';
export type CueVisibilityMode = 'public_general' | 'private_referral';
export type SpeakerRole = 'host' | 'specialist' | 'moderator';
export type RedactionKind = 'phone' | 'id_no' | 'address' | 'case_ref' | 'custom';
export type StampVerdict = 'approved' | 'needs_followup' | 'rehearsal_revision';
export type SegmentPhase = 'warmup' | 'qa' | 'wrapup';
export type ToolEventKind = 'policy_card' | 'handoff_ticket' | 'followup_plan';
export type DiagnosticSeverity = 'warning' | 'error';

export type DiagnosticCode =
  | 'UTF8_INVALID_BYTE' | 'UTF8_MALFORMED_SEQUENCE' | 'UTF8_TRUNCATED_AT_EOF'
  | 'QP_INVALID_ESCAPE' | 'QP_TRUNCATED_AT_EOF'
  | 'PI_UNKNOWN_TARGET' | 'PI_INVALID_MODE'
  | 'LEXER_UNESCAPED_LT' | 'LEXER_UNKNOWN_ENTITY' | 'LEXER_MALFORMED_TAG'
  | 'LEXER_UNCLOSED_TAG_AT_EOF' | 'LEXER_UNCLOSED_RAW_AT_EOF'
  | 'LEXER_UNCLOSED_COMMENT_AT_EOF' | 'LEXER_UNCLOSED_TOOL_EVENT_AT_EOF'
  | 'BUFFER_LIMIT_EXCEEDED' | 'JSON_SYNTAX_ERROR' | 'JSON_DEPTH_EXCEEDED'
  | 'CONTRACT_UNKNOWN_TAG' | 'CONTRACT_INVALID_ATTRIBUTE'
  | 'CONTRACT_INVALID_TOOL_PAYLOAD' | 'CONTRACT_PUBLIC_REFERRAL_LEAK'
  | 'TIMELINE_NESTED_CUE' | 'TIMELINE_UNMATCHED_CLOSE' | 'TIMELINE_TURN_OUT_OF_ORDER'
  | 'TIMELINE_UNKNOWN_TICKET_REF' | 'TIMELINE_UNKNOWN_CUE_STAMP' | 'TIMELINE_UNCLOSED_SCOPE_AT_EOF';

export interface ByteSpan {
  readonly startByteOffset: number;
  readonly endByteOffset: number;
}

export interface StreamDiagnostic extends ByteSpan {
  readonly code: DiagnosticCode;
  readonly severity: DiagnosticSeverity;
  readonly message: string;
  readonly layer: 'utf8' | 'transport' | 'lexer' | 'json' | 'contract' | 'timeline';
  readonly contextCueId?: string;
}

export interface DecodedCharSpan {
  readonly text: string;
  readonly codePoint: number;
  readonly byteStart: number;
  readonly byteEnd: number;
}

export interface SegmentMarkerRecord {
  readonly segmentId: string;
  readonly title: string;
  readonly topic: string;
  readonly phase: SegmentPhase;
}

export interface CueOpenRecord {
  readonly cueId: string;
  readonly schemaVersion: SchemaVersion;
  readonly speakerRole: SpeakerRole;
  readonly department: string;
  readonly mode: CueVisibilityMode;
  readonly turnIndex: number;
  readonly timestamp: string;
}

export interface RedactionOpenRecord {
  readonly kind: RedactionKind;
  readonly mask: string;
  readonly reason: string;
}

export interface PolicyCardPayload {
  readonly kind: 'policy_card';
  readonly schemaVersion: SchemaVersion;
  readonly eventId: string;
  readonly cueId?: string;
  readonly cardId: string;
  readonly topic: string;
  readonly generalRule: string;
  readonly applicableGroups: readonly string[];
  readonly effectivePeriod: string;
  readonly cautionNote?: string;
}

export interface HandoffTicketPayload {
  readonly kind: 'handoff_ticket';
  readonly schemaVersion: SchemaVersion;
  readonly eventId: string;
  readonly cueId?: string;
  readonly ticketId: string;
  readonly targetDepartment: string;
  readonly issueSummary: string;
  readonly slaHours: number;
  readonly contactChannel: 'private_inbox' | 'callback_window' | 'public_screen';
  readonly requiresMaterialCheck: boolean;
}

export interface FollowupPlanPayload {
  readonly kind: 'followup_plan';
  readonly schemaVersion: SchemaVersion;
  readonly eventId: string;
  readonly cueId?: string;
  readonly planId: string;
  readonly ticketId: string;
  readonly checklist: readonly string[];
  readonly deadlineHours: number;
  readonly ownerDepartment: string;
}

export type NormalizedToolPayload = PolicyCardPayload | HandoffTicketPayload | FollowupPlanPayload;

export interface ReviewStampRecord {
  readonly schemaVersion: SchemaVersion;
  readonly targetCueId: string;
  readonly targetTicketId?: string;
  readonly reviewerRole: string;
  readonly verdict: StampVerdict;
  readonly timestamp: string;
  readonly note?: string;
}

export type StreamEventPayload =
  | { readonly type: 'segment_marker'; readonly segment: SegmentMarkerRecord }
  | { readonly type: 'cue_opened'; readonly cue: CueOpenRecord }
  | { readonly type: 'cue_closed'; readonly cueId: string; readonly publicCharCount: number; readonly redactedSpanCount: number; readonly attachedTicketIds: readonly string[] }
  | { readonly type: 'narrative_text'; readonly cueId?: string; readonly segmentId?: string; readonly publicText: string; readonly isVerbatimRaw: boolean; readonly redacted: boolean; readonly redactionKind?: RedactionKind; readonly originalByteLength: number }
  | { readonly type: 'redaction_opened'; readonly cueId?: string; readonly redaction: RedactionOpenRecord }
  | { readonly type: 'redaction_closed'; readonly cueId?: string; readonly kind: RedactionKind; readonly maskedByteLength: number }
  | { readonly type: 'tool_data'; readonly activeCueId?: string; readonly tool: NormalizedToolPayload }
  | { readonly type: 'review_stamped'; readonly stamp: ReviewStampRecord; readonly matchedCue: boolean; readonly matchedTicket: boolean }
  | { readonly type: 'sync_resumed'; readonly discardedByteLength: number; readonly reason: 'explicit_barrier' | 'fault_recovery' };

export interface StageCueEvent extends ByteSpan {
  readonly eventSeq: number;
  readonly payload: StreamEventPayload;
  readonly stateDigest: string;
}

export interface ReplayIndexEntry extends ByteSpan {
  readonly eventSeq: number;
  readonly eventType: StreamEventPayload['type'];
  readonly cueId?: string;
  readonly stateDigest: string;
}

export interface CueLedgerSummary {
  readonly cueId: string;
  readonly speakerRole: SpeakerRole;
  readonly department: string;
  readonly mode: CueVisibilityMode;
  readonly turnIndex: number;
  readonly closed: boolean;
  readonly publicCharCount: number;
  readonly redactedSpanCount: number;
  readonly policyCardIds: readonly string[];
  readonly ticketIds: readonly string[];
  readonly followupPlanIds: readonly string[];
  readonly latestVerdict: StampVerdict | 'unreviewed';
}

export interface SessionSummary {
  readonly totalBytesProcessed: number;
  readonly peakPendingBytes: number;
  readonly emittedEventCount: number;
  readonly diagnosticCount: number;
  readonly errorDiagnosticCount: number;
  readonly finalStateDigest: string;
  readonly cues: readonly CueLedgerSummary[];
  readonly replayIndex: readonly ReplayIndexEntry[];
}

export interface StreamProcessorConfig {
  readonly maxPendingBytes: number;
  readonly maxJsonDepth: number;
  readonly strictEntityCheck: boolean;
}

export const DEFAULT_PROCESSOR_CONFIG: StreamProcessorConfig = {
  maxPendingBytes: 4096,
  maxJsonDepth: 24,
  strictEntityCheck: true,
};

export interface StepPushResult {
  readonly events: readonly StageCueEvent[];
  readonly diagnostics: readonly StreamDiagnostic[];
  readonly currentPendingBytes: number;
  readonly peakPendingBytes: number;
}

export interface Utf8CursorSnapshot {
  // nextByteOffset 为还原后逻辑字节流的虚拟偏移；nextPhysicalByteOffset 为原始输入流物理偏移
  readonly nextByteOffset: number;
  readonly nextPhysicalByteOffset: number;
  readonly expectedLen: number;
  readonly pendingBytes: readonly number[];
  readonly pendingPhysicalStarts: readonly number[];
  readonly pendingPhysicalEnds: readonly number[];
  readonly malformedCount: number;
}

export type TransportEncodingMode = 'raw' | 'qp';

export interface TransportDecoderSnapshot {
  readonly mode: TransportEncodingMode;
  readonly physicalOffset: number;
  readonly logicalOffset: number;
  readonly qpState: 'idle' | 'eq_seen' | 'eq_hex' | 'eq_cr';
  readonly qpHexNibble: number;
  readonly qpEscapeStart: number;
  readonly qpHeldPhysicalStart: number;
  readonly piProbeActive: boolean;
  readonly piProbeBytes: readonly number[];
  readonly piProbePhysicalStarts: readonly number[];
  readonly piParserState: string;
}

export type JsonValue = string | number | boolean | null | readonly JsonValue[] | { readonly [key: string]: JsonValue };

export interface ProcessorCheckpointEnvelope {
  readonly schemaVersion: 1;
  readonly resumeByteOffset: number;
  readonly config: StreamProcessorConfig;
  readonly transportState: TransportDecoderSnapshot;
  readonly utf8State: Utf8CursorSnapshot;
  readonly lexerState: Record<string, unknown>;
  readonly jsonState: Record<string, unknown>;
  readonly timelineState: Record<string, unknown>;
  readonly checksum: string;
}
