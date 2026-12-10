// 会话时间线作用域状态机、脱敏掩码传播、跨记录关联账本与回放偏移索引引擎

import { NormalizedDomainToken } from '../protocol/contract-normalizer';
import {
  CueLedgerSummary, CueOpenRecord, CueVisibilityMode, RedactionOpenRecord,
  ReplayIndexEntry, SegmentMarkerRecord, SessionSummary, StageCueEvent,
  StampVerdict, StreamDiagnostic, StreamEventPayload,
} from '../types/stream-types';

interface ActiveCueFrame { readonly header: CueOpenRecord; readonly openByteOffset: number; publicCharCount: number; redactedSpanCount: number }
interface ActiveRedactionFrame { readonly header: RedactionOpenRecord; readonly openByteOffset: number; maskedByteLength: number }
interface MutableCueLedger {
  readonly header: CueOpenRecord; closed: boolean; publicCharCount: number; redactedSpanCount: number;
  readonly policyCardIds: string[]; readonly ticketIds: string[]; readonly followupPlanIds: string[];
  latestVerdict: StampVerdict | 'unreviewed';
}

export interface TimelineStepOutcome { readonly events: readonly StageCueEvent[]; readonly diagnostics: readonly StreamDiagnostic[] }

const FNV_OFFSET_BASIS = 0x811c9dc5;
const FNV_PRIME = 0x01000193;

function updateFnv1a(hash: number, text: string): number {
  let h = hash >>> 0;
  for (let i = 0; i < text.length; i += 1) {
    h ^= text.charCodeAt(i);
    h = Math.imul(h, FNV_PRIME) >>> 0;
  }
  return h >>> 0;
}

export class TimelineSessionEngine {
  private nextEventSeq = 1;
  private rollingHash = FNV_OFFSET_BASIS;
  private activeSegment: SegmentMarkerRecord | null = null;
  private lastTurnInSegment = 0;
  private openCue: ActiveCueFrame | null = null;
  private openRedactions: ActiveRedactionFrame[] = [];
  private openStampCount = 0;
  private cueOrder: string[] = [];
  private cueLedger: Map<string, MutableCueLedger> = new Map();
  private knownTicketToCue: Map<string, string | undefined> = new Map();
  private replayIndex: ReplayIndexEntry[] = [];
  private totalDiagnostics = 0;
  private errorDiagnostics = 0;

  public get activeCueId(): string | undefined { return this.openCue?.header.cueId; }
  public get activeCueMode(): CueVisibilityMode | undefined { return this.openCue?.header.mode; }
  public get currentStateDigest(): string { return this.rollingHash.toString(16).padStart(8, '0'); }

  public recordExternalDiagnostics(diagnostics: readonly StreamDiagnostic[]): void {
    for (const d of diagnostics) {
      this.totalDiagnostics += 1;
      if (d.severity === 'error') this.errorDiagnostics += 1;
      this.rollingHash = updateFnv1a(this.rollingHash, `diag:${d.code}:${d.startByteOffset}:${d.endByteOffset}`);
    }
  }

  public applyToken(token: NormalizedDomainToken): TimelineStepOutcome {
    const events: StageCueEvent[] = [];
    const diagnostics: StreamDiagnostic[] = [];

    switch (token.kind) {
      case 'segment': {
        this.activeSegment = token.record;
        this.lastTurnInSegment = 0;
        events.push(this.emitEvent({ type: 'segment_marker', segment: token.record }, token.startByteOffset, token.endByteOffset, undefined));
        break;
      }
      case 'cue_open': {
        if (this.openCue) {
          diagnostics.push(this.diag('TIMELINE_NESTED_CUE', 'error', token.startByteOffset, token.endByteOffset, `前序 <cue id="${this.openCue.header.cueId}"> 未闭合，强制收口`, this.openCue.header.cueId));
          this.closeCurrentCue(token.startByteOffset, token.startByteOffset, events);
        }
        if (token.record.turnIndex <= this.lastTurnInSegment) {
          diagnostics.push(this.diag('TIMELINE_TURN_OUT_OF_ORDER', 'warning', token.startByteOffset, token.endByteOffset, `<cue id="${token.record.cueId}"> 轮次号 ${token.record.turnIndex} 未递增`, token.record.cueId));
        }
        this.lastTurnInSegment = Math.max(this.lastTurnInSegment, token.record.turnIndex);

        if (!this.cueLedger.has(token.record.cueId)) this.cueOrder.push(token.record.cueId);
        this.cueLedger.set(token.record.cueId, {
          header: token.record, closed: token.selfClosing, publicCharCount: 0, redactedSpanCount: 0,
          policyCardIds: [], ticketIds: [], followupPlanIds: [], latestVerdict: 'unreviewed',
        });
        events.push(this.emitEvent({ type: 'cue_opened', cue: token.record }, token.startByteOffset, token.endByteOffset, token.record.cueId));
        if (token.selfClosing) {
          events.push(this.emitEvent({ type: 'cue_closed', cueId: token.record.cueId, publicCharCount: 0, redactedSpanCount: 0, attachedTicketIds: [] }, token.startByteOffset, token.endByteOffset, token.record.cueId));
        } else {
          this.openCue = { header: token.record, openByteOffset: token.startByteOffset, publicCharCount: 0, redactedSpanCount: 0 };
        }
        break;
      }
      case 'cue_close': {
        if (!this.openCue) {
          diagnostics.push(this.diag('TIMELINE_UNMATCHED_CLOSE', 'error', token.startByteOffset, token.endByteOffset, '遇到没有对应开启作用域的 </cue>'));
          break;
        }
        while (this.openRedactions.length > 0) {
          const orphan = this.openRedactions.pop()!;
          diagnostics.push(this.diag('TIMELINE_UNMATCHED_CLOSE', 'error', orphan.openByteOffset, token.startByteOffset, '</cue> 闭合前存在未闭合的内层 <redact>', this.openCue.header.cueId));
          events.push(this.emitEvent({ type: 'redaction_closed', cueId: this.openCue.header.cueId, kind: orphan.header.kind, maskedByteLength: orphan.maskedByteLength }, token.startByteOffset, token.startByteOffset, this.openCue.header.cueId));
        }
        this.closeCurrentCue(token.startByteOffset, token.endByteOffset, events);
        break;
      }
      case 'redact_open': {
        const cueId = this.openCue?.header.cueId;
        events.push(this.emitEvent({ type: 'redaction_opened', ...(cueId ? { cueId } : {}), redaction: token.record }, token.startByteOffset, token.endByteOffset, cueId));
        if (token.selfClosing) {
          events.push(this.emitEvent({ type: 'redaction_closed', ...(cueId ? { cueId } : {}), kind: token.record.kind, maskedByteLength: 0 }, token.startByteOffset, token.endByteOffset, cueId));
        } else {
          this.openRedactions.push({ header: token.record, openByteOffset: token.startByteOffset, maskedByteLength: 0 });
        }
        break;
      }
      case 'redact_close': {
        const top = this.openRedactions.pop();
        if (!top) {
          diagnostics.push(this.diag('TIMELINE_UNMATCHED_CLOSE', 'error', token.startByteOffset, token.endByteOffset, '遇到没有对应开启作用域的 </redact>', this.activeCueId));
          break;
        }
        const cueId = this.openCue?.header.cueId;
        if (this.openCue) {
          this.openCue.redactedSpanCount += 1;
          const ledger = this.cueLedger.get(this.openCue.header.cueId);
          if (ledger) ledger.redactedSpanCount += 1;
        }
        events.push(this.emitEvent({ type: 'redaction_closed', ...(cueId ? { cueId } : {}), kind: top.header.kind, maskedByteLength: top.maskedByteLength }, token.startByteOffset, token.endByteOffset, cueId));
        break;
      }
      case 'narrative': {
        if (!token.isVerbatimRaw && this.openRedactions.length === 0 && token.text.trim().length === 0 && !this.openCue) break;
        const originalBytes = Buffer.byteLength(token.text, 'utf8');
        const activeRedaction = this.openRedactions[this.openRedactions.length - 1];
        let publicText = token.text;
        let redacted = false;
        if (activeRedaction) {
          redacted = true;
          activeRedaction.maskedByteLength += originalBytes;
          publicText = activeRedaction.header.mask;
        }
        if (this.openCue) {
          this.openCue.publicCharCount += [...publicText].length;
          const ledger = this.cueLedger.get(this.openCue.header.cueId);
          if (ledger) ledger.publicCharCount = this.openCue.publicCharCount;
        }
        const cueId = this.openCue?.header.cueId;
        const segmentId = this.activeSegment?.segmentId;
        events.push(this.emitEvent({
          type: 'narrative_text', publicText, isVerbatimRaw: token.isVerbatimRaw, redacted, originalByteLength: originalBytes,
          ...(cueId ? { cueId } : {}), ...(segmentId ? { segmentId } : {}),
          ...(activeRedaction ? { redactionKind: activeRedaction.header.kind } : {}),
        }, token.startByteOffset, token.endByteOffset, cueId));
        break;
      }
      case 'tool_payload': {
        const targetCueId = token.payload.cueId ?? this.openCue?.header.cueId;
        const ledger = targetCueId ? this.cueLedger.get(targetCueId) : undefined;
        if (token.payload.kind === 'policy_card') {
          if (ledger) ledger.policyCardIds.push(token.payload.cardId);
        } else if (token.payload.kind === 'handoff_ticket') {
          this.knownTicketToCue.set(token.payload.ticketId, targetCueId);
          if (ledger) ledger.ticketIds.push(token.payload.ticketId);
        } else {
          if (!this.knownTicketToCue.has(token.payload.ticketId)) {
            diagnostics.push(this.diag('TIMELINE_UNKNOWN_TICKET_REF', 'warning', token.startByteOffset, token.endByteOffset, `followup_plan "${token.payload.planId}" 引用了未知转介单 "${token.payload.ticketId}"`, targetCueId));
          }
          const ownerCueId = targetCueId ?? this.knownTicketToCue.get(token.payload.ticketId);
          const ownerLedger = ownerCueId ? this.cueLedger.get(ownerCueId) : undefined;
          if (ownerLedger) ownerLedger.followupPlanIds.push(token.payload.planId);
        }
        events.push(this.emitEvent({ type: 'tool_data', ...(targetCueId ? { activeCueId: targetCueId } : {}), tool: token.payload }, token.startByteOffset, token.endByteOffset, targetCueId));
        break;
      }
      case 'stamp_open': {
        if (!token.selfClosing) this.openStampCount += 1;
        const ledger = this.cueLedger.get(token.record.targetCueId);
        const matchedCue = Boolean(ledger);
        const matchedTicket = token.record.targetTicketId ? this.knownTicketToCue.has(token.record.targetTicketId) : true;
        if (!matchedCue) {
          diagnostics.push(this.diag('TIMELINE_UNKNOWN_CUE_STAMP', 'warning', token.startByteOffset, token.endByteOffset, `审核时标指向未知轮次 cue="${token.record.targetCueId}"`, token.record.targetCueId));
        } else if (ledger) {
          ledger.latestVerdict = token.record.verdict;
        }
        if (!matchedTicket && token.record.targetTicketId) {
          diagnostics.push(this.diag('TIMELINE_UNKNOWN_TICKET_REF', 'warning', token.startByteOffset, token.endByteOffset, `审核时标指向未知转介单 ticket="${token.record.targetTicketId}"`, token.record.targetCueId));
        }
        events.push(this.emitEvent({ type: 'review_stamped', stamp: token.record, matchedCue, matchedTicket }, token.startByteOffset, token.endByteOffset, token.record.targetCueId));
        break;
      }
      case 'stamp_close': {
        if (this.openStampCount <= 0) diagnostics.push(this.diag('TIMELINE_UNMATCHED_CLOSE', 'error', token.startByteOffset, token.endByteOffset, '遇到没有对应 <stamp> 的 </stamp>', this.activeCueId));
        else this.openStampCount -= 1;
        break;
      }
      case 'sync': {
        if (token.reason === 'fault_recovery') {
          this.openRedactions = [];
          this.openStampCount = 0;
          if (this.openCue) this.closeCurrentCue(token.startByteOffset, token.endByteOffset, events);
        }
        events.push(this.emitEvent({ type: 'sync_resumed', discardedByteLength: token.discardedByteLength, reason: token.reason }, token.startByteOffset, token.endByteOffset, this.activeCueId));
        break;
      }
    }

    this.recordExternalDiagnostics(diagnostics);
    return { events, diagnostics };
  }

  public finishEof(eofByteOffset: number): TimelineStepOutcome {
    const events: StageCueEvent[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    while (this.openRedactions.length > 0) {
      const unclosed = this.openRedactions.pop()!;
      const cueId = this.openCue?.header.cueId;
      diagnostics.push(this.diag('TIMELINE_UNCLOSED_SCOPE_AT_EOF', 'error', unclosed.openByteOffset, eofByteOffset, `流结束处 <redact kind="${unclosed.header.kind}"> 仍未闭合`, cueId));
      events.push(this.emitEvent({ type: 'redaction_closed', ...(cueId ? { cueId } : {}), kind: unclosed.header.kind, maskedByteLength: unclosed.maskedByteLength }, eofByteOffset, eofByteOffset, cueId));
    }
    if (this.openStampCount > 0) {
      diagnostics.push(this.diag('TIMELINE_UNCLOSED_SCOPE_AT_EOF', 'error', eofByteOffset, eofByteOffset, '流结束处存在未闭合的 <stamp>', this.activeCueId));
      this.openStampCount = 0;
    }
    if (this.openCue) {
      diagnostics.push(this.diag('TIMELINE_UNCLOSED_SCOPE_AT_EOF', 'error', this.openCue.openByteOffset, eofByteOffset, `流结束处 <cue id="${this.openCue.header.cueId}"> 仍未闭合`, this.openCue.header.cueId));
      this.closeCurrentCue(eofByteOffset, eofByteOffset, events);
    }
    this.recordExternalDiagnostics(diagnostics);
    return { events, diagnostics };
  }

  public buildSummary(totalBytesProcessed: number, peakPendingBytes: number): SessionSummary {
    const cues: CueLedgerSummary[] = this.cueOrder.map((cueId) => {
      const e = this.cueLedger.get(cueId)!;
      return {
        cueId: e.header.cueId, speakerRole: e.header.speakerRole, department: e.header.department,
        mode: e.header.mode, turnIndex: e.header.turnIndex, closed: e.closed,
        publicCharCount: e.publicCharCount, redactedSpanCount: e.redactedSpanCount,
        policyCardIds: [...e.policyCardIds], ticketIds: [...e.ticketIds],
        followupPlanIds: [...e.followupPlanIds], latestVerdict: e.latestVerdict,
      };
    });
    return {
      totalBytesProcessed, peakPendingBytes, emittedEventCount: this.replayIndex.length,
      diagnosticCount: this.totalDiagnostics, errorDiagnosticCount: this.errorDiagnostics,
      finalStateDigest: this.currentStateDigest, cues, replayIndex: [...this.replayIndex],
    };
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      nextEventSeq: this.nextEventSeq, rollingHash: this.rollingHash,
      activeSegment: this.activeSegment ? { ...this.activeSegment } : null,
      lastTurnInSegment: this.lastTurnInSegment,
      openCue: this.openCue ? structuredClone(this.openCue) : null,
      openRedactions: structuredClone(this.openRedactions), openStampCount: this.openStampCount,
      cueOrder: [...this.cueOrder],
      cueLedgerEntries: Array.from(this.cueLedger.entries()).map(([k, v]) => [k, structuredClone(v)]),
      knownTickets: Array.from(this.knownTicketToCue.entries()),
      replayIndex: structuredClone(this.replayIndex),
      totalDiagnostics: this.totalDiagnostics, errorDiagnostics: this.errorDiagnostics,
    };
  }

  public restoreSnapshot(raw: Record<string, unknown>): void {
    this.nextEventSeq = Number(raw.nextEventSeq ?? 1);
    this.rollingHash = Number(raw.rollingHash ?? FNV_OFFSET_BASIS) >>> 0;
    this.activeSegment = raw.activeSegment ? structuredClone(raw.activeSegment as SegmentMarkerRecord) : null;
    this.lastTurnInSegment = Number(raw.lastTurnInSegment ?? 0);
    this.openCue = raw.openCue ? structuredClone(raw.openCue as ActiveCueFrame) : null;
    this.openRedactions = structuredClone((raw.openRedactions as ActiveRedactionFrame[]) ?? []);
    this.openStampCount = Number(raw.openStampCount ?? 0);
    this.cueOrder = [...((raw.cueOrder as string[]) ?? [])];
    this.cueLedger = new Map(((raw.cueLedgerEntries as Array<[string, MutableCueLedger]>) ?? []).map(([k, v]) => [k, structuredClone(v)]));
    this.knownTicketToCue = new Map((raw.knownTickets as Array<[string, string | undefined]>) ?? []);
    this.replayIndex = structuredClone((raw.replayIndex as ReplayIndexEntry[]) ?? []);
    this.totalDiagnostics = Number(raw.totalDiagnostics ?? 0);
    this.errorDiagnostics = Number(raw.errorDiagnostics ?? 0);
  }

  private closeCurrentCue(startByteOffset: number, endByteOffset: number, events: StageCueEvent[]): void {
    if (!this.openCue) return;
    const frame = this.openCue;
    this.openCue = null;
    const ledger = this.cueLedger.get(frame.header.cueId);
    const attachedTicketIds = ledger ? [...ledger.ticketIds] : [];
    if (ledger) ledger.closed = true;
    events.push(this.emitEvent({ type: 'cue_closed', cueId: frame.header.cueId, publicCharCount: frame.publicCharCount, redactedSpanCount: frame.redactedSpanCount, attachedTicketIds }, startByteOffset, endByteOffset, frame.header.cueId));
  }

  private emitEvent(payload: StreamEventPayload, startByteOffset: number, endByteOffset: number, cueId: string | undefined): StageCueEvent {
    const eventSeq = this.nextEventSeq;
    this.nextEventSeq += 1;
    this.rollingHash = updateFnv1a(this.rollingHash, JSON.stringify({ eventSeq, startByteOffset, endByteOffset, payload }));
    const stateDigest = this.currentStateDigest;
    this.replayIndex.push({ eventSeq, eventType: payload.type, ...(cueId ? { cueId } : {}), startByteOffset, endByteOffset, stateDigest });
    return { eventSeq, startByteOffset, endByteOffset, payload, stateDigest };
  }

  private diag(code: StreamDiagnostic['code'], severity: StreamDiagnostic['severity'], startByteOffset: number, endByteOffset: number, message: string, contextCueId?: string): StreamDiagnostic {
    return { code, severity, layer: 'timeline', startByteOffset, endByteOffset, message, ...(contextCueId ? { contextCueId } : {}) };
  }
}
