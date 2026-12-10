// 多版本（v1 / v2）场控标签与工具事件载荷归一化及业务边界契约校验器
// 负责字段映射、必填不变量检查以及公开普适答疑与私下转介之间的隔离校验

import { RawLexerToken } from '../lexer/hybrid-tag-lexer';
import {
  CueOpenRecord, CueVisibilityMode, FollowupPlanPayload, HandoffTicketPayload,
  JsonValue, NormalizedToolPayload, PolicyCardPayload, RedactionKind,
  RedactionOpenRecord, ReviewStampRecord, SchemaVersion, SegmentMarkerRecord,
  SegmentPhase, SpeakerRole, StampVerdict, StreamDiagnostic,
} from '../types/stream-types';

export type NormalizedDomainToken =
  | { readonly kind: 'narrative'; readonly text: string; readonly isVerbatimRaw: boolean; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'segment'; readonly record: SegmentMarkerRecord; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'cue_open'; readonly record: CueOpenRecord; readonly selfClosing: boolean; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'cue_close'; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'redact_open'; readonly record: RedactionOpenRecord; readonly selfClosing: boolean; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'redact_close'; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'stamp_open'; readonly record: ReviewStampRecord; readonly selfClosing: boolean; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'stamp_close'; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'tool_payload'; readonly payload: NormalizedToolPayload; readonly startByteOffset: number; readonly endByteOffset: number }
  | { readonly kind: 'sync'; readonly discardedByteLength: number; readonly reason: 'explicit_barrier' | 'fault_recovery'; readonly startByteOffset: number; readonly endByteOffset: number };

export interface NormalizationOutcome {
  readonly domainTokens: readonly NormalizedDomainToken[];
  readonly diagnostics: readonly StreamDiagnostic[];
}

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$/;
const TIME_PATTERN = /^(?:\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?|\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z?)$/;
const VALID_PHASES = new Set<SegmentPhase>(['warmup', 'qa', 'wrapup']);
const VALID_REDACT_KINDS = new Set<RedactionKind>(['phone', 'id_no', 'address', 'case_ref', 'custom']);

export class ContractNormalizer {
  public normalize(token: RawLexerToken, activeCueMode?: CueVisibilityMode, activeCueId?: string): NormalizationOutcome {
    if (token.kind === 'text') {
      return { domainTokens: [{ kind: 'narrative', text: token.text, isVerbatimRaw: token.isVerbatimRaw, startByteOffset: token.startByteOffset, endByteOffset: token.endByteOffset }], diagnostics: [] };
    }
    if (token.kind === 'sync_marker') {
      return { domainTokens: [{ kind: 'sync', discardedByteLength: token.discardedByteLength, reason: token.reason, startByteOffset: token.startByteOffset, endByteOffset: token.endByteOffset }], diagnostics: [] };
    }
    if (token.kind === 'close_tag') return this.normalizeCloseTag(token, activeCueId);
    if (token.kind === 'open_tag') return this.normalizeOpenTag(token, activeCueId);
    return this.normalizeToolEvent(token, activeCueMode, activeCueId);
  }

  private normalizeCloseTag(token: Extract<RawLexerToken, { kind: 'close_tag' }>, activeCueId?: string): NormalizationOutcome {
    if (token.tagName === 'cue') return { domainTokens: [{ kind: 'cue_close', startByteOffset: token.startByteOffset, endByteOffset: token.endByteOffset }], diagnostics: [] };
    if (token.tagName === 'redact') return { domainTokens: [{ kind: 'redact_close', startByteOffset: token.startByteOffset, endByteOffset: token.endByteOffset }], diagnostics: [] };
    if (token.tagName === 'stamp') return { domainTokens: [{ kind: 'stamp_close', startByteOffset: token.startByteOffset, endByteOffset: token.endByteOffset }], diagnostics: [] };
    return { domainTokens: [], diagnostics: [this.diag('CONTRACT_UNKNOWN_TAG', 'error', token.startByteOffset, token.endByteOffset, `未知闭合标签 "</${token.tagName}>"`, activeCueId)] };
  }

  private normalizeOpenTag(token: Extract<RawLexerToken, { kind: 'open_tag' }>, activeCueId?: string): NormalizationOutcome {
    const { tagName, attributes, selfClosing, startByteOffset, endByteOffset } = token;

    if (tagName === 'segment') {
      const segmentId = attributes.id ?? attributes.seg_id ?? '';
      const title = (attributes.title ?? '').trim();
      const topic = (attributes.topic ?? 'general').trim();
      const rawPhase = (attributes.phase ?? 'qa') as SegmentPhase;
      if (!ID_PATTERN.test(segmentId) || !title || !VALID_PHASES.has(rawPhase)) {
        return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_ATTRIBUTE', 'error', startByteOffset, endByteOffset, '<segment> 缺少有效 id、title 或合法 phase', activeCueId)] };
      }
      return { domainTokens: [{ kind: 'segment', record: { segmentId, title, topic, phase: rawPhase }, startByteOffset, endByteOffset }], diagnostics: [] };
    }

    if (tagName === 'cue') {
      const schemaResult = this.resolveSchema(attributes.schema, Boolean(attributes.cue_id || attributes.actor || attributes.scope || attributes.seq));
      if (!schemaResult) {
        return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_ATTRIBUTE', 'error', startByteOffset, endByteOffset, `<cue> schema 版本不受支持："${attributes.schema}"`, activeCueId)] };
      }
      const cueId = attributes.id ?? attributes.cue_id ?? '';
      const role = this.mapSpeakerRole(attributes.role ?? attributes.actor ?? 'host');
      const mode = this.mapVisibilityMode(attributes.mode ?? attributes.scope ?? 'public_general');
      const department = (attributes.dept ?? attributes.department ?? 'front_desk').trim();
      const turnRaw = attributes.turn ?? attributes.seq ?? '';
      const turnIndex = /^\d+$/.test(turnRaw) ? Number.parseInt(turnRaw, 10) : -1;
      const timestamp = (attributes.ts ?? attributes.timestamp ?? '').trim();

      if (!ID_PATTERN.test(cueId) || !role || !mode || !department || turnIndex <= 0 || !TIME_PATTERN.test(timestamp)) {
        return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_ATTRIBUTE', 'error', startByteOffset, endByteOffset, `<cue> 属性契约校验失败（id="${cueId}", turn="${turnRaw}"）`, activeCueId)] };
      }
      const record: CueOpenRecord = { cueId, schemaVersion: schemaResult, speakerRole: role, department, mode, turnIndex, timestamp };
      return { domainTokens: [{ kind: 'cue_open', record, selfClosing, startByteOffset, endByteOffset }], diagnostics: [] };
    }

    if (tagName === 'redact') {
      const kind = (attributes.kind ?? attributes.type ?? 'custom') as RedactionKind;
      const mask = attributes.mask ?? '[已脱敏]';
      const reason = (attributes.reason ?? 'privacy_boundary').trim();
      if (!VALID_REDACT_KINDS.has(kind) || mask.length === 0 || mask.length > 32) {
        return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_ATTRIBUTE', 'error', startByteOffset, endByteOffset, `<redact> 属性非法（kind="${kind}"）`, activeCueId)] };
      }
      return { domainTokens: [{ kind: 'redact_open', record: { kind, mask, reason }, selfClosing, startByteOffset, endByteOffset }], diagnostics: [] };
    }

    if (tagName === 'stamp') {
      const schemaVersion = this.resolveSchema(attributes.schema ?? attributes.version, Boolean(attributes.cue_ref || attributes.check_result));
      const targetCueId = attributes.cue ?? attributes.cue_ref ?? activeCueId ?? '';
      const targetTicketId = attributes.ticket ?? attributes.ticket_ref;
      const reviewerRole = (attributes.reviewer ?? 'duty_auditor').trim();
      const verdict = this.mapVerdict(attributes.verdict ?? attributes.check_result ?? '');
      const timestamp = (attributes.ts ?? '').trim();
      const note = attributes.note?.trim();

      if (!schemaVersion || !ID_PATTERN.test(targetCueId) || !reviewerRole || !verdict || !TIME_PATTERN.test(timestamp)) {
        return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_ATTRIBUTE', 'error', startByteOffset, endByteOffset, `<stamp> 属性不满足审核时标契约（cue="${targetCueId}"）`, activeCueId)] };
      }
      const record: ReviewStampRecord = {
        schemaVersion, targetCueId, reviewerRole, verdict, timestamp,
        ...(targetTicketId ? { targetTicketId } : {}),
        ...(note ? { note } : {}),
      };
      return { domainTokens: [{ kind: 'stamp_open', record, selfClosing, startByteOffset, endByteOffset }], diagnostics: [] };
    }

    return { domainTokens: [], diagnostics: [this.diag('CONTRACT_UNKNOWN_TAG', 'error', startByteOffset, endByteOffset, `未知场控标签 "<${tagName}>"`, activeCueId)] };
  }

  private normalizeToolEvent(token: Extract<RawLexerToken, { kind: 'tool_event' }>, activeCueMode?: CueVisibilityMode, activeCueId?: string): NormalizationOutcome {
    const { attributes, jsonOk, jsonValue, startByteOffset, endByteOffset } = token;
    if (!jsonOk) return { domainTokens: [], diagnostics: [] };
    if (typeof jsonValue !== 'object' || jsonValue === null || Array.isArray(jsonValue)) {
      return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_TOOL_PAYLOAD', 'error', startByteOffset, endByteOffset, '<tool_event> JSON 根值必须是对象', activeCueId)] };
    }

    const obj = jsonValue as Readonly<Record<string, JsonValue>>;
    const toolName = attributes.name ?? attributes.kind ?? '';
    const isLegacyPayload = Boolean('card_code' in obj || 'ticket_no' in obj || 'ref_ticket' in obj);
    const schemaVersion = this.resolveSchema(attributes.schema, isLegacyPayload);
    if (!schemaVersion) {
      return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_ATTRIBUTE', 'error', startByteOffset, endByteOffset, `<tool_event> schema 属性非法："${attributes.schema}"`, activeCueId)] };
    }

    const eventId = attributes.id ?? attributes.event_id ?? `${toolName || 'evt'}-${startByteOffset}`;
    const cueId = attributes.cue ?? attributes.cue_id ?? activeCueId;

    if (toolName === 'policy_card') return this.normalizePolicyCard(obj, schemaVersion, eventId, cueId, activeCueMode, startByteOffset, endByteOffset);
    if (toolName === 'handoff_ticket') return this.normalizeHandoffTicket(obj, schemaVersion, eventId, cueId, activeCueMode, startByteOffset, endByteOffset);
    if (toolName === 'followup_plan') return this.normalizeFollowupPlan(obj, schemaVersion, eventId, cueId, startByteOffset, endByteOffset);

    return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_TOOL_PAYLOAD', 'error', startByteOffset, endByteOffset, `不支持的工具事件类型 name="${toolName}"`, activeCueId)] };
  }

  private normalizePolicyCard(obj: Readonly<Record<string, JsonValue>>, schemaVersion: SchemaVersion, eventId: string, cueId: string | undefined, activeCueMode: CueVisibilityMode | undefined, startByte: number, endByte: number): NormalizationOutcome {
    if (activeCueMode !== 'private_referral' && ('residentPhone' in obj || 'resident_phone' in obj || 'privateCaseToken' in obj || 'private_case_token' in obj)) {
      return { domainTokens: [], diagnostics: [this.diag('CONTRACT_PUBLIC_REFERRAL_LEAK', 'error', startByte, endByte, '公开口径 policy_card 不得夹带个人私密联系或个案令牌字段', cueId)] };
    }
    const cardId = this.asString(obj.cardId ?? obj.card_code);
    const topic = this.asString(obj.topic);
    const generalRule = this.asString(obj.generalRule ?? obj.summary);
    const groups = this.asStringArray(obj.applicableGroups ?? obj.applicable_groups);
    const effectivePeriod = this.asString(obj.effectivePeriod ?? obj.effective_from);
    const cautionNote = this.asOptionalString(obj.cautionNote ?? obj.caution_note);

    if (!ID_PATTERN.test(cardId) || !topic || !generalRule || !groups || groups.length === 0 || !effectivePeriod) {
      return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_TOOL_PAYLOAD', 'error', startByte, endByte, 'policy_card 缺少必填口径编号、适用群体列表或生效周期', cueId)] };
    }
    const payload: PolicyCardPayload = {
      kind: 'policy_card', schemaVersion, eventId, cardId, topic, generalRule, applicableGroups: groups, effectivePeriod,
      ...(cueId ? { cueId } : {}),
      ...(cautionNote ? { cautionNote } : {}),
    };
    return { domainTokens: [{ kind: 'tool_payload', payload, startByteOffset: startByte, endByteOffset: endByte }], diagnostics: [] };
  }

  private normalizeHandoffTicket(obj: Readonly<Record<string, JsonValue>>, schemaVersion: SchemaVersion, eventId: string, cueId: string | undefined, activeCueMode: CueVisibilityMode | undefined, startByte: number, endByte: number): NormalizationOutcome {
    const ticketId = this.asString(obj.ticketId ?? obj.ticket_no);
    const targetDepartment = this.asString(obj.targetDepartment ?? obj.target_dept);
    const issueSummary = this.asString(obj.issueSummary ?? obj.question_digest);
    const slaRaw = obj.slaHours ?? obj.reply_within_hours;
    const slaHours = typeof slaRaw === 'number' && Number.isInteger(slaRaw) ? slaRaw : -1;
    const rawChannel = this.asString(obj.contactChannel ?? obj.channel ?? 'private_inbox');
    const contactChannel = rawChannel === 'private_msg' || rawChannel === 'private_inbox' ? 'private_inbox'
      : rawChannel === 'callback_window' || rawChannel === 'phone_callback' ? 'callback_window'
        : rawChannel === 'public_screen' ? 'public_screen' : null;
    const requiresMaterialCheck = typeof obj.requiresMaterialCheck === 'boolean' ? obj.requiresMaterialCheck : Boolean(obj.need_materials ?? false);

    if (!ID_PATTERN.test(ticketId) || !targetDepartment || targetDepartment === 'front_desk' || !issueSummary || slaHours < 1 || slaHours > 72 || !contactChannel) {
      return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_TOOL_PAYLOAD', 'error', startByte, endByte, `handoff_ticket 字段校验失败（ticketId="${ticketId}", dept="${targetDepartment}"）`, cueId)] };
    }
    if (activeCueMode === 'public_general' && contactChannel === 'public_screen') {
      return { domainTokens: [], diagnostics: [this.diag('CONTRACT_PUBLIC_REFERRAL_LEAK', 'error', startByte, endByte, '公开答疑轮次生成的个案转介单禁止投放到公屏通道', cueId)] };
    }
    const payload: HandoffTicketPayload = {
      kind: 'handoff_ticket', schemaVersion, eventId, ticketId, targetDepartment, issueSummary, slaHours, contactChannel, requiresMaterialCheck,
      ...(cueId ? { cueId } : {}),
    };
    return { domainTokens: [{ kind: 'tool_payload', payload, startByteOffset: startByte, endByteOffset: endByte }], diagnostics: [] };
  }

  private normalizeFollowupPlan(obj: Readonly<Record<string, JsonValue>>, schemaVersion: SchemaVersion, eventId: string, cueId: string | undefined, startByte: number, endByte: number): NormalizationOutcome {
    const planId = this.asString(obj.planId ?? obj.plan_id);
    const ticketId = this.asString(obj.ticketId ?? obj.ref_ticket);
    const checklist = this.asStringArray(obj.checklist ?? obj.steps);
    const rawHours = obj.deadlineHours ?? obj.window_hours;
    const deadlineHours = typeof rawHours === 'number' && Number.isInteger(rawHours) ? rawHours : -1;
    const ownerDepartment = this.asString(obj.ownerDept ?? obj.owner_dept ?? 'followup_desk');

    if (!ID_PATTERN.test(planId) || !ID_PATTERN.test(ticketId) || !checklist || checklist.length === 0 || checklist.length > 10 || deadlineHours < 1 || deadlineHours > 168) {
      return { domainTokens: [], diagnostics: [this.diag('CONTRACT_INVALID_TOOL_PAYLOAD', 'error', startByte, endByte, `followup_plan 字段不符合契约（planId="${planId}"）`, cueId)] };
    }
    const payload: FollowupPlanPayload = {
      kind: 'followup_plan', schemaVersion, eventId, planId, ticketId, checklist, deadlineHours, ownerDepartment,
      ...(cueId ? { cueId } : {}),
    };
    return { domainTokens: [{ kind: 'tool_payload', payload, startByteOffset: startByte, endByteOffset: endByte }], diagnostics: [] };
  }

  private resolveSchema(rawSchema: string | undefined, legacyHint: boolean): SchemaVersion | null {
    if (!rawSchema) return legacyHint ? 'v1' : 'v2';
    if (rawSchema === 'v1' || rawSchema === '1' || rawSchema === '1.0') return 'v1';
    if (rawSchema === 'v2' || rawSchema === '2' || rawSchema === '2.0') return 'v2';
    return null;
  }

  private mapSpeakerRole(raw: string): SpeakerRole | null {
    if (raw === 'host' || raw === 'anchor') return 'host';
    if (raw === 'specialist' || raw === 'dept_guest') return 'specialist';
    return raw === 'moderator' ? 'moderator' : null;
  }

  private mapVisibilityMode(raw: string): CueVisibilityMode | null {
    if (raw === 'public_general' || raw === 'public') return 'public_general';
    return raw === 'private_referral' || raw === 'private' ? 'private_referral' : null;
  }

  private mapVerdict(raw: string): StampVerdict | null {
    if (raw === 'approved' || raw === 'pass') return 'approved';
    if (raw === 'needs_followup' || raw === 'followup') return 'needs_followup';
    return raw === 'rehearsal_revision' || raw === 'rehearsal_note' || raw === 'revise' ? 'rehearsal_revision' : null;
  }

  private asString(val: JsonValue | undefined): string { return typeof val === 'string' ? val.trim() : ''; }
  private asOptionalString(val: JsonValue | undefined): string | undefined { const s = this.asString(val); return s.length > 0 ? s : undefined; }

  private asStringArray(val: JsonValue | undefined): readonly string[] | null {
    if (!Array.isArray(val)) return null;
    const out: string[] = [];
    for (const item of val) {
      if (typeof item !== 'string' || item.trim().length === 0) return null;
      out.push(item.trim());
    }
    return out;
  }

  private diag(code: StreamDiagnostic['code'], severity: StreamDiagnostic['severity'], startByteOffset: number, endByteOffset: number, message: string, contextCueId?: string): StreamDiagnostic {
    return { code, severity, layer: 'contract', startByteOffset, endByteOffset, message, ...(contextCueId ? { contextCueId } : {}) };
  }
}
