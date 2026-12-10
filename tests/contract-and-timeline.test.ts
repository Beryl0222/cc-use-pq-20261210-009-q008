// 多版本协议归一化、公开/私下转介隔离不变量与时间线作用域状态机测试

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { StageCueStreamProcessor } from '../src/pipeline/stream-processor';

describe('ContractNormalizer 与 TimelineSessionEngine 跨职责业务约束', () => {
  it('将 v1 与 v2 场控标签及工具事件归一化为统一记录并正确维护脱敏掩码与账本关联', () => {
    const input = [
      '<segment id="seg-1" title="民生政策答疑" topic="medical" phase="qa"/>',
      '<cue cue_id="c-v1" schema="v1" actor="anchor" dept="front_desk" scope="public" seq="1" ts="19:05:00">',
      '请先确认参保地，您的登记号 <redact kind="id_no" mask="[证件号已遮蔽]">00000019900101000X</redact> 已转后台核实。',
      '<tool_event name="handoff_ticket" schema="v1" id="e-1">{"ticket_no":"T-100","target_dept":"medicare_office","question_digest":"异地备案状态核实","reply_within_hours":24,"channel":"private_msg","need_materials":true}</tool_event>',
      '<tool_event name="followup_plan" schema="v2" id="e-2">{"planId":"P-100","ticketId":"T-100","checklist":["核验备案回执","私信反馈结果"],"deadlineHours":24,"ownerDept":"followup_team"}</tool_event>',
      '</cue>',
      '<stamp cue_ref="c-v1" ticket_ref="T-100" version="v1" reviewer="auditor" check_result="pass" ts="19:06:30"/>',
    ].join('\n');

    const run = StageCueStreamProcessor.runChunks([Buffer.from(input, 'utf8')]);
    assert.equal(run.diagnostics.length, 0);

    const narrativeEvents = run.events.filter((e) => e.payload.type === 'narrative_text');
    assert.ok(narrativeEvents.length >= 2);
    const combinedPublicText = narrativeEvents
      .map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : ''))
      .join('');
    assert.ok(combinedPublicText.includes('[证件号已遮蔽]'));
    assert.ok(!combinedPublicText.includes('00000019900101000X'));

    assert.equal(run.summary.cues.length, 1);
    const cueSummary = run.summary.cues[0]!;
    assert.equal(cueSummary.cueId, 'c-v1');
    assert.equal(cueSummary.speakerRole, 'host');
    assert.equal(cueSummary.mode, 'public_general');
    assert.equal(cueSummary.closed, true);
    assert.equal(cueSummary.redactedSpanCount, 1);
    assert.deepEqual(cueSummary.ticketIds, ['T-100']);
    assert.deepEqual(cueSummary.followupPlanIds, ['P-100']);
    assert.equal(cueSummary.latestVerdict, 'approved');
  });

  it('支持嵌套双层 <redact> 栈式掩码覆盖、自闭合空轮次及非自闭合 <stamp></stamp> 成对闭合', () => {
    const input = [
      '<cue id="c-empty" role="moderator" dept="front_desk" mode="public_general" turn="1" ts="19:00:00"/>',
      '<cue id="c-nest" role="specialist" dept="social_sec" mode="private_referral" turn="2" ts="19:01:00">',
      '外层正常说明<redact kind="address" mask="[地址掩码]">某街道<redact kind="phone" mask="[内层电话]">000-7777</redact>某门牌</redact>尾部说明',
      '<redact kind="custom" mask="[空脱敏]"/>',
      '</cue>',
      '<stamp cue="c-nest" reviewer="lead_auditor" verdict="needs_followup" ts="19:02:00"></stamp>',
    ].join('\n');

    const run = StageCueStreamProcessor.runChunks([Buffer.from(input, 'utf8')]);
    assert.equal(run.diagnostics.length, 0);
    assert.equal(run.summary.cues.length, 2);

    const emptyCue = run.summary.cues[0]!;
    assert.equal(emptyCue.cueId, 'c-empty');
    assert.equal(emptyCue.closed, true);
    assert.equal(emptyCue.publicCharCount, 0);

    const nestedCue = run.summary.cues[1]!;
    assert.equal(nestedCue.cueId, 'c-nest');
    assert.equal(nestedCue.redactedSpanCount, 2);
    assert.equal(nestedCue.latestVerdict, 'needs_followup');

    const maskedTexts = run.events
      .filter((e) => e.payload.type === 'narrative_text' && e.payload.cueId === 'c-nest')
      .map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : ''));
    assert.deepEqual(maskedTexts, [
      '\n',
      '外层正常说明',
      '[地址掩码]',
      '[内层电话]',
      '[地址掩码]',
      '尾部说明\n',
      '\n',
    ]);
  });

  it('在 private_referral 模式下允许携带核实字段，但在 public_general 模式下严格阻断个案泄露', () => {
    const privateOkStream = [
      '<cue id="c-priv" role="specialist" dept="medicare_desk" mode="private_referral" turn="1" ts="19:08:00">',
      '<tool_event name="policy_card" schema="v2">{"cardId":"C-PRIV-1","topic":"私信一对一复核","generalRule":"后台专席核实口径","applicableGroups":["个案回访"],"effectivePeriod":"2026-12","privateCaseToken":"CASE-TOKEN-01"}</tool_event>',
      '</cue>',
    ].join('\n');

    const privRun = StageCueStreamProcessor.runChunks([Buffer.from(privateOkStream, 'utf8')]);
    assert.equal(privRun.diagnostics.length, 0);
    assert.deepEqual(privRun.summary.cues[0]!.policyCardIds, ['C-PRIV-1']);

    const leakStream = [
      '<cue id="c-pub" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:10:00">',
      '<tool_event name="policy_card" schema="v2">{"cardId":"C-1","topic":"社保","generalRule":"通用说明","applicableGroups":["居民"],"effectivePeriod":"2026","residentPhone":"00011112222"}</tool_event>',
      '<tool_event name="handoff_ticket" schema="v2">{"ticketId":"T-2","targetDepartment":"tax_office","issueSummary":"个案补缴测算","slaHours":12,"contactChannel":"public_screen","requiresMaterialCheck":false}</tool_event>',
      '<tool_event name="handoff_ticket" schema="v2">{"ticketId":"T-3","targetDepartment":"front_desk","issueSummary":"错误转回前台","slaHours":12,"contactChannel":"private_inbox","requiresMaterialCheck":false}</tool_event>',
      '</cue>',
    ].join('\n');

    const run = StageCueStreamProcessor.runChunks([Buffer.from(leakStream, 'utf8')]);
    const codes = run.diagnostics.map((d) => d.code);
    assert.equal(codes.filter((c) => c === 'CONTRACT_PUBLIC_REFERRAL_LEAK').length, 2);
    assert.ok(codes.includes('CONTRACT_INVALID_TOOL_PAYLOAD'));

    const emittedTools = run.events.filter((e) => e.payload.type === 'tool_data');
    assert.equal(emittedTools.length, 0);
  });

  it('校验未知标签、非法 schema 版本、非法时限区间与非对象 JSON 根载荷', () => {
    const invalidContracts = [
      '<unknown_widget foo="bar"/>',
      '<cue id="c-bad-schema" schema="v9" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00"></cue>',
      '<cue id="c-ok" schema="v2" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">',
      '<tool_event name="policy_card" schema="v2">["数组根值不符合对象契约"]</tool_event>',
      '<tool_event name="handoff_ticket" schema="v2">{"ticketId":"T-9","targetDepartment":"hr_desk","issueSummary":"超时限配置","slaHours":999,"contactChannel":"private_inbox"}</tool_event>',
      '<tool_event name="followup_plan" schema="v2">{"planId":"P-9","ticketId":"T-9","checklist":[],"deadlineHours":24,"ownerDept":"hr_desk"}</tool_event>',
      '</cue>',
      '</stamp>',
    ].join('\n');

    const run = StageCueStreamProcessor.runChunks([Buffer.from(invalidContracts, 'utf8')]);
    const byCode = new Map<string, number>();
    for (const d of run.diagnostics) {
      byCode.set(d.code, (byCode.get(d.code) ?? 0) + 1);
    }

    assert.equal(byCode.get('CONTRACT_UNKNOWN_TAG'), 1);
    assert.equal(byCode.get('CONTRACT_INVALID_ATTRIBUTE'), 1);
    assert.equal(byCode.get('CONTRACT_INVALID_TOOL_PAYLOAD'), 3);
    assert.equal(byCode.get('TIMELINE_UNMATCHED_CLOSE'), 2);
  });

  it('检测嵌套未闭合 <cue>、轮次逆序、孤立闭合标签、未知关联引用与 EOF 未闭合作用域', () => {
    const anomalousStream = [
      '</redact>',
      '<cue id="c-2" role="host" dept="front_desk" mode="public_general" turn="5" ts="19:20:00">',
      '第一轮未闭合直接进入下一轮',
      '<cue id="c-3" role="specialist" dept="hr_desk" mode="private_referral" turn="3" ts="19:21:00">',
      '<tool_event name="followup_plan" schema="v2">{"planId":"P-ORPHAN","ticketId":"T-MISSING","checklist":["回访"],"deadlineHours":12,"ownerDept":"hr_desk"}</tool_event>',
      '<stamp cue="c-nonexistent" reviewer="lead" verdict="approved" ts="19:22:00"/>',
      '<redact kind="phone" mask="***">000-1234',
    ].join('\n');

    const run = StageCueStreamProcessor.runChunks([Buffer.from(anomalousStream, 'utf8')]);
    const codes = new Set(run.diagnostics.map((d) => d.code));

    assert.ok(codes.has('TIMELINE_UNMATCHED_CLOSE'));
    assert.ok(codes.has('TIMELINE_NESTED_CUE'));
    assert.ok(codes.has('TIMELINE_TURN_OUT_OF_ORDER'));
    assert.ok(codes.has('TIMELINE_UNKNOWN_TICKET_REF'));
    assert.ok(codes.has('TIMELINE_UNKNOWN_CUE_STAMP'));
    assert.ok(codes.has('TIMELINE_UNCLOSED_SCOPE_AT_EOF'));

    assert.equal(run.summary.cues.length, 2);
    assert.ok(run.summary.cues.every((c) => c.closed));
    assert.equal(run.summary.replayIndex.length, run.events.length);
  });
});
