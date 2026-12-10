// 全链路多切分调度等价性、任意字节偏移快照恢复、回放偏移精确度、防篡改与终端程序集成测试

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, it } from 'node:test';
import { CheckpointIntegrityError } from '../src/checkpoint/snapshot-store';
import { executeCli } from '../src/cli/stagecue-cli';
import { StageCueStreamProcessor } from '../src/pipeline/stream-processor';
import {
  buildChunkSchedule,
  runWithCheckpoints,
  SplitEquivalenceVerifier,
} from '../src/verifier/split-verifier';

const REHEARSAL_FIXTURE = resolve(__dirname, '../../fixtures/rehearsal-session.scstream');
const FAULT_FIXTURE = resolve(__dirname, '../../fixtures/fault-recovery.scstream');

describe('SplitEquivalenceVerifier 跨切分不变量与峰值缓冲验证', () => {
  it('在彩排主样本上验证整块、逐字节、半标签、多字节字符、突发分块及断点续解输出完全等价', () => {
    const raw = readFileSync(REHEARSAL_FIXTURE);
    const verifier = new SplitEquivalenceVerifier();
    const report = verifier.verifyAllSchedules(raw, { maxPendingBytes: 4096 });

    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    assert.equal(report.baselineDiagnosticCount, 0);
    assert.ok(report.baselineEventCount >= 12);
    assert.ok(report.baselinePeakPendingBytes > 0 && report.baselinePeakPendingBytes <= 4096);

    for (const schedule of report.schedules) {
      assert.equal(schedule.eventsEquivalent, true, `${schedule.schedule} 事件序列不等价`);
      assert.equal(schedule.diagnosticsEquivalent, true, `${schedule.schedule} 诊断序列不等价`);
      assert.equal(schedule.summaryEquivalent, true, `${schedule.schedule} 会话摘要不等价`);
      assert.equal(schedule.withinPendingBudget, true, `${schedule.schedule} 超出缓冲预算`);
      assert.equal(schedule.peakPendingBytes, report.baselinePeakPendingBytes);
    }
  });

  it('核对回放偏移索引的每一条物理字节区间均能准确切片回原始字节流对应标签或文本边界', () => {
    const raw = readFileSync(REHEARSAL_FIXTURE);
    const run = StageCueStreamProcessor.runChunks([raw]);

    assert.equal(run.summary.replayIndex.length, run.events.length);
    let prevStart = 0;
    for (let i = 0; i < run.summary.replayIndex.length; i += 1) {
      const entry = run.summary.replayIndex[i]!;
      const ev = run.events[i]!;
      assert.equal(entry.eventSeq, i + 1);
      assert.equal(entry.stateDigest, ev.stateDigest);
      assert.ok(entry.startByteOffset >= prevStart, '事件起始物理偏移必须单调不减');
      assert.ok(entry.endByteOffset >= entry.startByteOffset);
      assert.ok(entry.endByteOffset <= raw.length);
      prevStart = entry.startByteOffset;

      const rawSlice = raw.subarray(entry.startByteOffset, entry.endByteOffset).toString('utf8');
      if (entry.eventType === 'cue_opened') {
        assert.ok(rawSlice.startsWith('<cue ') && rawSlice.endsWith('>'));
      } else if (entry.eventType === 'cue_closed') {
        assert.equal(rawSlice, '</cue>');
      } else if (entry.eventType === 'tool_data') {
        assert.ok(rawSlice.startsWith('<tool_event ') && rawSlice.endsWith('</tool_event>'));
      } else if (entry.eventType === 'sync_resumed') {
        assert.equal(rawSlice, '@@CUE-SYNC@@\n');
      }
    }
  });

  it('区分行首显式 @@CUE-SYNC@@ 屏障与行首形似前缀 "@@CUE-NOTE" 的普通正文并在多随机种子突发切分下等价', () => {
    const trickySyncStream = Buffer.from(
      [
        '<cue id="c-at" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">',
        '@@CUE-NOTE: 这是一条以双 @ 开头的普通场控提示，不能误判为同步屏障',
        '@@CUE-SYNC@@',
        '屏障之后的第二段主持人口播 &lt;正常保留&gt; &#20415;&#x6C11;',
        '</cue>',
      ].join('\n'),
      'utf8',
    );

    const wholeRun = StageCueStreamProcessor.runChunks([trickySyncStream]);
    assert.equal(wholeRun.diagnostics.length, 0);

    const syncEvents = wholeRun.events.filter((e) => e.payload.type === 'sync_resumed');
    assert.equal(syncEvents.length, 1);

    const texts = wholeRun.events
      .filter((e) => e.payload.type === 'narrative_text')
      .map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : ''))
      .join('');
    assert.ok(texts.includes('@@CUE-NOTE: 这是一条以双 @ 开头的普通场控提示'));
    assert.ok(texts.includes('<正常保留> 便民'));

    for (const seed of [17, 99991, 20261210, 8675309]) {
      const burstChunks = buildChunkSchedule(trickySyncStream, 'burst-jitter', seed);
      const burstRun = StageCueStreamProcessor.runChunks(burstChunks);
      assert.deepEqual(burstRun.events, wholeRun.events, `种子 ${seed} 突发分块事件不一致`);
      assert.equal(burstRun.summary.finalStateDigest, wholeRun.summary.finalStateDigest);
    }
  });

  it('在含缓冲溢出与 @@CUE-SYNC@@ 恢复的故障样本上同样保持全部切分方式结果与字节偏移严格一致', () => {
    const raw = readFileSync(FAULT_FIXTURE);
    const verifier = new SplitEquivalenceVerifier();
    const report = verifier.verifyAllSchedules(raw, { maxPendingBytes: 420 });

    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    assert.ok(report.baselineDiagnosticCount >= 1);

    const baseline = StageCueStreamProcessor.runChunks([raw], { maxPendingBytes: 420 });
    assert.ok(baseline.diagnostics.some((d) => d.code === 'BUFFER_LIMIT_EXCEEDED'));
    assert.equal(baseline.summary.cues.length, 2);
    assert.equal(baseline.summary.cues[1]!.cueId, 'cue-f02');
    assert.deepEqual(baseline.summary.cues[1]!.ticketIds, ['TKT-FAULT-02']);
    assert.equal(baseline.summary.cues[1]!.latestVerdict, 'approved');
  });

  it('在包含多字节中文、转义 JSON 字符串与嵌套脱敏的流上遍历每一个字节偏移测试快照导出与续解', () => {
    const compactStream = Buffer.from(
      '<cue id="c-snap" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:30:00">' +
        '窗口提示：<redact kind="phone" mask="[脱敏]">000-9988</redact>&amp;答疑\n' +
        '<tool_event name="policy_card" schema="v2">{"cardId":"C-9","topic":"医保","generalRule":"含 </tool_event> 与 \\u4fbf\\u6c11","applicableGroups":["居民"],"effectivePeriod":"2026"}</tool_event>' +
        '</cue>',
      'utf8',
    );

    const baseline = StageCueStreamProcessor.runChunks([compactStream]);
    assert.equal(baseline.diagnostics.length, 0);

    for (let cut = 1; cut < compactStream.length; cut += 1) {
      const { run } = runWithCheckpoints(compactStream, [cut]);
      assert.equal(
        run.summary.finalStateDigest,
        baseline.summary.finalStateDigest,
        `字节切点 ${cut} 快照恢复摘要不一致`,
      );
      assert.deepEqual(run.events, baseline.events, `字节切点 ${cut} 事件不一致`);
    }
  });

  it('拒绝校验摘要被篡改、版本号不匹配、配置不兼容或格式损坏的快照并抛出 CheckpointIntegrityError', () => {
    const proc = new StageCueStreamProcessor({ maxPendingBytes: 1024, maxJsonDepth: 16 });
    proc.push(Buffer.from('<cue id="c-1" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">半截文本', 'utf8'));
    const validSnap = proc.exportCheckpoint();

    const tampered = JSON.parse(validSnap) as Record<string, unknown>;
    tampered.resumeByteOffset = Number(tampered.resumeByteOffset) + 1;
    assert.throws(
      () => StageCueStreamProcessor.fromCheckpoint(JSON.stringify(tampered)),
      (err: unknown) => err instanceof CheckpointIntegrityError && err.reasonCode === 'CHECKSUM_MISMATCH',
    );

    const wrongSchema = JSON.parse(validSnap) as Record<string, unknown>;
    wrongSchema.schemaVersion = 99;
    assert.throws(
      () => StageCueStreamProcessor.fromCheckpoint(JSON.stringify(wrongSchema)),
      (err: unknown) => err instanceof CheckpointIntegrityError && err.reasonCode === 'SCHEMA_MISMATCH',
    );

    assert.throws(
      () => StageCueStreamProcessor.fromCheckpoint(validSnap, { maxPendingBytes: 2048, maxJsonDepth: 16 }),
      (err: unknown) => err instanceof CheckpointIntegrityError && err.reasonCode === 'CONFIG_MISMATCH',
    );

    assert.throws(
      () => StageCueStreamProcessor.fromCheckpoint('{broken-json'),
      (err: unknown) => err instanceof CheckpointIntegrityError && err.reasonCode === 'INVALID_FORMAT',
    );
  });
});

describe('stagecue-cli 终端入口命令编排测试', () => {
  it('支持 verify-splits、parse 与 checkpoint-replay 三类命令并对错误参数及缺失文件返回非零退出码', () => {
    const logs: string[] = [];
    const errs: string[] = [];

    const codeVerify = executeCli(
      ['verify-splits', REHEARSAL_FIXTURE, '--max-pending', '4096'],
      (t) => logs.push(t),
      (t) => errs.push(t),
    );
    assert.equal(codeVerify, 0);
    assert.equal(errs.length, 0);
    const verifyReport = JSON.parse(logs[0]!) as { passed: boolean; schedules: unknown[] };
    assert.equal(verifyReport.passed, true);
    assert.equal(verifyReport.schedules.length, 6);

    logs.length = 0;
    const codeReplay = executeCli(
      ['checkpoint-replay', REHEARSAL_FIXTURE, '--split-at', '137'],
      (t) => logs.push(t),
      (t) => errs.push(t),
    );
    assert.equal(codeReplay, 0);
    const replayReport = JSON.parse(logs[0]!) as { passed: boolean; splitAtByte: number };
    assert.equal(replayReport.passed, true);
    assert.equal(replayReport.splitAtByte, 137);

    logs.length = 0;
    const codeParse = executeCli(
      ['parse', REHEARSAL_FIXTURE],
      (t) => logs.push(t),
      (t) => errs.push(t),
    );
    assert.equal(codeParse, 0);
    const parseOut = JSON.parse(logs[0]!) as { summary: { cues: unknown[] } };
    assert.equal(parseOut.summary.cues.length, 3);

    const codeMissing = executeCli(['parse', 'fixtures/does-not-exist.scstream'], () => {}, (t) => errs.push(t));
    assert.equal(codeMissing, 2);

    const codeBadArg = executeCli(['unknown-cmd', REHEARSAL_FIXTURE], () => {}, (t) => errs.push(t));
    assert.equal(codeBadArg, 2);
    assert.ok(errs.length >= 2);
  });
});
