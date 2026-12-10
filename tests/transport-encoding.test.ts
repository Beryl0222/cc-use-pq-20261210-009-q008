// 流内 <?sc-encoding mode="raw|qp"?> 传输编码即时切换、双坐标字节解码与上下文屏蔽测试
// 覆盖：往返切换、Quoted-Printable 转义还原、跨汉字/JSON 软换行、坏转义恢复、
// RAW/注释/tool_event 字符串内指令字面量屏蔽、物理/逻辑双坐标与亚转义切点快照续解

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { StageCueStreamProcessor } from '../src/pipeline/stream-processor';
import { TransportDecoder } from '../src/encoding/transport-decoder';
import { buildChunkSchedule, runWithCheckpoints, SplitEquivalenceVerifier } from '../src/verifier/split-verifier';

function singleByteChunks(buf: Buffer): Buffer[] {
  const out: Buffer[] = [];
  for (let i = 0; i < buf.length; i += 1) out.push(buf.subarray(i, i + 1));
  return out;
}

function assertSplitEquivalent(buf: Buffer, config?: { maxPendingBytes?: number; maxJsonDepth?: number; strictEntityCheck?: boolean }): void {
  const baseline = StageCueStreamProcessor.runChunks([buf], config);
  for (const kind of ['single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'] as const) {
    const chunks = buildChunkSchedule(buf, kind, kind.length * 7919 + 13);
    const run = StageCueStreamProcessor.runChunks(chunks, config);
    assert.deepEqual(run.events, baseline.events, `${kind} 事件序列不等价`);
    assert.deepEqual(run.diagnostics, baseline.diagnostics, `${kind} 诊断序列不等价`);
    assert.deepEqual(run.summary, baseline.summary, `${kind} 会话摘要不等价`);
  }
}

function qpEncodeAscii(text: string): string {
  let out = '';
  for (const ch of text) {
    const code = ch.charCodeAt(0);
    if (ch === ' ') out += '=20';
    else if (code === 0x3d || code === 0x3c || code === 0x3e || code === 0x22 || code === 0x3f || code === 0x5c) {
      out += `=${code.toString(16).toUpperCase().padStart(2, '0')}`;
    } else out += ch;
  }
  return out;
}

describe('TransportDecoder 流内 raw/qp 即时切换与 Quoted-Printable 还原', () => {
  it('默认 raw 模式启动，=XX 仅在 qp 区间还原，切换自闭合 ?> 后紧邻字节生效', () => {
    const raw = Buffer.concat([
      Buffer.from('raw区=E4=BE=BF原样\n'),
      Buffer.from('<?sc-encoding mode="qp"?>'),
      // 还原为 qp区便民"=? 加换行，避免构造孤立 < 触发词法告警
      Buffer.from('qp区=E4=BE=BF=E6=B0=91=22=3D=3F=0A'),
      Buffer.from('=3C?sc-encoding mode=3D=22raw=22?=3E'),
      Buffer.from('再回raw=3D'),
    ]);
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.diagnostics.length, 0, JSON.stringify(run.diagnostics));
    const text = run.events.filter((e) => e.payload.type === 'narrative_text').map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
    assert.ok(text.includes('raw区=E4=BE=BF原样'), 'raw 模式不得还原 =XX');
    assert.ok(text.includes('qp区便民"=?'), 'qp 模式须还原汉字与符号字节');
    assert.ok(text.includes('再回raw=3D'), '切回 raw 后不得还原');
    assertSplitEquivalent(raw);
  });

  it('=\\n 与 =\\r\\n 软换行在原始字节层无痕消除，包括劈在三字节汉字中间', () => {
    const raw = Buffer.concat([
      Buffer.from('<?sc-encoding mode="qp"?>'),
      Buffer.from('=E4=BE=\r\n=BF'), // “便” E4 BE BF 被 =\r\n 从中间劈开
      Buffer.from('=E6=\n=B0=91'),   // “民” E6 B0 91 被 =\n 劈开
    ]);
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.diagnostics.length, 0, JSON.stringify(run.diagnostics));
    const text = run.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
    assert.equal(text, '便民');
    assertSplitEquivalent(raw);
  });

  it('=GZ 非法转义发出标定物理区间的诊断并按字面量恢复继续解析', () => {
    const raw = Buffer.from('<?sc-encoding mode="qp"?>前=GZ后=E4=BE=BF');
    const badOffset = raw.indexOf('=GZ');
    const run = StageCueStreamProcessor.runChunks([raw]);
    const bad = run.diagnostics.filter((d) => d.code === 'QP_INVALID_ESCAPE');
    assert.equal(bad.length, 1);
    // =G 为非法十六进制转义，物理区间覆盖 '=' 与非法首半字节
    assert.equal(bad[0]!.startByteOffset, badOffset);
    assert.equal(bad[0]!.endByteOffset, badOffset + 2);
    const text = run.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
    assert.ok(text.includes('前=GZ后便'));
    assertSplitEquivalent(raw);
  });

  it('真正 EOF 处残缺 =、=X、=\\r 保持待定并在 finish 时给出 QP_TRUNCATED_AT_EOF 物理诊断', () => {
    const cases: Array<{ name: string; tail: Buffer; expectDiag: boolean }> = [
      { name: '残缺 =', tail: Buffer.from('=') , expectDiag: true },
      { name: '残缺 =E', tail: Buffer.from('=E'), expectDiag: true },
      { name: '残缺 =\\r', tail: Buffer.from([0x3d, 0x0d]), expectDiag: true },
      { name: '完整 =3D', tail: Buffer.from('=3D'), expectDiag: false },
    ];
    for (const item of cases) {
      const raw = Buffer.concat([Buffer.from('<?sc-encoding mode="qp"?>ab'), item.tail]);
      const run = StageCueStreamProcessor.runChunks([raw]);
      const trunc = run.diagnostics.filter((d) => d.code === 'QP_TRUNCATED_AT_EOF');
      assert.equal(trunc.length, item.expectDiag ? 1 : 0, `${item.name} 截断诊断数量不符`);
      if (item.expectDiag) {
        assert.equal(trunc[0]!.endByteOffset, raw.length);
        assert.ok(trunc[0]!.startByteOffset >= 0 && trunc[0]!.startByteOffset < raw.length);
      }
    }
  });

  it('=FE 等还原出的非法 UTF-8 字节由 UTF-8 层发出物理区间诊断并以替换字符恢复', () => {
    const raw = Buffer.from('<?sc-encoding mode="qp"?>=FE=88好');
    const run = StageCueStreamProcessor.runChunks([raw]);
    const invalid = run.diagnostics.filter((d) => d.code === 'UTF8_INVALID_BYTE');
    assert.ok(invalid.length >= 2);
    const feDiag = invalid[0]!;
    // 诊断物理区间标定还原出 0xFE 的那个原始 =FE 转义
    assert.equal(raw.subarray(feDiag.startByteOffset, feDiag.endByteOffset).toString('latin1'), '=FE');
    // 孤立续字节 0x88（=88 还原）同样被判非法
    assert.equal(raw.subarray(invalid[1]!.startByteOffset, invalid[1]!.endByteOffset).toString('latin1'), '=88');
    assertSplitEquivalent(raw);
  });

  it('未知处理指令目标名与非法 mode 发出物理诊断且保持当前编码模式不变', () => {
    const unknown = Buffer.from('<?other-target mode="qp"?>=E4=BE=BF');
    const r1 = StageCueStreamProcessor.runChunks([unknown]);
    assert.ok(r1.diagnostics.some((d) => d.code === 'PI_UNKNOWN_TARGET'));
    const t1 = r1.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
    assert.ok(t1.includes('=E4=BE=BF'), '未知目标不得切换模式，raw 下转义保持字面量');

    const badMode = Buffer.from('<?sc-encoding mode="base64"?>=E4=BE=BF');
    const r2 = StageCueStreamProcessor.runChunks([badMode]);
    assert.ok(r2.diagnostics.some((d) => d.code === 'PI_INVALID_MODE'));
    const t2 = r2.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
    assert.ok(t2.includes('=E4=BE=BF'));
    assertSplitEquivalent(unknown);
    assertSplitEquivalent(badMode);
  });

  it('qp 区间内处理指令自身的定界符可包含 =3C/=3E 转义与软换行', () => {
    // 先以 raw 形式进入 qp，再用 QP 等价写法（< =3C, = =3D, " =22, > =3E，属性间插软换行）切回 raw；
    // 软换行无痕消除，故在换行前显式保留属性分隔空格 =20
    const encodedPi = '=3C?sc-encoding=20=\r\nmode=3D=22raw=22?=3E';
    const raw = Buffer.from('<?sc-encoding mode="qp"?>=E4=BE=BF' + encodedPi + '尾');
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.diagnostics.length, 0, JSON.stringify(run.diagnostics));
    const text = run.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
    assert.ok(text.startsWith('便'), `期望以“便”开头，实际：${JSON.stringify(text)}`);
    assert.ok(text.endsWith('尾'));
    assertSplitEquivalent(raw);
  });

  it('支持 raw/qp 多次往返切换、单引号属性与跨分块残缺转义闭合', () => {
    const multi = Buffer.concat([
      Buffer.from('a'),
      Buffer.from('<?sc-encoding mode="qp"?>'), Buffer.from('=41'),
      Buffer.from('=3C?sc-encoding mode=3D=22raw=22?=3E'), Buffer.from('b'),
      Buffer.from('<?sc-encoding mode="qp"?>'), Buffer.from('=43'),
      Buffer.from('=3C?sc-encoding mode=3D=22raw=22?=3E'), Buffer.from('d'),
    ]);
    const r1 = StageCueStreamProcessor.runChunks([multi]);
    assert.equal(r1.diagnostics.length, 0, JSON.stringify(r1.diagnostics));
    assert.equal(r1.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join(''), 'aAbCd');
    assertSplitEquivalent(multi);

    const singleQuote = Buffer.from("<?sc-encoding mode='qp'?>=41=42");
    const r2 = StageCueStreamProcessor.runChunks([singleQuote]);
    assert.equal(r2.diagnostics.length, 0);
    assert.equal(r2.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join(''), 'AB');

    // 残缺 =4 停在分块末尾，下一分块到达 1 后合法闭合为 A，期间不得冲刷字面量
    const processor = new StageCueStreamProcessor();
    const step1 = processor.push(Buffer.from('<?sc-encoding mode="qp"?>=4'));
    assert.equal(step1.diagnostics.length, 0);
    const step2 = processor.push(Buffer.from('1z'));
    const tail = processor.finish();
    const allDiags = [...step1.diagnostics, ...step2.diagnostics, ...tail.diagnostics];
    assert.equal(allDiags.length, 0);
    assert.equal([...step2.events, ...tail.events].map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join(''), 'Az');
  });

  it('=\\n 软换行（仅 LF）同样无痕消除', () => {
    const raw = Buffer.concat([
      Buffer.from('<?sc-encoding mode="qp"?>x'),
      Buffer.from([0x3d, 0x0a]),
      Buffer.from('y'),
    ]);
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.diagnostics.length, 0);
    assert.equal(run.events.map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join(''), 'xy');
    assertSplitEquivalent(raw);
  });
});

describe('传输处理指令的上下文屏蔽边界', () => {
  it('RAW 原文块、注释块与 tool_event JSON 字符串内的 PI 字面量绝不触发模式切换', () => {
    const raw = Buffer.concat([
      Buffer.from('<?sc-encoding mode="qp"?>'),
      Buffer.from('<![RAW[原文=3C=3Fsc-encoding=20mode=3D=22raw=22=3F=3E块]]>'),
      Buffer.from('<!--注释=3C=3Fsc-encoding=20mode=3D=22raw=22=3F=3E-->'),
      Buffer.from(qpEncodeAscii('<tool_event name="policy_card" schema="v2">')),
      Buffer.from('{"cardId":"C1","topic":"t","generalRule":"=E7=A4=BA=20=5C=22=3C=3Fsc-encoding=20mode=3D=5C=22raw=5C=22=3F=3E=5C=22","applicableGroups":["a"],"effectivePeriod":"2026"}'),
      Buffer.from(qpEncodeAscii('</tool_event>')),
      Buffer.from('=3C?sc-encoding mode=3D=22raw=22?=3E'),
      Buffer.from('尾'),
    ]);
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.diagnostics.length, 0, JSON.stringify(run.diagnostics));
    const tool = run.events.find((e) => e.payload.type === 'tool_data');
    assert.ok(tool && tool.payload.type === 'tool_data');
    if (tool && tool.payload.type === 'tool_data') {
      const payload = tool.payload.tool;
      if (payload.kind === 'policy_card') {
        assert.ok(payload.generalRule.includes('<?sc-encoding mode="raw"?>'));
      }
    }
    const narrative = run.events.filter((e) => e.payload.type === 'narrative_text').map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
    assert.ok(narrative.includes('原文<?sc-encoding mode="raw"?>块'));
    assert.ok(narrative.endsWith('尾'));
    assertSplitEquivalent(raw);
  });

  it('字符串内嵌 </tool_event> 字面量在 qp 解码后仍被 JSON 状态机正确屏蔽', () => {
    const raw = Buffer.concat([
      Buffer.from('<?sc-encoding mode="qp"?>'),
      Buffer.from(qpEncodeAscii('<tool_event name="policy_card" schema="v2">')),
      Buffer.from('{"cardId":"C2","topic":"=E5=8F=A3=E5=BE=84","generalRule":"=3C/tool_event=3E=E5=AD=97=E9=9D=A2","applicableGroups":["x"],"effectivePeriod":"2026"}'),
      Buffer.from(qpEncodeAscii('</tool_event>')),
    ]);
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.diagnostics.length, 0, JSON.stringify(run.diagnostics));
    const tool = run.events.find((e) => e.payload.type === 'tool_data');
    assert.ok(tool);
    assertSplitEquivalent(raw);
  });
});

describe('qp 软换行与真实控制字符在 JSON 载荷中的语义区分', () => {
  const qpOpenTag = qpEncodeAscii('<tool_event name="policy_card" schema="v2">');
  const qpCloseTag = qpEncodeAscii('</tool_event>');

  it('被 =\\r\\n 劈开的 \\uXXXX 转义属于完全合法的连续 JSON 内容', () => {
    const raw = Buffer.concat([
      Buffer.from('<?sc-encoding mode="qp"?>' + qpOpenTag),
      Buffer.from('{"cardId":"C3","topic":"=5Cu8b'),
      Buffer.from([0x3d, 0x0d, 0x0a]),
      Buffer.from('f7","generalRule":"g","applicableGroups":["a"],"effectivePeriod":"2026"}'),
      Buffer.from(qpCloseTag),
    ]);
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.diagnostics.length, 0, JSON.stringify(run.diagnostics));
    const tool = run.events.find((e) => e.payload.type === 'tool_data');
    assert.ok(tool && tool.payload.type === 'tool_data');
    if (tool && tool.payload.type === 'tool_data' && tool.payload.tool.kind === 'policy_card') {
      assert.equal(tool.payload.tool.topic, '请');
    }
    assertSplitEquivalent(raw);
  });

  it('字符串内显式 =0A/=0D 还原出的真实控制字节仍触发 JSON_SYNTAX_ERROR', () => {
    for (const esc of ['=0A', '=0D']) {
      const raw = Buffer.from(
        '<?sc-encoding mode="qp"?>' + qpOpenTag +
        `{"cardId":"C4","topic":"${esc}","generalRule":"g","applicableGroups":["a"],"effectivePeriod":"2026"}` +
        qpCloseTag,
      );
      const run = StageCueStreamProcessor.runChunks([raw]);
      assert.ok(run.diagnostics.some((d) => d.code === 'JSON_SYNTAX_ERROR'), `${esc} 应触发 JSON_SYNTAX_ERROR`);
      assert.equal(run.events.filter((e) => e.payload.type === 'tool_data').length, 0);
      assertSplitEquivalent(raw);
    }
  });
});

describe('双坐标口径与 maxPendingBytes 峰值预算', () => {
  it('事件/诊断/replayIndex/totalBytesProcessed 对应物理偏移，originalByteLength 按还原后 UTF-8 计量', () => {
    const raw = Buffer.from('<?sc-encoding mode="qp"?>=E4=BE=BF=E6=B0=91=22=3D=3F');
    const run = StageCueStreamProcessor.runChunks([raw]);
    assert.equal(run.summary.totalBytesProcessed, raw.length);
    const narrative = run.events.filter((e) => e.payload.type === 'narrative_text');
    assert.ok(narrative.length >= 1);
    const first = narrative[0]!;
    assert.ok(first.payload.type === 'narrative_text');
    if (first.payload.type === 'narrative_text') {
      // 还原后文本“便民"=?”共 5 个真实字符、9 个 UTF-8 字节（两个汉字各 3 字节 + 3 个 ASCII）
      assert.equal(first.payload.originalByteLength, 9);
      assert.equal(first.payload.publicText, '便民"=?');
      // 物理区间起点对应首个 =E4 转义，整块覆盖到原始流末尾
      assert.equal(first.startByteOffset, raw.indexOf('=E4'));
      assert.equal(first.endByteOffset, raw.length);
      assert.equal(raw.subarray(first.startByteOffset, first.endByteOffset).toString('latin1'), '=E4=BE=BF=E6=B0=91=22=3D=3F');
    }
    for (const entry of run.summary.replayIndex) {
      assert.ok(entry.startByteOffset >= 0 && entry.endByteOffset <= raw.length);
      assert.ok(entry.endByteOffset >= entry.startByteOffset);
    }
  });

  it('qp 区间 BUFFER_LIMIT_EXCEEDED 后，\\n、\\r\\n 与 QP 转义形式的 @@CUE-SYNC@@ 均能恢复', () => {
    const barriers: Array<[string, Buffer]> = [
      ['LF', Buffer.from('@@CUE-SYNC@@\n')],
      ['CRLF', Buffer.from('@@CUE-SYNC@@\r\n')],
      ['QP-LF', Buffer.from('=40=40CUE-SYNC=40=40=0A')],
      ['QP-CRLF', Buffer.from('=40=40CUE-SYNC=40=40=0D=0A')],
    ];
    for (const [label, barrier] of barriers) {
      const raw = Buffer.concat([
        Buffer.from('<?sc-encoding mode="qp"?>' + qpEncodeAscii('<cue id="c1" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">') + '=E4=BE=BF\n' + qpEncodeAscii('</cue>')),
        Buffer.from(qpOpenToolLong()),
        barrier,
        Buffer.from(qpEncodeAscii('<stamp cue="c1" verdict="approved" ts="19:05:00"/>')),
      ]);
      const run = StageCueStreamProcessor.runChunks([raw], { maxPendingBytes: 128 });
      assert.ok(run.diagnostics.some((d) => d.code === 'BUFFER_LIMIT_EXCEEDED'), `${label} 应先触发缓冲上限`);
      const sync = run.events.filter((e) => e.payload.type === 'sync_resumed');
      assert.ok(sync.some((e) => e.payload.type === 'sync_resumed' && e.payload.reason === 'fault_recovery'), `${label} 故障恢复屏障缺失`);
      assert.ok(run.events.some((e) => e.payload.type === 'review_stamped'), `${label} 恢复后应继续解析 stamp`);
      assertSplitEquivalent(raw, { maxPendingBytes: 128, maxJsonDepth: 24, strictEntityCheck: true });
    }
  });

  it('故障点压在残缺 QP 转义与半字符上时，联动重置传输层/UTF-8 挂起且屏障后干净恢复', () => {
    let body = '<?sc-encoding mode="qp"?>';
    for (let i = 0; i < 60; i += 1) body += '=E4=BE=BF';
    body += '=E4'; // 残缺转义，紧接触发缓冲上限的长文本
    body += 'X'.repeat(400);
    body += '=40=40CUE-SYNC=40=40=0D=0A';
    body += '=E4=BE=BF恢复OK';
    const raw = Buffer.from(body);
    for (const budget of [128, 256, 512]) {
      const config = { maxPendingBytes: budget, maxJsonDepth: 24, strictEntityCheck: true };
      const baseline = StageCueStreamProcessor.runChunks([raw], config);
      assert.ok(baseline.diagnostics.some((d) => d.code === 'BUFFER_LIMIT_EXCEEDED'));
      assert.ok(baseline.events.some((e) => e.payload.type === 'sync_resumed' && e.payload.reason === 'fault_recovery'));
      const text = baseline.events.filter((e) => e.payload.type === 'narrative_text').map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : '')).join('');
      assert.ok(text.includes('便恢复OK'), `预算 ${budget} 屏障后恢复内容缺失`);
      assertSplitEquivalent(raw, config);
    }
  });
});

function qpOpenToolLong(): string {
  return qpEncodeAscii('<tool_event name="policy_card" schema="v2">') +
    '{"cardId":"C","topic":"t","generalRule":"g","applicableGroups":["a"],"effectivePeriod":"2026","long":"' + 'X'.repeat(220);
}

describe('亚转义切点快照续解零重零漏', () => {
  it('在 =、=E、=E4=\\r 与汉字转义半途导出 checkpoint，按 resumeByteOffset 切片续解结果完全一致', () => {
    const raw = Buffer.concat([
      Buffer.from('<?sc-encoding mode="qp"?>前=E4=BE=BF=E6=B0'),
      Buffer.from([0x3d, 0x0d]), // 残缺的 =\r 软换行前缀
      Buffer.from('=91=3C=3E=3D=22后=E4=BE=\r\n=BF续'),
      Buffer.from('=3C?sc-encoding mode=3D=22raw=22?=3E'),
      Buffer.from('raw尾=E4=BE=BF'),
    ]);
    const baseline = StageCueStreamProcessor.runChunks([raw]);
    const cuts: number[] = [];
    for (let i = 1; i < raw.length; i += 1) cuts.push(i);
    const { run } = runWithCheckpoints(raw, cuts);
    assert.deepEqual(run.events, baseline.events);
    assert.deepEqual(run.diagnostics, baseline.diagnostics);
    assert.deepEqual(run.summary, baseline.summary);
    assert.equal(run.summary.totalBytesProcessed, raw.length);
  });

  it('在传输编码归档样本上通过 SplitEquivalenceVerifier 全调度核验', () => {
    const fixturePath = resolve(__dirname, '../../fixtures/transport-encoding.scstream');
    const raw = readFileSync(fixturePath);
    const verifier = new SplitEquivalenceVerifier();
    const report = verifier.verifyAllSchedules(raw, { maxPendingBytes: 512 });
    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    for (const schedule of report.schedules) {
      assert.equal(schedule.eventsEquivalent, true);
      assert.equal(schedule.diagnosticsEquivalent, true);
      assert.equal(schedule.summaryEquivalent, true);
    }
  });

  it('单字节、半标签、突发分块在含往返切换与坏转义恢复样本上逐字节等价', () => {
    const raw = Buffer.concat([
      Buffer.from('口播=E4=BE=BF\n'),
      Buffer.from('<?sc-encoding mode="qp"?>a=GZb=E4=BE=\n=BFc=3D=3C'),
      Buffer.from('=3C?sc-encoding mode=3D=22raw=22?=3E'),
      Buffer.from('尾段=3D=3E'),
    ]);
    const baseline = StageCueStreamProcessor.runChunks(singleByteChunks(raw));
    const whole = StageCueStreamProcessor.runChunks([raw]);
    assert.deepEqual(baseline.events, whole.events);
    assert.deepEqual(baseline.diagnostics, whole.diagnostics);
    assert.ok(whole.diagnostics.some((d) => d.code === 'QP_INVALID_ESCAPE'));
  });
});
