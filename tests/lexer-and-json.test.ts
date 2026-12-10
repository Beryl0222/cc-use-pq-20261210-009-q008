// 增量 JSON 状态机与混合场控标签词法状态机协作测试

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Utf8ByteCursor } from '../src/encoding/utf8-cursor';
import { IncrementalJsonMachine } from '../src/json/incremental-json-machine';
import { HybridTagLexer, RawLexerToken } from '../src/lexer/hybrid-tag-lexer';
import { DEFAULT_PROCESSOR_CONFIG } from '../src/types/stream-types';

function feedStringToJson(machine: IncrementalJsonMachine, text: string): void {
  const cursor = new Utf8ByteCursor();
  const { chars } = cursor.feedChunk(Buffer.from(text, 'utf8'));
  for (const span of chars) {
    machine.feedChar(span);
  }
}

describe('IncrementalJsonMachine 栈式解析与字符串字面量屏蔽', () => {
  it('逐字节解析含转义引号、双反斜杠、\\uXXXX 中文转义与嵌套数组的 JSON 载荷', () => {
    const payload = '{"title":"政策\\"口径\\"\\\\","unicode":"\\u4fbf\\u6c11","items":[1,-2.5,1e2,true,false,null]}';
    const raw = Buffer.from(payload, 'utf8');
    const cursor = new Utf8ByteCursor();
    const machine = new IncrementalJsonMachine(12);

    for (let i = 0; i < raw.length; i += 1) {
      const { chars } = cursor.feedByte(raw[i]!);
      for (const ch of chars) {
        const diag = machine.feedChar(ch);
        assert.equal(diag, null);
      }
    }

    const done = machine.finishPayload(raw.length);
    assert.equal(done.ok, true);
    assert.deepEqual(done.value, {
      title: '政策"口径"\\',
      unicode: '便民',
      items: [1, -2.5, 100, true, false, null],
    });
  });

  it('在字符串字面量内部准确维持 isInsideStringLiteral=true，闭合引号后立即恢复 false', () => {
    const machine = new IncrementalJsonMachine(8);
    feedStringToJson(machine, '{"note":"包含 </tool_event> 和 \\"引号');
    assert.equal(machine.isInsideStringLiteral(), true);

    feedStringToJson(machine, '"');
    assert.equal(machine.isInsideStringLiteral(), false);

    feedStringToJson(machine, '}');
    const res = machine.finishPayload(64);
    assert.equal(res.ok, true);
    assert.deepEqual(res.value, { note: '包含 </tool_event> 和 "引号' });
  });

  it('支持在 \\uXXXX 十六进制转义中途导出快照并精确恢复', () => {
    const partA = '{"word":"\\u4f';
    const partB = 'bf\\u6c11"}';
    const cursor = new Utf8ByteCursor();
    const m1 = new IncrementalJsonMachine(8);

    for (const ch of cursor.feedChunk(Buffer.from(partA, 'utf8')).chars) {
      assert.equal(m1.feedChar(ch), null);
    }
    assert.equal(m1.isInsideStringLiteral(), true);

    const snap = m1.exportSnapshot();
    const m2 = new IncrementalJsonMachine(8);
    m2.restoreSnapshot(snap);
    assert.equal(m2.isInsideStringLiteral(), true);

    for (const ch of cursor.feedChunk(Buffer.from(partB, 'utf8')).chars) {
      assert.equal(m2.feedChar(ch), null);
    }
    const res = m2.finishPayload(cursor.totalBytesFed);
    assert.equal(res.ok, true);
    assert.deepEqual(res.value, { word: '便民' });
  });

  it('严格拦截超过 maxJsonDepth、尾随逗号与未转义控制字符的非法 JSON', () => {
    const deepMachine = new IncrementalJsonMachine(3);
    feedStringToJson(deepMachine, '{"a":{"b":{"c":{"d":1}}}}');
    assert.equal(deepMachine.hasFault(), true);
    assert.equal(deepMachine.getFaultDiagnostic()?.code, 'JSON_DEPTH_EXCEEDED');

    const trailingComma = new IncrementalJsonMachine(8);
    feedStringToJson(trailingComma, '{"a":1,}');
    assert.equal(trailingComma.hasFault(), true);
    assert.equal(trailingComma.getFaultDiagnostic()?.code, 'JSON_SYNTAX_ERROR');

    const rawControl = new IncrementalJsonMachine(8);
    feedStringToJson(rawControl, '{"a":"line1\nline2"}');
    assert.equal(rawControl.hasFault(), true);
    assert.equal(rawControl.getFaultDiagnostic()?.code, 'JSON_SYNTAX_ERROR');
  });
});

describe('HybridTagLexer 跨块前缀挂起、RAW 原文块与缓冲上限保护', () => {
  it('真正 EOF 前挂起半标签 "<tool_"、实体前缀 "&qu" 与 RAW 闭合前缀 "]]"，绝不提前误发', () => {
    const cursor = new Utf8ByteCursor();
    const json = new IncrementalJsonMachine(16);
    const lexer = new HybridTagLexer(DEFAULT_PROCESSOR_CONFIG, json);

    const feed = (chunkText: string): RawLexerToken[] => {
      const tokens: RawLexerToken[] = [];
      for (const ch of cursor.feedChunk(Buffer.from(chunkText, 'utf8')).chars) {
        const out = lexer.feedChar(ch, cursor.pendingByteLength);
        tokens.push(...out.tokens);
      }
      return tokens;
    };

    assert.equal(feed('<cue id="c1" note="&qu').length, 0);
    assert.ok(lexer.currentPendingBytes > 0);

    const openTokens = feed('ot;窗口&quot;">');
    assert.equal(openTokens.length, 1);
    assert.equal(openTokens[0]!.kind, 'open_tag');
    if (openTokens[0]!.kind === 'open_tag') {
      assert.equal(openTokens[0]!.attributes.note, '"窗口"');
    }

    assert.equal(feed('<![RAW[保留 <tag> 与额外右括号 ]]]').length, 0);
    const rawTokens = feed('>');
    assert.equal(rawTokens.length, 1);
    assert.equal(rawTokens[0]!.kind, 'text');
    if (rawTokens[0]!.kind === 'text') {
      assert.equal(rawTokens[0]!.isVerbatimRaw, true);
      assert.equal(rawTokens[0]!.text, '保留 <tag> 与额外右括号 ]');
    }

    assert.equal(feed('<tool_event name="policy_card">{"msg":"内含 </tool_event> 字面量"} </tool_').length, 0);
    const toolTokens = feed('event></cue>');
    assert.equal(toolTokens.length, 2);
    assert.equal(toolTokens[0]!.kind, 'tool_event');
    assert.equal(toolTokens[1]!.kind, 'close_tag');
  });

  it('当未闭合标签超出 maxPendingBytes 时立即发出 BUFFER_LIMIT_EXCEEDED 并经 @@CUE-SYNC@@ 恢复', () => {
    const config = { maxPendingBytes: 80, maxJsonDepth: 12, strictEntityCheck: true };
    const stream =
      '<cue id="ok-1">短句\n</cue>' +
      '<tool_event name="policy_card">{"long":"' +
      'X'.repeat(140) +
      '@@CUE-SYNC@@\n' +
      '<stamp cue="ok-1" verdict="approved" ts="19:00:00"/>';

    const cursor = new Utf8ByteCursor();
    const json = new IncrementalJsonMachine(config.maxJsonDepth);
    const lexer = new HybridTagLexer(config, json);
    const tokens: RawLexerToken[] = [];
    const diagCodes: string[] = [];

    for (const byte of Buffer.from(stream, 'utf8')) {
      const u = cursor.feedByte(byte);
      for (const ch of u.chars) {
        const l = lexer.feedChar(ch, cursor.pendingByteLength);
        tokens.push(...l.tokens);
        diagCodes.push(...l.diagnostics.map((d) => d.code));
      }
    }
    const tail = lexer.finishEof(cursor.totalBytesFed);
    tokens.push(...tail.tokens);
    diagCodes.push(...tail.diagnostics.map((d) => d.code));

    assert.ok(diagCodes.includes('BUFFER_LIMIT_EXCEEDED'));
    const syncToken = tokens.find((t) => t.kind === 'sync_marker');
    assert.ok(syncToken && syncToken.kind === 'sync_marker');
    assert.equal(syncToken.reason, 'fault_recovery');
    assert.ok(syncToken.discardedByteLength > 100);

    const lastToken = tokens[tokens.length - 1];
    assert.ok(lastToken && lastToken.kind === 'open_tag');
    assert.equal(lastToken.tagName, 'stamp');
  });
});
