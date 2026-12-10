// UTF-8 跨块增量解码器与字节偏移游标单元测试

import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { Utf8ByteCursor } from '../src/encoding/utf8-cursor';

describe('Utf8ByteCursor 任意字节切分与 RFC 3629 异常边界', () => {
  it('在单字节切分下准确解码 ASCII、双字节、三字节中文与四字节补充平面字符并保持精确字节区间', () => {
    const sample = 'A¢便民𠀀Z';
    const raw = Buffer.from(sample, 'utf8');
    const cursor = new Utf8ByteCursor();
    const emitted: Array<{ text: string; start: number; end: number }> = [];

    for (let i = 0; i < raw.length; i += 1) {
      const step = cursor.feedByte(raw[i]!);
      assert.equal(step.diagnostics.length, 0);
      for (const ch of step.chars) {
        emitted.push({ text: ch.text, start: ch.byteStart, end: ch.byteEnd });
      }
    }
    const eof = cursor.finishEof();
    assert.equal(eof.chars.length, 0);
    assert.equal(eof.diagnostics.length, 0);

    assert.deepEqual(emitted, [
      { text: 'A', start: 0, end: 1 },
      { text: '¢', start: 1, end: 3 },
      { text: '便', start: 3, end: 6 },
      { text: '民', start: 6, end: 9 },
      { text: '𠀀', start: 9, end: 13 },
      { text: 'Z', start: 13, end: 14 },
    ]);
    assert.equal(cursor.totalBytesFed, 14);
    assert.equal(cursor.pendingByteLength, 0);
  });

  it('真正 EOF 前保持末尾不完整多字节序列待定，仅在 finishEof 时报告截断错误', () => {
    const zhongBytes = Buffer.from('中', 'utf8');
    const cursor = new Utf8ByteCursor();

    const s1 = cursor.feedByte(zhongBytes[0]!);
    assert.equal(s1.chars.length, 0);
    assert.equal(s1.diagnostics.length, 0);
    assert.equal(cursor.pendingByteLength, 1);

    const s2 = cursor.feedByte(zhongBytes[1]!);
    assert.equal(s2.chars.length, 0);
    assert.equal(s2.diagnostics.length, 0);
    assert.equal(cursor.pendingByteLength, 2);
    assert.equal(cursor.totalBytesFed, 2);

    const tail = cursor.finishEof();
    assert.equal(tail.diagnostics.length, 1);
    assert.equal(tail.diagnostics[0]!.code, 'UTF8_TRUNCATED_AT_EOF');
    assert.equal(tail.diagnostics[0]!.startByteOffset, 0);
    assert.equal(tail.diagnostics[0]!.endByteOffset, 2);
    assert.equal(tail.chars.length, 1);
    assert.equal(tail.chars[0]!.text, '\uFFFD');
    assert.equal(cursor.pendingByteLength, 0);
  });

  it('坏多字节前缀后紧跟合法 ASCII 标签起始符 "<" 时不吞掉 "<" 并保持分块等价', () => {
    // 0xE4 为三字节汉字首字节，后接 0x3C ('<') 而不是合法续字节 0x80..0xBF
    const corrupted = Uint8Array.from([0xe4, 0x3c, 0x63, 0x75, 0x65, 0x3e]);

    const wholeCursor = new Utf8ByteCursor();
    const wholeStep = wholeCursor.feedChunk(corrupted);
    const wholeTail = wholeCursor.finishEof();

    const byteCursor = new Utf8ByteCursor();
    const byteChars = [];
    const byteDiags = [];
    for (const b of corrupted) {
      const step = byteCursor.feedByte(b);
      byteChars.push(...step.chars);
      byteDiags.push(...step.diagnostics);
    }
    const byteTail = byteCursor.finishEof();
    byteChars.push(...byteTail.chars);
    byteDiags.push(...byteTail.diagnostics);

    assert.deepEqual([...wholeStep.chars, ...wholeTail.chars], byteChars);
    assert.deepEqual([...wholeStep.diagnostics, ...wholeTail.diagnostics], byteDiags);
    assert.equal(byteDiags.length, 1);
    assert.equal(byteDiags[0]!.code, 'UTF8_MALFORMED_SEQUENCE');
    assert.equal(byteDiags[0]!.startByteOffset, 0);
    assert.equal(byteDiags[0]!.endByteOffset, 1);
    assert.equal(byteChars.map((c) => c.text).join(''), '\uFFFD<cue>');
    assert.equal(byteChars[1]!.text, '<');
    assert.equal(byteChars[1]!.byteStart, 1);
  });

  it('拦截过长编码、UTF-16 代理项半区与越界四字节首字节', () => {
    const cases: Array<{ name: string; bytes: number[] }> = [
      { name: '双字节过长编码 0xC0 0xAF', bytes: [0xc0, 0xaf] },
      { name: '三字节过长编码 0xE0 0x80 0xAF', bytes: [0xe0, 0x80, 0xaf] },
      { name: 'UTF-16 代理项编码 0xED 0xA0 0x80', bytes: [0xed, 0xa0, 0x80] },
      { name: '超出 U+10FFFF 的四字节序列 0xF4 0x90 0x80 0x80', bytes: [0xf4, 0x90, 0x80, 0x80] },
      { name: '孤立续字节 0x88', bytes: [0x88] },
    ];

    for (const item of cases) {
      const cursor = new Utf8ByteCursor();
      const out = cursor.feedChunk(Uint8Array.from(item.bytes));
      const tail = cursor.finishEof();
      const allDiags = [...out.diagnostics, ...tail.diagnostics];
      assert.ok(allDiags.length >= 1, `${item.name} 应产生 UTF-8 编码错误诊断`);
      assert.ok(cursor.malformedSequenceCount >= 1);
    }
  });

  it('支持在半个三字节汉字中间导出快照并在新实例中精确续解', () => {
    const raw = Buffer.from('窗口答疑', 'utf8');
    const c1 = new Utf8ByteCursor();
    const firstPart = c1.feedChunk(raw.subarray(0, 4)); // '窗'(3字节) + '口'的第1个字节
    assert.equal(firstPart.chars.length, 1);
    assert.equal(firstPart.chars[0]!.text, '窗');
    assert.equal(c1.pendingByteLength, 1);

    const snap = c1.exportSnapshot();
    const c2 = new Utf8ByteCursor();
    c2.restoreSnapshot(snap);

    const secondPart = c2.feedChunk(raw.subarray(4));
    const tail = c2.finishEof();
    assert.equal(secondPart.diagnostics.length + tail.diagnostics.length, 0);
    assert.deepEqual(
      secondPart.chars.map((c) => ({ text: c.text, start: c.byteStart, end: c.byteEnd })),
      [
        { text: '口', start: 3, end: 6 },
        { text: '答', start: 6, end: 9 },
        { text: '疑', start: 9, end: 12 },
      ],
    );
  });
});
