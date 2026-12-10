// StageCue Stream 终端程序入口：仅负责参数解析、文件读取与调用核心管道或等价性核验器

import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { StageCueStreamProcessor } from '../pipeline/stream-processor';
import { DEFAULT_PROCESSOR_CONFIG } from '../types/stream-types';
import {
  runWithCheckpoints,
  SplitEquivalenceVerifier,
} from '../verifier/split-verifier';

interface ParsedCliArgs {
  readonly subcommand: string;
  readonly targetFile: string;
  readonly maxPendingBytes: number;
  readonly maxJsonDepth: number;
  readonly splitAt: number;
}

function parseCliArgs(argv: readonly string[]): ParsedCliArgs {
  const subcommand = argv[0] ?? '';
  const targetFile = argv[1] ?? '';
  let maxPendingBytes = DEFAULT_PROCESSOR_CONFIG.maxPendingBytes;
  let maxJsonDepth = DEFAULT_PROCESSOR_CONFIG.maxJsonDepth;
  let splitAt = -1;

  for (let i = 2; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--max-pending' && argv[i + 1]) {
      maxPendingBytes = Number.parseInt(argv[i + 1]!, 10);
      i += 1;
    } else if (arg === '--max-depth' && argv[i + 1]) {
      maxJsonDepth = Number.parseInt(argv[i + 1]!, 10);
      i += 1;
    } else if (arg === '--split-at' && argv[i + 1]) {
      splitAt = Number.parseInt(argv[i + 1]!, 10);
      i += 1;
    } else {
      throw new Error(`未知或缺失值的参数：${String(arg)}`);
    }
  }

  if (!subcommand || !targetFile) {
    throw new Error(
      '用法: stagecue-cli <parse|verify-splits|checkpoint-replay> <文件路径> [--max-pending N] [--max-depth N] [--split-at N]',
    );
  }
  return { subcommand, targetFile, maxPendingBytes, maxJsonDepth, splitAt };
}

export function executeCli(
  argv: readonly string[],
  writeOut: (text: string) => void = (t) => process.stdout.write(`${t}\n`),
  writeErr: (text: string) => void = (t) => process.stderr.write(`${t}\n`),
): number {
  let args: ParsedCliArgs;
  try {
    args = parseCliArgs(argv);
  } catch (err) {
    writeErr(err instanceof Error ? err.message : String(err));
    return 2;
  }

  let rawBytes: Uint8Array;
  try {
    rawBytes = readFileSync(resolve(args.targetFile));
  } catch (err) {
    writeErr(`无法读取输入流文件 "${args.targetFile}": ${err instanceof Error ? err.message : String(err)}`);
    return 2;
  }

  const config = {
    maxPendingBytes: args.maxPendingBytes,
    maxJsonDepth: args.maxJsonDepth,
    strictEntityCheck: true,
  };

  if (args.subcommand === 'parse') {
    const result = StageCueStreamProcessor.runChunks([rawBytes], config);
    writeOut(JSON.stringify(result, null, 2));
    return 0;
  }

  if (args.subcommand === 'verify-splits') {
    const verifier = new SplitEquivalenceVerifier();
    const report = verifier.verifyAllSchedules(rawBytes, config);
    writeOut(JSON.stringify(report, null, 2));
    return report.passed ? 0 : 1;
  }

  if (args.subcommand === 'checkpoint-replay') {
    const cut = args.splitAt > 0 ? args.splitAt : Math.max(1, Math.floor(rawBytes.length / 2));
    const baseline = StageCueStreamProcessor.runChunks([rawBytes], config);
    const resumed = runWithCheckpoints(rawBytes, [cut], config);
    const matched =
      JSON.stringify(baseline.events) === JSON.stringify(resumed.run.events) &&
      JSON.stringify(baseline.summary) === JSON.stringify(resumed.run.summary);
    writeOut(
      JSON.stringify(
        {
          passed: matched,
          splitAtByte: cut,
          totalBytes: rawBytes.length,
          eventCount: resumed.run.events.length,
          finalStateDigest: resumed.run.summary.finalStateDigest,
        },
        null,
        2,
      ),
    );
    return matched ? 0 : 1;
  }

  writeErr(`不支持的子命令：${args.subcommand}`);
  return 2;
}

if (require.main === module) {
  const code = executeCli(process.argv.slice(2));
  process.exitCode = code;
}
