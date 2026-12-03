// Latency / throughput matrix driven by wrk2 (open loop, fixed arrival rate).
//
// Why wrk2 and not wrk: closed-loop generators reduce offered load whenever the
// server slows down, which hides tail latency (coordinated omission). wrk2
// holds the request rate fixed and reports the true tail.
//
// Every cell is compared against the `none` baseline so the reported overhead
// is attributable to the limiter rather than to Fastify/Node.
//
//   npx tsx scripts/bench/runLatency.ts --algos none,token_bucket,gcra
//   npx tsx scripts/bench/runLatency.ts --rates 5000,10000,20000 --reps 5
//   npx tsx scripts/bench/runLatency.ts --wrk-cmd "wsl wrk2" --url http://localhost:3000
//
// Requires the gateway with ALLOW_ALGO_OVERRIDE=true and ENABLE_ADMIN=true.

import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { ALGORITHMS } from '../../src/limits.js';
import { redis } from '../../src/redisClient.js';
import {
  formatDuration,
  getNumber,
  getNumberList,
  getString,
  parseArgs,
  toCsvRow,
} from '../lib/cli.js';

interface Options {
  algos: string[];
  rates: number[];
  reps: number;
  durationSeconds: number;
  warmupSeconds: number;
  threads: number;
  connections: number;
  url: string;
  script: string;
  keyspace: number;
  alpha: number;
  tool: 'wrk2' | 'wrk';
  wrkCmd: string;
  out: string;
  reset: boolean;
  dryRun: boolean;
}

function readOptions(): Options {
  const args = parseArgs();
  const tool = getString(args, 'tool', 'wrk2') === 'wrk' ? 'wrk' : 'wrk2';
  const scriptName = getString(args, 'script', 'uniform');
  // Forward slashes on purpose: the script path is passed to wrk2 verbatim, and
  // a relative POSIX path works both natively on Windows and through WSL.
  const script =
    scriptName === 'zipf'
      ? 'scripts/wrk/zipfian_keys.lua'
      : 'scripts/wrk/uniform_keys.lua';

  return {
    algos: getString(args, 'algos', ['none', ...ALGORITHMS].join(','))
      .split(',')
      .map((value) => value.trim())
      .filter(Boolean),
    rates: getNumberList(args, 'rates', [5_000, 10_000, 20_000, 40_000]),
    reps: Math.max(1, getNumber(args, 'reps', 5)),
    durationSeconds: Math.max(1, getNumber(args, 'duration', 60)),
    warmupSeconds: Math.max(0, getNumber(args, 'warmup', 10)),
    threads: Math.max(1, getNumber(args, 'threads', 4)),
    connections: Math.max(1, getNumber(args, 'connections', 100)),
    url: getString(args, 'url', 'http://127.0.0.1:3000').replace(/\/$/, ''),
    script,
    keyspace: getNumber(args, 'keyspace', 100_000),
    alpha: getNumber(args, 'alpha', 0.99),
    tool,
    wrkCmd: getString(args, 'wrk-cmd', 'wrk2'),
    out: getString(args, 'out', path.join('results', 'latency.csv')),
    reset: !args.flags.has('no-reset'),
    dryRun: args.flags.has('dry-run'),
  };
}

const CSV_HEADER = [
  'timestamp',
  'run_id',
  'algo',
  'rate',
  'rep',
  'tool',
  'threads',
  'connections',
  'duration_s',
  'keyspace',
  'alpha',
  'script',
  'requests_per_sec',
  'p50_ms',
  'p95_ms',
  'p99_ms',
  'p999_ms',
  'p9999_ms',
  'ok',
  'limited',
  'other',
  'top10_share',
  'evalsha_calls',
  'evalsha_usec_per_call',
  'redis_used_memory_bytes',
  'db_size',
  'exit_code',
  'host',
  'cpus',
  'node',
  'git_commit',
];

interface WrkStats {
  requestsPerSec: number;
  p50: number;
  p95: number;
  p99: number;
  p999: number;
  p9999: number;
  ok: number;
  limited: number;
  other: number;
  top10Share: number;
}

function parseWrkOutput(output: string): WrkStats {
  const num = (regex: RegExp): number => {
    const match = output.match(regex);
    return match ? Number(match[1]) : NaN;
  };

  return {
    requestsPerSec: num(/Requests\/sec:\s+([\d.]+)/),
    p50: num(/P50 LATENCY\s*:\s*([\d.]+)\s*ms/),
    p95: num(/P95 LATENCY\s*:\s*([\d.]+)\s*ms/),
    p99: num(/P99 LATENCY\s*:\s*([\d.]+)\s*ms/),
    p999: num(/P99\.9 LATENCY\s*:\s*([\d.]+)\s*ms/),
    p9999: num(/P99\.99 LATENCY\s*:\s*([\d.]+)\s*ms/),
    ok: num(/200 OK\s*:\s*(\d+)/),
    limited: num(/429 LIMITED\s*:\s*(\d+)/),
    other: num(/OTHER STATUSES\s*:\s*(\d+)/),
    top10Share: num(/TOP-10 KEY SHARE:\s*([\d.]+)%/),
  };
}

function evalshaTotals(info: string): { calls: number; usec: number } {
  const line = info
    .split(/\r?\n/)
    .find((entry) => entry.startsWith('cmdstat_evalsha:'));
  if (!line) return { calls: 0, usec: 0 };
  return {
    calls: Number(line.match(/calls=(\d+)/)?.[1] ?? 0),
    usec: Number(line.match(/\busec=(\d+)/)?.[1] ?? 0),
  };
}

function runCommand(
  command: string,
  args: string[]
): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { shell: false });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => (stdout += chunk.toString()));
    child.stderr.on('data', (chunk) => (stderr += chunk.toString()));
    child.on('error', reject);
    child.on('close', (code) => resolve({ code: code ?? -1, stdout, stderr }));
  });
}

function buildWrkArgs(opts: Options, algo: string, rate: number): string[] {
  const args = [
    '-t',
    String(opts.threads),
    '-c',
    String(opts.connections),
    '-d',
    `${opts.durationSeconds}s`,
  ];
  if (opts.tool === 'wrk2' && rate > 0) args.push('-R', String(rate));
  args.push(
    '-s',
    opts.script,
    `${opts.url}/api/test`,
    '--',
    String(opts.keyspace),
    String(opts.alpha),
    algo
  );
  return args;
}

async function gitCommit(): Promise<string> {
  try {
    const result = await runCommand('git', ['rev-parse', '--short', 'HEAD']);
    return result.code === 0 ? result.stdout.trim() : '';
  } catch {
    return '';
  }
}

async function probeAlgorithm(url: string, algo: string): Promise<void> {
  const response = await fetch(`${url}/api/test`, {
    headers: {
      'x-client-id': 'probe',
      ...(algo ? { 'x-algorithm': algo } : {}),
    },
  });
  const body = (await response.json()) as { algorithm?: string };
  if (body.algorithm !== algo) {
    throw new Error(
      `Gateway is serving "${body.algorithm}" but "${algo}" was requested. ` +
        `Start it with ALLOW_ALGO_OVERRIDE=true.`
    );
  }
}

function shuffle<T>(items: T[]): T[] {
  const copy = [...items];
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

// wrk2 cannot reach the Windows loopback when it runs inside WSL2. Rewrite the
// target to the WSL host gateway address, which is the Windows host.
async function resolveWrkUrl(url: string, wrkCommand: string): Promise<string> {
  const isWsl = /(^|[\\/])wsl(\.exe)?$/i.test(wrkCommand);
  if (!isWsl) return url;

  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    return url;
  }
  if (!['127.0.0.1', 'localhost', '::1', '[::1]'].includes(parsed.hostname)) {
    return url;
  }

  const route = await runCommand('wsl', ['-e', 'ip', 'route', 'show', 'default']);
  const hostIp = route.stdout.match(/via\s+(\d+\.\d+\.\d+\.\d+)/)?.[1];
  if (route.code !== 0 || !hostIp) {
    console.warn(
      'wrk2 runs in WSL but the Windows host IP could not be resolved; ' +
        'pass --url http://<windows-host-ip>:<port>.'
    );
    return url;
  }

  parsed.hostname = hostIp;
  const rewritten = parsed.toString().replace(/\/$/, '');
  console.log(`wrk2 runs in WSL; targeting Windows host ${hostIp} instead of ${url}`);
  return rewritten;
}

async function main(): Promise<void> {
  const opts = readOptions();
  fs.mkdirSync(path.dirname(opts.out), { recursive: true });
  if (!fs.existsSync(opts.out)) {
    fs.writeFileSync(opts.out, CSV_HEADER.join(',') + '\n');
  }

  const meta = {
    host: os.hostname(),
    cpus: os.cpus().length,
    node: process.version,
    git: await gitCommit(),
  };

  const cells: { algo: string; rate: number; rep: number }[] = [];
  for (const algo of opts.algos) {
    for (const rate of opts.rates) {
      for (let rep = 1; rep <= opts.reps; rep++) {
        cells.push({ algo, rate, rep });
      }
    }
  }

  console.log(
    `Latency matrix: ${cells.length} runs, ${opts.durationSeconds}s each ` +
      `(~${formatDuration(cells.length * opts.durationSeconds * 1000)}) ` +
      `-> ${opts.out}`
  );
  console.log(
    `tool=${opts.tool} threads=${opts.threads} connections=${opts.connections} ` +
      `keyspace=${opts.keyspace} script=${path.basename(opts.script)}`
  );

  for (const algo of opts.algos) {
    await probeAlgorithm(opts.url, algo);
  }

  const base = opts.wrkCmd.split(/\s+/).filter(Boolean);
  const command = base[0];
  if (!command) throw new Error('--wrk-cmd is empty');

  // Probes and /admin calls stay on the Windows-side URL; only wrk2's target is
  // rewritten for WSL.
  const wrkOpts: Options = {
    ...opts,
    url: await resolveWrkUrl(opts.url, command),
  };

  const runId = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
  const startedAt = Date.now();
  let completed = 0;

  for (const cell of shuffle(cells)) {
    completed += 1;

    if (opts.reset) {
      await fetch(`${opts.url}/admin/reset`, { method: 'POST' });
    }

    if (opts.warmupSeconds > 0) {
      const warmupArgs = buildWrkArgs(
        { ...wrkOpts, durationSeconds: opts.warmupSeconds },
        cell.algo,
        cell.rate
      );
      await runCommand(command, [...base.slice(1), ...warmupArgs]);
      if (opts.reset) {
        await fetch(`${opts.url}/admin/reset`, { method: 'POST' });
      }
    }

    const before = evalshaTotals(await redis.info('commandstats'));

    const wrkArgs = buildWrkArgs(wrkOpts, cell.algo, cell.rate);
    const fullArgs = [...base.slice(1), ...wrkArgs];

    if (opts.dryRun) {
      console.log(`[dry-run] ${command} ${fullArgs.join(' ')}`);
      continue;
    }

    const result = await runCommand(command, fullArgs);
    if (result.code !== 0) {
      console.warn(
        `  wrk exited ${result.code}: ${result.stderr.trim().slice(0, 200)}`
      );
    }

    const after = evalshaTotals(await redis.info('commandstats'));
    const stats = parseWrkOutput(result.stdout);
    const deltaCalls = after.calls - before.calls;
    const deltaUsec = after.usec - before.usec;
    const usecPerCall = deltaCalls > 0 ? deltaUsec / deltaCalls : 0;

    const infoMemory = await redis.info('memory');
    const usedMemory = Number(
      infoMemory.match(/used_memory:(\d+)/)?.[1] ?? 0
    );
    const dbSize = await redis.dbsize();

    fs.appendFileSync(
      opts.out,
      toCsvRow({
        timestamp: new Date().toISOString(),
        run_id: runId,
        algo: cell.algo,
        rate: cell.rate,
        rep: cell.rep,
        tool: opts.tool,
        threads: opts.threads,
        connections: opts.connections,
        duration_s: opts.durationSeconds,
        keyspace: opts.keyspace,
        alpha: opts.alpha,
        script: path.basename(opts.script),
        requests_per_sec: stats.requestsPerSec,
        p50_ms: stats.p50,
        p95_ms: stats.p95,
        p99_ms: stats.p99,
        p999_ms: stats.p999,
        p9999_ms: stats.p9999,
        ok: stats.ok,
        limited: stats.limited,
        other: stats.other,
        top10_share: Number.isFinite(stats.top10Share) ? stats.top10Share : '',
        evalsha_calls: deltaCalls,
        evalsha_usec_per_call: Number(usecPerCall.toFixed(3)),
        redis_used_memory_bytes: usedMemory,
        db_size: dbSize,
        exit_code: result.code,
        host: meta.host,
        cpus: meta.cpus,
        node: meta.node,
        git_commit: meta.git,
      })
    );

    console.log(
      `[${completed}/${cells.length}] ${cell.algo.padEnd(16)} ` +
        `rate=${String(cell.rate).padStart(6)} rep=${cell.rep} ` +
        `rps=${Number.isFinite(stats.requestsPerSec) ? stats.requestsPerSec.toFixed(0) : '?'} ` +
        `p99=${Number.isFinite(stats.p99) ? stats.p99.toFixed(2) : '?'}ms ` +
        `evalsha=${usecPerCall.toFixed(1)}us`
    );
  }

  console.log(
    `\nDone in ${formatDuration(Date.now() - startedAt)} -> ${opts.out}`
  );
  await redis.quit();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
