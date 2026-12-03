// Rate-enforcement atomicity test.
//
// Fires exactly (limit + extra) concurrent requests at a fresh key and counts
// how many were admitted. The question is whether concurrency lets more
// requests through than the limiter's own time-based budget allows.
//
// Expected admission is *not* simply `limit`:
//   - token_bucket, leaky_bucket and gcra refill continuously, so a burst that
//     takes 200ms legitimately admits `rate * 0.2` extra requests;
//   - fixed_window can admit up to 2x limit if the burst straddles a window
//     boundary, so such trials are flagged and excluded from the assertion.
// The harness reads the gateway's real configuration from /admin/config and
// computes the allowance per trial from the measured burst duration.
//
// The `--mode racy` control performs the classic check-then-act in application
// code (GET, compare, INCR) with no Lua. It is expected to over-admit. Without
// this control the test is vacuous: it would only prove that correct code is
// correct.
//
//   npx tsx scripts/atomicity/burst.ts --algo token_bucket --concurrency 200
//   npx tsx scripts/atomicity/burst.ts --mode racy --concurrency 200
//   npx tsx scripts/atomicity/burst.ts --urls http://127.0.0.1:3000,http://127.0.0.1:3001

import { LIMIT } from '../../src/limits.js';
import { redis } from '../../src/redisClient.js';
import {
  formatDuration,
  getNumber,
  getString,
  median,
  parseArgs,
} from '../lib/cli.js';

type Mode = 'gateway' | 'racy';

interface Options {
  mode: Mode;
  urls: string[];
  algo: string;
  limit?: number;
  total?: number;
  concurrency?: number;
  trials: number;
  verify: boolean;
  json: boolean;
}

interface GatewayConfig {
  limit: number;
  windowSeconds: number;
  ratePerSecond: number;
  burst: number;
  allowAlgoOverride: boolean;
}

function readOptions(): Options {
  const args = parseArgs();
  const mode = getString(args, 'mode', 'gateway') as Mode;
  const urls = getString(args, 'urls', 'http://127.0.0.1:3000')
    .split(',')
    .map((url) => url.trim().replace(/\/$/, ''))
    .filter(Boolean);

  return {
    mode: mode === 'racy' ? 'racy' : 'gateway',
    urls,
    algo: getString(args, 'algo', 'token_bucket'),
    limit: args.values.limit ? getNumber(args, 'limit', LIMIT) : undefined,
    total: args.values.total ? getNumber(args, 'total', 0) : undefined,
    concurrency: args.values.concurrency
      ? getNumber(args, 'concurrency', 0)
      : undefined,
    trials: Math.max(1, getNumber(args, 'trials', 20)),
    verify: !args.flags.has('no-verify'),
    json: args.flags.has('json'),
  };
}

async function fetchConfig(url: string): Promise<GatewayConfig | null> {
  try {
    const response = await fetch(`${url}/admin/config`);
    if (!response.ok) return null;
    return (await response.json()) as GatewayConfig;
  } catch {
    return null;
  }
}

// Requests that the limiter may legitimately admit during the burst purely
// because time passed. Window-based algorithms get none.
function refillAllowance(
  algo: string,
  ratePerSecond: number,
  durationSeconds: number
): number {
  if (
    algo === 'token_bucket' ||
    algo === 'leaky_bucket' ||
    algo === 'gcra'
  ) {
    return Math.max(0, Math.floor(ratePerSecond * durationSeconds));
  }
  return 0;
}

interface BurstResult {
  admitted: number;
  mismatches: number;
}

async function gatewayBurst(
  opts: Options,
  clientId: string,
  total: number,
  concurrency: number
): Promise<BurstResult> {
  let next = 0;
  let admitted = 0;
  let mismatches = 0;

  const worker = async (): Promise<void> => {
    for (;;) {
      const index = next++;
      if (index >= total) return;

      const url = opts.urls[index % opts.urls.length];
      const headers: Record<string, string> = { 'x-client-id': clientId };
      if (opts.algo) headers['x-algorithm'] = opts.algo;

      const response = await fetch(`${url}/api/test`, { headers });
      if (response.status === 200) admitted += 1;

      if (opts.verify) {
        const body = (await response.json()) as { algorithm?: string };
        if (opts.algo && body.algorithm !== opts.algo) mismatches += 1;
      } else {
        await response.arrayBuffer();
      }
    }
  };

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  return { admitted, mismatches };
}

async function racyBurst(
  opts: Options,
  key: string,
  limit: number,
  total: number,
  concurrency: number
): Promise<BurstResult> {
  let next = 0;
  let admitted = 0;

  const worker = async (): Promise<void> => {
    for (;;) {
      const index = next++;
      if (index >= total) return;

      // Deliberately racy: decide on a stale read, then act unconditionally.
      const current = Number((await redis.get(key)) ?? 0);
      if (current < limit) {
        await redis.incr(key);
        admitted += 1;
      }
    }
  };

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  return { admitted, mismatches: 0 };
}

// Seconds until the current fixed window rolls over, read from a throwaway key.
async function probeWindowReset(
  url: string,
  algo: string,
  tag: string
): Promise<number | null> {
  const response = await fetch(`${url}/api/test`, {
    headers: { 'x-client-id': `reset-probe-${tag}`, 'x-algorithm': algo },
  });
  await response.arrayBuffer();
  const header = response.headers.get('x-ratelimit-reset');
  if (header === null) return null;
  const value = Number(header);
  return Number.isFinite(value) ? value : null;
}

async function main(): Promise<void> {
  const opts = readOptions();
  const runId = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;

  const config = opts.mode === 'gateway' ? await fetchConfig(opts.urls[0]) : null;
  if (opts.mode === 'gateway' && config === null) {
    console.error(
      `Could not read ${opts.urls[0]}/admin/config. ` +
        `Start the gateway with ENABLE_ADMIN=true (the default).`
    );
    process.exit(2);
  }

  if (config && !config.allowAlgoOverride && opts.algo) {
    console.error(
      `Gateway has ALLOW_ALGO_OVERRIDE=false, so X-Algorithm is ignored. ` +
        `Restart it with ALLOW_ALGO_OVERRIDE=true.`
    );
    process.exit(2);
  }

  const limit =
    opts.limit ??
    (opts.algo === 'gcra' ? config?.burst : config?.limit) ??
    LIMIT;
  const total = opts.total ?? limit + 100;
  const concurrency = Math.max(
    1,
    Math.min(opts.concurrency ?? total, total)
  );

  // Verify the gateway is actually enforcing the limit we think it is.
  if (opts.mode === 'gateway' && config) {
    const enforced = opts.algo === 'gcra' ? config.burst : config.limit;
    if (enforced !== limit) {
      console.error(
        `Gateway enforces ${enforced} but the test expects ${limit}. ` +
          `Pass --limit ${enforced} or restart the gateway with LIMIT=${limit}.`
      );
      process.exit(2);
    }
  }

  const trials: {
    admitted: number;
    expected: number;
    durationSeconds: number;
    boundaryCrossed: boolean;
  }[] = [];
  let mismatches = 0;
  const startedAt = Date.now();

  for (let trial = 0; trial < opts.trials; trial++) {
    const clientId = `atomic-${opts.algo}-${runId}-${trial}`;

    const resetBefore =
      opts.mode === 'gateway' && opts.algo === 'fixed_window'
        ? await probeWindowReset(opts.urls[0], opts.algo, `${runId}-${trial}`)
        : null;

    const burstStartedAt = performance.now();
    const result =
      opts.mode === 'gateway'
        ? await gatewayBurst(opts, clientId, total, concurrency)
        : await racyBurst(opts, `rl:racy:${clientId}`, limit, total, concurrency);
    const durationSeconds = (performance.now() - burstStartedAt) / 1000;

    mismatches += result.mismatches;

    const expected =
      limit +
      refillAllowance(opts.algo, config?.ratePerSecond ?? 0, durationSeconds);
    const boundaryCrossed =
      resetBefore !== null && durationSeconds + 0.05 >= resetBefore;

    trials.push({
      admitted: result.admitted,
      expected,
      durationSeconds,
      boundaryCrossed,
    });

    if (opts.mode === 'racy') {
      await redis.del(`rl:racy:${clientId}`);
    }
  }

  const considered = trials.filter((trial) => !trial.boundaryCrossed);
  const excluded = trials.length - considered.length;
  const admittedSorted = considered
    .map((trial) => trial.admitted)
    .sort((a, b) => a - b);
  const overAdmission = Math.max(
    0,
    ...considered.map((trial) => trial.admitted - trial.expected)
  );
  const overAdmissionRate = overAdmission / limit;

  const summary = {
    mode: opts.mode,
    algorithm:
      opts.mode === 'gateway' ? opts.algo : 'fixed_window (racy, no Lua)',
    urls: opts.urls,
    limit,
    totalRequests: total,
    concurrency,
    trials: opts.trials,
    trialsExcludedForWindowBoundary: excluded,
    admittedMin: admittedSorted[0] ?? 0,
    admittedMedian: median(admittedSorted),
    admittedMax: admittedSorted[admittedSorted.length - 1] ?? 0,
    expectedMax: Math.max(0, ...considered.map((trial) => trial.expected)),
    overAdmission,
    overAdmissionRate: Number(overAdmissionRate.toFixed(6)),
    mismatchedAlgorithmResponses: mismatches,
    elapsedMs: Date.now() - startedAt,
    verdict:
      opts.mode === 'gateway'
        ? overAdmission === 0
          ? 'PASS'
          : 'FAIL'
        : overAdmission > 0
          ? 'RACY_CONTROL_OVER_ADMITTED'
          : 'RACY_CONTROL_NO_OVER_ADMISSION',
  };

  if (opts.json) {
    console.log(JSON.stringify(summary, null, 2));
  } else {
    console.log('');
    console.log(`--- ATOMICITY ${opts.mode.toUpperCase()} ---`);
    console.log(`ALGORITHM      : ${summary.algorithm}`);
    console.log(`LIMIT          : ${limit}`);
    console.log(`REQUESTS/TRIAL : ${total} (concurrency ${concurrency})`);
    console.log(`TRIALS         : ${opts.trials}`);
    if (config) {
      console.log(
        `GATEWAY CONFIG : limit=${config.limit} window=${config.windowSeconds}s ` +
          `rate=${config.ratePerSecond}/s burst=${config.burst}`
      );
    }
    console.log(
      `ADMITTED       : min ${summary.admittedMin} / median ${summary.admittedMedian} / max ${summary.admittedMax}`
    );
    console.log(`EXPECTED (max) : ${summary.expectedMax} (limit + measured refill)`);
    if (excluded > 0) {
      console.log(`EXCLUDED       : ${excluded} trial(s) crossed a window boundary`);
    }
    console.log(`OVER-ADMISSION : ${summary.overAdmission} (${(overAdmissionRate * 100).toFixed(2)}%)`);
    if (mismatches > 0) {
      console.log(`ALGO MISMATCHES: ${mismatches} (check ALLOW_ALGO_OVERRIDE)`);
    }
    console.log(`ELAPSED        : ${formatDuration(summary.elapsedMs)}`);
    console.log(`VERDICT        : ${summary.verdict}`);
    console.log('--------------------------------');
  }

  await redis.quit();
  process.exit(
    opts.mode === 'gateway' && summary.verdict === 'PASS' ? 0 : opts.mode === 'gateway' ? 1 : 0
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
