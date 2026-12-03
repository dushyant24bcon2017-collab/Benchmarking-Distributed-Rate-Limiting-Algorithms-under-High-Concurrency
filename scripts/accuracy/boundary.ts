// Algorithmic accuracy test: window-boundary over-admission.
//
// This is the complement of scripts/atomicity/burst.ts.
//
//   Atomicity asks: "under concurrency, can more than `limit` requests slip
//   through?"  A correct Lua script answers no, always.
//
//   Accuracy asks: "does the algorithm enforce the intended limit over any
//   sliding window of length W?"  Fixed-window counters answer NO: by design
//   they reset at the window boundary, so `limit` requests just before the
//   boundary and `limit` just after both fit inside one rolling W-second span.
//   That is a 2x over-admission caused by the algorithm, not by a race.
//
// The test deliberately aligns phase A to end just before a window boundary and
// starts phase B just after it, then reports how many requests were admitted in
// a span shorter than one window.
//
// Expected result at limit=100, W=10s:
//   fixed_window      ~200 admitted  -> WINDOW_BOUNDARY_FLAW
//   sliding_counter   ~100 + O(limit*post/W) -> small approximation excess
//   sliding_log       ~100           -> PASS
//   token/leaky/gcra  ~100 + refill  -> PASS
//
//   npx tsx scripts/accuracy/boundary.ts --algo fixed_window
//   npx tsx scripts/accuracy/boundary.ts --algo sliding_log --trials 5
//   npx tsx scripts/accuracy/boundary.ts --algos fixed_window,sliding_log --out results/accuracy.csv

import { redis } from '../../src/redisClient.js';
import {
  formatDuration,
  getNumber,
  getString,
  median,
  parseArgs,
  toCsvRow,
} from '../lib/cli.js';

interface GatewayConfig {
  limit: number;
  windowSeconds: number;
  ratePerSecond: number;
  burst: number;
  defaultAlgo: string;
  allowAlgoOverride: boolean;
}

interface Options {
  urls: string[];
  algos: string[];
  trials: number;
  concurrency: number;
  leadMs: number;
  postMs: number;
  out: string;
  json: boolean;
}

function readOptions(): Options {
  const args = parseArgs();
  const urls = getString(args, 'urls', 'http://127.0.0.1:3000')
    .split(',')
    .map((url) => url.trim().replace(/\/$/, ''))
    .filter(Boolean);

  return {
    urls,
    algos: getString(args, 'algos', getString(args, 'algo', 'fixed_window'))
      .split(',')
      .map((value) => value.trim())
      .filter(Boolean),
    trials: Math.max(1, getNumber(args, 'trials', 5)),
    // Enough parallelism to finish phase A well inside the lead window, but low
    // enough that the gateway is not saturated (saturation would distort the
    // phase timing this test depends on).
    concurrency: Math.max(1, getNumber(args, 'concurrency', 20)),
    leadMs: Math.max(50, getNumber(args, 'lead-ms', 500)),
    postMs: Math.max(50, getNumber(args, 'post-ms', 300)),
    out: getString(args, 'out', ''),
    json: args.flags.has('json'),
  };
}

const ALGOS = [
  'fixed_window',
  'token_bucket',
  'leaky_bucket',
  'sliding_log',
  'sliding_counter',
  'gcra',
] as const;

const WINDOW_BASED = new Set(['fixed_window', 'sliding_counter']);
const RATE_BASED = new Set(['token_bucket', 'leaky_bucket', 'gcra']);
// sliding_counter's `remaining` is a weighted estimate that changes as the
// previous window's weight decays, so it can legitimately repeat within a
// burst. Only exact integer counters are checked for duplicates.
const EXACT_REMAINING = new Set(['fixed_window', 'sliding_log']);

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));
}

// Read the Redis server clock. The Lua scripts use the same clock, so aligning
// to it avoids the sub-second error of the integer X-RateLimit-Reset header.
async function redisNowMs(): Promise<number> {
  const time = (await redis.time()) as unknown as [
    string | number,
    string | number,
  ];
  return Number(time[0]) * 1000 + Number(time[1]) / 1000;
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

interface PhaseResult {
  admitted: number;
  remainings: number[];
  startedAt: number;
  endedAt: number;
}

async function firePhase(
  url: string,
  algo: string,
  clientId: string,
  count: number,
  concurrency: number
): Promise<PhaseResult> {
  let next = 0;
  let admitted = 0;
  const remainings: number[] = [];
  const startedAt = await redisNowMs();

  const worker = async (): Promise<void> => {
    for (;;) {
      const index = next++;
      if (index >= count) return;

      const response = await fetch(`${url}/api/test`, {
        headers: { 'x-client-id': clientId, 'x-algorithm': algo },
      });
      const remaining = response.headers.get('x-ratelimit-remaining');
      if (response.status === 200) {
        admitted += 1;
        if (remaining !== null) remainings.push(Number(remaining));
      }
      await response.arrayBuffer();
    }
  };

  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  const endedAt = await redisNowMs();
  return { admitted, remainings, startedAt, endedAt };
}

// A duplicate `remaining` value inside one phase means two requests believed
// they consumed the same slot. Window-based algorithms have exact integer
// counters, so this must be zero; a non-zero value is an arithmetic/atomicity
// bug visible even when the admitted count looks plausible.
function duplicateRemainings(remainings: number[]): number {
  return remainings.length - new Set(remainings).size;
}

interface TrialResult {
  trial: number;
  phaseA: PhaseResult;
  phaseB: PhaseResult;
  totalAdmitted: number;
  allowance: number;
  excess: number;
  duplicateRemainings: number;
  boundaryCrossed: boolean;
  spanMs: number;
  verdict: string;
}

function classify(
  algo: string,
  limit: number,
  total: number,
  allowance: number,
  sinceBoundaryMs: number,
  windowMs: number
): { excess: number; verdict: string } {
  const tolerance = Math.max(2, Math.ceil(limit * 0.01));
  const excess = Math.max(0, total - limit - allowance);

  if (algo === 'fixed_window') {
    // Any excess here is the boundary flaw, not a race or approximation.
    return {
      excess,
      verdict: excess > tolerance ? 'WINDOW_BOUNDARY_FLAW' : 'PASS',
    };
  }

  if (algo === 'sliding_counter') {
    // The sliding-counter estimate is allowed to over-admit by roughly
    // limit * (time since window start) / window; larger than that is a bug.
    const expectedApprox =
      Math.ceil((limit * sinceBoundaryMs) / windowMs) + tolerance;
    if (excess > expectedApprox) return { excess, verdict: 'FAIL_ACCURACY' };
    return {
      excess,
      verdict: excess > tolerance ? 'APPROXIMATION_EXCESS' : 'PASS',
    };
  }

  return { excess, verdict: excess > tolerance ? 'FAIL_ACCURACY' : 'PASS' };
}

async function main(): Promise<void> {
  const opts = readOptions();
  const config = await fetchConfig(opts.urls[0]);
  if (!config) {
    console.error(
      `Could not read ${opts.urls[0]}/admin/config. ` +
        `Start the gateway with ENABLE_ADMIN=true (the default).`
    );
    process.exit(2);
  }
  if (!config.allowAlgoOverride) {
    console.error(
      'Gateway has ALLOW_ALGO_OVERRIDE=false, so X-Algorithm is ignored. ' +
        'Restart it with ALLOW_ALGO_OVERRIDE=true.'
    );
    process.exit(2);
  }

  const windowMs = config.windowSeconds * 1000;

  const runId = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
  const startedAt = Date.now();
  const allTrials: TrialResult[] = [];

  if (opts.out) {
    const fs = await import('node:fs');
    const path = await import('node:path');
    fs.mkdirSync(path.dirname(opts.out), { recursive: true });
    if (!fs.existsSync(opts.out)) {
      fs.writeFileSync(
        opts.out,
        'timestamp,algo,trial,limit,window_s,phase_a_admitted,phase_b_admitted,' +
          'total_admitted,allowance,excess,duplicate_remaining,boundary_crossed,' +
          'span_ms,verdict\n'
      );
    }
  }

  for (const algo of opts.algos) {
    if (!(ALGOS as readonly string[]).includes(algo)) {
      console.error(`Unknown algorithm: ${algo}`);
      process.exit(2);
    }

    // Verify the gateway really is serving this algorithm before measuring it.
    const probe = await fetch(`${opts.urls[0]}/api/test`, {
      headers: { 'x-client-id': `accuracy-probe-${runId}`, 'x-algorithm': algo },
    });
    const body = (await probe.json()) as { algorithm?: string };
    if (body.algorithm !== algo) {
      console.error(
        `Gateway is serving "${body.algorithm}" but "${algo}" was requested. ` +
          'Start it with ALLOW_ALGO_OVERRIDE=true.'
      );
      process.exit(2);
    }

    const limit = algo === 'gcra' ? config.burst : config.limit;
    const isWindow = WINDOW_BASED.has(algo);

    console.log(
      `\n${algo}: limit=${limit}, window=${config.windowSeconds}s, ` +
        `lead=${opts.leadMs}ms, post=${opts.postMs}ms, ` +
        `rate=${config.ratePerSecond}/s, trials=${opts.trials}`
    );

    for (let trial = 1; trial <= opts.trials; trial++) {
      const clientId = `accuracy-${algo}-${runId}-${trial}`;

      let boundary: number | null = null;
      let boundaryCrossed = false;

      if (isWindow) {
        // Wait until leadMs before the next window boundary, measured on the
        // same clock the Lua script uses.
        const now = await redisNowMs();
        boundary = (Math.floor(now / windowMs) + 1) * windowMs;
        if (boundary - now < opts.leadMs) boundary += windowMs;
        await sleep(boundary - now - opts.leadMs);
      }

      const phaseA = await firePhase(
        opts.urls[0],
        algo,
        clientId,
        limit,
        opts.concurrency
      );

      let phaseB: PhaseResult;
      let timingInvalid = false;

      if (isWindow && boundary !== null) {
        // Phase A must finish before the boundary, otherwise it has already
        // admitted requests into both windows and the trial cannot isolate the
        // boundary effect.
        timingInvalid = phaseA.endedAt >= boundary;
        await sleep(boundary + opts.postMs - (await redisNowMs()));
        phaseB = await firePhase(
          opts.urls[0],
          algo,
          clientId,
          limit,
          opts.concurrency
        );
        boundaryCrossed = !timingInvalid && phaseB.startedAt >= boundary;
        if (timingInvalid) {
          console.warn(
            `  trial ${trial}: phase A overran the boundary ` +
              `(ended ${Math.round(phaseA.endedAt - boundary)}ms late); ` +
              `marking INVALID_TIMING`
          );
        }
      } else {
        // No wall-clock boundary matters here: wait the same total gap so the
        // refill allowance is comparable with the window-based runs.
        await sleep(opts.leadMs + opts.postMs);
        phaseB = await firePhase(
          opts.urls[0],
          algo,
          clientId,
          limit,
          opts.concurrency
        );
      }

      const totalAdmitted = phaseA.admitted + phaseB.admitted;
      const spanMs = phaseB.endedAt - phaseA.startedAt;
      // Refill is bounded by the whole measured span, not by the intended gap:
      // phase A itself takes time, and rate-based limiters keep refilling
      // throughout it. Using the span is the correct physical upper bound.
      const allowance = RATE_BASED.has(algo)
        ? Math.floor(config.ratePerSecond * (spanMs / 1000))
        : 0;
      const sinceBoundaryMs =
        boundary !== null ? Math.max(0, phaseB.startedAt - boundary) : 0;
      const duplicates =
        (EXACT_REMAINING.has(algo)
          ? duplicateRemainings(phaseA.remainings) +
            duplicateRemainings(phaseB.remainings)
          : 0);
      const classified = classify(
        algo,
        limit,
        totalAdmitted,
        allowance,
        sinceBoundaryMs,
        windowMs
      );
      const excess = classified.excess;
      const verdict = timingInvalid ? 'INVALID_TIMING' : classified.verdict;

      const result: TrialResult = {
        trial,
        phaseA,
        phaseB,
        totalAdmitted,
        allowance,
        excess,
        duplicateRemainings: duplicates,
        boundaryCrossed,
        spanMs,
        verdict,
      };
      allTrials.push(result);

      console.log(
        `  trial ${trial}: A=${phaseA.admitted} B=${phaseB.admitted} ` +
          `total=${totalAdmitted} span=${spanMs.toFixed(0)}ms ` +
          `excess=${excess} dupRemaining=${duplicates} -> ${verdict}`
      );

      // Ledger an inaccurate trial immediately so a long run can be audited.
      if (opts.out) {
        const fs = await import('node:fs');
        fs.appendFileSync(
          opts.out,
          toCsvRow({
            timestamp: new Date().toISOString(),
            algo,
            trial,
            limit,
            window_s: config.windowSeconds,
            phase_a_admitted: phaseA.admitted,
            phase_b_admitted: phaseB.admitted,
            total_admitted: totalAdmitted,
            allowance,
            excess,
            duplicate_remaining: duplicates,
            boundary_crossed: boundaryCrossed,
            span_ms: Number(spanMs.toFixed(0)),
            verdict,
          })
        );
      }
    }
  }

  // --- Summary: one row per algorithm -------------------------------------
  const grouped = new Map<string, TrialResult[]>();
  let trialCursor = 0;
  for (const algo of opts.algos) {
    grouped.set(algo, allTrials.slice(trialCursor, trialCursor + opts.trials));
    trialCursor += opts.trials;
  }

  console.log('\n--- ACCURACY SUMMARY (window boundary) ---');
  console.log(
    'ALGORITHM'.padEnd(18) +
      'LIMIT'.padStart(7) +
      'ADMITTED'.padStart(10) +
      'EXCESS'.padStart(8) +
      'DUP_REM'.padStart(9) +
      '  VERDICT'
  );

  for (const algo of opts.algos) {
    const allRows = grouped.get(algo) ?? [];
    const rows = allRows.filter((row) => row.verdict !== 'INVALID_TIMING');
    const invalid = allRows.length - rows.length;
    const limit = algo === 'gcra' ? config.burst : config.limit;
    const totals = rows.map((row) => row.totalAdmitted).sort((a, b) => a - b);
    const maxExcess = rows.length
      ? Math.max(0, ...rows.map((row) => row.excess))
      : 0;
    const dup = rows.reduce((sum, row) => sum + row.duplicateRemainings, 0);
    const verdict =
      rows.length === 0
        ? 'INVALID_TIMING'
        : rows.some((row) => row.verdict === 'FAIL_ACCURACY')
          ? 'FAIL_ACCURACY'
          : rows.some((row) => row.verdict === 'WINDOW_BOUNDARY_FLAW')
            ? 'WINDOW_BOUNDARY_FLAW'
            : rows.some((row) => row.verdict === 'APPROXIMATION_EXCESS')
              ? 'APPROXIMATION_EXCESS'
              : 'PASS';

    console.log(
      algo.padEnd(18) +
        String(limit).padStart(7) +
        String(median(totals)).padStart(10) +
        String(maxExcess).padStart(8) +
        String(dup).padStart(9) +
        `  ${verdict}` +
        (invalid > 0 ? ` (${invalid} invalid timing)` : '')
    );
  }
  console.log('------------------------------------------');
  console.log(
    'WINDOW_BOUNDARY_FLAW = admitted ~2x limit inside one sliding window.\n' +
      'APPROXIMATION_EXCESS = sliding-counter estimate overshoots slightly.\n' +
      'PASS = admitted <= limit + refill allowance (+1% tolerance).'
  );
  console.log(`\nDone in ${formatDuration(Date.now() - startedAt)}`);

  await redis.quit();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
