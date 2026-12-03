// Memory-footprint matrix: bytes per client as the key population grows.
//
// Each cell flushes the DB, seeds a realistic steady-state keyspace directly
// (bypassing HTTP), then samples exact MEMORY USAGE values plus MEMORY STATS.
//
// A calibration pass at 2k keys projects the footprint of each population and
// skips cells that would exceed the memory budget. That is how the 10M point is
// handled for sliding_log: measured up to the largest affordable N and
// reported as skipped beyond it, rather than OOM-ing the machine.
//
//   npx tsx scripts/bench/runMemory.ts
//   npx tsx scripts/bench/runMemory.ts --populations 10000,100000,1000000 \
//       --algos fixed_window,sliding_log --out results/memory.csv
//   npx tsx scripts/bench/runMemory.ts --algos sliding_log --limits 10,100,1000

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { ALGORITHMS, LIMIT, RateLimitAlgorithm, keyPatternFor } from '../../src/limits.js';
import { profileRedisMemory } from '../../src/memoryProfiler.js';
import { redis } from '../../src/redisClient.js';
import { seedKeyspace } from '../seed/seedMemory.js';
import {
  formatDuration,
  getNumber,
  getNumberList,
  getString,
  parseArgs,
  toCsvRow,
} from '../lib/cli.js';

interface Options {
  algos: RateLimitAlgorithm[];
  populations: number[];
  limits: number[];
  occupancy: number;
  ttlSeconds: number;
  sampleTarget: number;
  budgetRatio: number;
  calibrationKeys: number;
  out: string;
  keep: boolean;
  batchSize: number;
}

function readOptions(): Options {
  const args = parseArgs();
  const algos = getString(args, 'algos', ALGORITHMS.join(','))
    .split(',')
    .map((value) => value.trim())
    .filter((value): value is RateLimitAlgorithm =>
      (ALGORITHMS as readonly string[]).includes(value)
    );

  return {
    algos,
    populations: getNumberList(args, 'populations', [
      10_000,
      100_000,
      1_000_000,
      10_000_000,
    ]).map((value) => Math.floor(value)),
    limits: getNumberList(args, 'limits', [LIMIT]).map((value) =>
      Math.floor(value)
    ),
    occupancy: getNumber(args, 'occupancy', 1),
    ttlSeconds: getNumber(args, 'ttl', 86_400),
    sampleTarget: getNumber(args, 'sample', 10_000),
    budgetRatio: getNumber(args, 'budget-ratio', 0.6),
    calibrationKeys: getNumber(args, 'calibration-keys', 2_000),
    out: getString(args, 'out', path.join('results', 'memory.csv')),
    keep: args.flags.has('keep'),
    batchSize: getNumber(args, 'batch', 5_000),
  };
}

const CSV_HEADER = [
  'timestamp',
  'algo',
  'limit',
  'population',
  'occupancy',
  'status',
  'seeded_keys',
  'db_size',
  'sampled_keys',
  'avg_bytes_per_key',
  'median_bytes_per_key',
  'p95_bytes_per_key',
  'min_bytes_per_key',
  'max_bytes_per_key',
  'baseline_used_memory_bytes',
  'footprint_bytes',
  'footprint_bytes_per_key',
  'footprint_bytes_per_client',
  'keys_per_client',
  'server_dataset_bytes',
  'used_memory_bytes',
  'expires_keys',
  'mem_fragmentation_ratio',
  'allocator_frag_ratio',
  'seed_elapsed_ms',
  'note',
];

async function checkRedisConfig(): Promise<string> {
  try {
    const raw = (await redis.call('CONFIG', 'GET', 'maxmemory')) as string[];
    const maxmemory = Number(raw?.[1] ?? 0);
    if (maxmemory > 0) {
      return `WARNING: maxmemory=${maxmemory} is set; eviction will corrupt the measurement.`;
    }
  } catch {
    // CONFIG may be disabled on managed Redis; not fatal.
  }
  return '';
}

async function main(): Promise<void> {
  const opts = readOptions();
  fs.mkdirSync(path.dirname(opts.out), { recursive: true });

  if (!fs.existsSync(opts.out)) {
    fs.writeFileSync(opts.out, CSV_HEADER.join(',') + '\n');
  }

  const warning = await checkRedisConfig();
  if (warning) console.warn(warning);

  const budgetBytes = os.totalmem() * opts.budgetRatio;
  console.log(
    `Memory matrix: algos=[${opts.algos.join(', ')}] ` +
      `populations=[${opts.populations.map((n) => n.toLocaleString('en-US')).join(', ')}] ` +
      `budget=${(budgetBytes / 1e9).toFixed(1)}GB -> ${opts.out}`
  );

  const startedAt = Date.now();
  let cells = 0;

  for (const algo of opts.algos) {
    for (const limit of opts.limits) {
      // --- Calibration: seed a small keyspace, measure, project. -----------
      const calibrationSeed = await seedKeyspace({
        algo,
        keys: opts.calibrationKeys,
        limit,
        occupancy: opts.occupancy,
        ttlSeconds: opts.ttlSeconds,
        batchSize: opts.batchSize,
        flush: true,
      });
      const calibration = await profileRedisMemory(
        keyPatternFor(algo),
        Math.min(opts.sampleTarget, opts.calibrationKeys),
        calibrationSeed.baselineUsedMemoryBytes
      );
      // Footprint delta is the reliable cost; MEMORY USAGE alone excludes
      // dict/expires overhead, and MEMORY STATS dataset.bytes has a fixed
      // offset that distorts small populations.
      //
      // The population axis counts *clients*, not Redis keys: sliding_counter
      // stores two keys per client. Calibrate per client, then project, or the
      // projection for multi-key algorithms is wrong by the key multiplier.
      const calibrationBytesPerClient =
        calibrationSeed.keys > 0
          ? calibration.footprintBytes / calibrationSeed.keys
          : calibration.avgBytesPerKey;
      const bytesPerKey = calibrationBytesPerClient;

      console.log(
        `\n${algo} (limit=${limit}): ~${bytesPerKey.toFixed(1)} B/client ` +
          `at N=${opts.calibrationKeys.toLocaleString('en-US')} ` +
          `(${calibration.avgBytesPerKey.toFixed(1)} B/key data)`
      );

      for (const population of opts.populations) {
        cells += 1;
        const projectedBytes = bytesPerKey * population;

        if (projectedBytes > budgetBytes) {
          const note =
            `projected ${(projectedBytes / 1e9).toFixed(1)}GB > ` +
            `budget ${(budgetBytes / 1e9).toFixed(1)}GB`;
          console.log(`  N=${population.toLocaleString('en-US')}: SKIP (${note})`);
          fs.appendFileSync(
            opts.out,
            toCsvRow({
              timestamp: new Date().toISOString(),
              algo,
              limit,
              population,
              occupancy: opts.occupancy,
              status: 'skipped_projected_oom',
              note,
            })
          );
          continue;
        }

        const seed = await seedKeyspace({
          algo,
          keys: population,
          limit,
          occupancy: opts.occupancy,
          ttlSeconds: opts.ttlSeconds,
          batchSize: opts.batchSize,
          flush: true,
        });
        const report = await profileRedisMemory(
          keyPatternFor(algo),
          opts.sampleTarget,
          seed.baselineUsedMemoryBytes
        );

        const footprintPerClient =
          seed.keys > 0 ? report.footprintBytes / seed.keys : 0;
        const keysPerClient = seed.keys > 0 ? report.dbSize / seed.keys : 0;

        fs.appendFileSync(
          opts.out,
          toCsvRow({
            timestamp: new Date().toISOString(),
            algo,
            limit,
            population,
            occupancy: opts.occupancy,
            status: 'ok',
            seeded_keys: seed.keys,
            db_size: report.dbSize,
            sampled_keys: report.sampledKeys,
            avg_bytes_per_key: report.avgBytesPerKey,
            median_bytes_per_key: report.medianBytesPerKey,
            p95_bytes_per_key: report.p95BytesPerKey,
            min_bytes_per_key: report.minBytesPerKey,
            max_bytes_per_key: report.maxBytesPerKey,
            baseline_used_memory_bytes: report.baselineUsedMemoryBytes,
            footprint_bytes: report.footprintBytes,
            footprint_bytes_per_key: report.footprintBytesPerKey,
            footprint_bytes_per_client: Number(footprintPerClient.toFixed(2)),
            keys_per_client: Number(keysPerClient.toFixed(3)),
            server_dataset_bytes: report.serverDatasetBytes,
            used_memory_bytes: report.usedMemoryBytes,
            expires_keys: report.expiresKeys,
            mem_fragmentation_ratio: report.memFragmentationRatio,
            allocator_frag_ratio: report.allocatorFragRatio,
            seed_elapsed_ms: seed.elapsedMs,
            note: '',
          })
        );

        console.log(
          `  N=${population.toLocaleString('en-US')}: ` +
            `${footprintPerClient.toFixed(1)} B/client footprint, ` +
            `${report.avgBytesPerKey.toFixed(1)} B/key data, ` +
            `total=${(report.footprintBytes / 1e6).toFixed(2)}MB, ` +
            `seed=${formatDuration(seed.elapsedMs)}`
        );
      }
    }
  }

  if (!opts.keep) await redis.flushdb();

  console.log(
    `\nDone: ${cells} cells in ${formatDuration(Date.now() - startedAt)} -> ${opts.out}`
  );
  await redis.quit();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
