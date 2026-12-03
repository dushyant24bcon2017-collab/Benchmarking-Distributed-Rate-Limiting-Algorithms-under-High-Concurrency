// Direct keyspace seeder for the memory-footprint experiment.
//
// Populating 1M-10M keys through the HTTP gateway is infeasible (tens of
// minutes per cell, plus birthday collisions), so this bypasses Fastify and
// writes the exact key shapes the Lua scripts address, directly via pipelines.
//
// The seeded state is *representative of steady state*: an empty token bucket
// hash would measure the wrong thing, so every algorithm is seeded at a
// configurable fraction of consumed budget.
//
//   npx tsx scripts/seed/seedMemory.ts --algo token_bucket --keys 1000000
//   npx tsx scripts/seed/seedMemory.ts --algo sliding_log --keys 100000 --limit 1000 --occupancy 1

import {
  LIMIT,
  RateLimitAlgorithm,
  WINDOW_SECONDS,
  fixedWindowKey,
  keyFor,
  slidingCounterKeys,
} from '../../src/limits.js';
import { redis } from '../../src/redisClient.js';
import { getNumber, getString, parseArgs } from '../lib/cli.js';

export interface SeedOptions {
  algo: RateLimitAlgorithm;
  keys: number;
  /** Budget size used to shape per-key state. Defaults to LIMIT. */
  limit?: number;
  /** Fraction of budget already consumed, 0..1. Defaults to 1 (saturated). */
  occupancy?: number;
  /** Long TTL so nothing expires while the population is being measured. */
  ttlSeconds?: number;
  batchSize?: number;
  clientPrefix?: string;
  flush?: boolean;
  verbose?: boolean;
}

export interface SeedResult {
  algo: RateLimitAlgorithm;
  keys: number;
  limit: number;
  occupancy: number;
  commands: number;
  elapsedMs: number;
  /** used_memory captured right after the flush, before any key was written. */
  baselineUsedMemoryBytes: number;
}

async function readUsedMemoryBytes(): Promise<number> {
  const info = await redis.info('memory');
  return Number(info.match(/used_memory:(\d+)/)?.[1] ?? 0);
}

export async function seedKeyspace(opts: SeedOptions): Promise<SeedResult> {
  const algo = opts.algo;
  const keys = Math.max(1, Math.floor(opts.keys));
  const limit = Math.max(1, Math.floor(opts.limit ?? LIMIT));
  const occupancy = Math.min(1, Math.max(0, opts.occupancy ?? 1));
  const ttlSeconds = Math.max(1, Math.floor(opts.ttlSeconds ?? 86_400));
  const batchSize = Math.max(1, Math.floor(opts.batchSize ?? 5_000));
  const prefix = opts.clientPrefix ?? 'client_';

  if (opts.flush) await redis.flushdb();

  // Capture the post-flush baseline so the profiler can report the true
  // footprint of the keyspace instead of a server-global dataset figure.
  const baselineUsedMemoryBytes = await readUsedMemoryBytes();

  const nowMs = Date.now();
  const nowSeconds = nowMs / 1000;
  const nowMicros = Math.round(nowMs * 1000);
  const windowMicros = WINDOW_SECONDS * 1_000_000;
  const consumed = Math.round(occupancy * limit);

  let pipeline = redis.pipeline();
  let queued = 0;
  let commands = 0;
  const startedAt = Date.now();

  const flushBatch = async (): Promise<void> => {
    if (queued === 0) return;
    const results = await pipeline.exec();
    if (results) {
      for (const [err] of results) {
        if (err) throw err;
      }
    }
    commands += queued;
    queued = 0;
    pipeline = redis.pipeline();
  };

  for (let i = 1; i <= keys; i++) {
    const clientId = `${prefix}${i}`;

    switch (algo) {
      case 'fixed_window': {
        // Fixed windows use one key per client per window.
        const key = fixedWindowKey(clientId, nowSeconds);
        pipeline.set(key, String(consumed), 'EX', ttlSeconds);
        queued += 1;
        break;
      }

      case 'token_bucket': {
        // occupancy = consumed, so remaining tokens = (1 - occupancy) * limit.
        const key = keyFor(algo, clientId);
        const tokens = (1 - occupancy) * limit;
        pipeline.hset(
          key,
          'tokens',
          String(tokens),
          'last_refill',
          String(nowSeconds)
        );
        pipeline.expire(key, ttlSeconds);
        queued += 2;
        break;
      }

      case 'leaky_bucket': {
        const key = keyFor(algo, clientId);
        pipeline.hset(
          key,
          'water',
          String(occupancy * limit),
          'last_leak',
          String(nowSeconds)
        );
        pipeline.expire(key, ttlSeconds);
        queued += 2;
        break;
      }

      case 'sliding_counter': {
        // Two physical keys per client: current and previous window.
        const { current, previous } = slidingCounterKeys(clientId, nowSeconds);
        pipeline.set(current, String(consumed), 'EX', ttlSeconds);
        pipeline.set(previous, String(consumed), 'EX', ttlSeconds);
        queued += 2;
        break;
      }

      case 'sliding_log': {
        // Memory is a function of members in the window, so seed exactly
        // `consumed` members spread across the last window.
        const key = keyFor(algo, clientId);
        if (consumed > 0) {
          const flat: (string | number)[] = [];
          for (let m = 0; m < consumed; m++) {
            const offset = Math.floor(
              ((m + 1) / (consumed + 1)) * windowMicros
            );
            const score = nowMicros - windowMicros + offset;
            flat.push(score, `${score}:seed-${i}-${m}`);
          }
          pipeline.zadd(key, ...flat);
        }
        pipeline.expire(key, ttlSeconds);
        queued += consumed > 0 ? 2 : 1;
        break;
      }

      case 'gcra': {
        // TAT encodes how far ahead the client is. occupancy = 1 puts the
        // client exactly at the burst tolerance limit.
        const key = keyFor(algo, clientId);
        const rate = limit / WINDOW_SECONDS;
        const emissionInterval = 1_000_000 / rate;
        const delayTolerance = emissionInterval * (limit - 1);
        const tat = Math.round(nowMicros + occupancy * delayTolerance);
        pipeline.set(key, String(tat), 'EX', ttlSeconds);
        queued += 1;
        break;
      }
    }

    if (queued >= batchSize) {
      await flushBatch();
      if (opts.verbose && i % (batchSize * 20) === 0) {
        const elapsed = Date.now() - startedAt;
        const rate = i / Math.max(0.001, elapsed / 1000);
        console.log(
          `  seeded ${i.toLocaleString('en-US')} / ${keys.toLocaleString('en-US')} ` +
            `(${rate.toFixed(0)} keys/s)`
        );
      }
    }
  }

  await flushBatch();

  return {
    algo,
    keys,
    limit,
    occupancy,
    commands,
    elapsedMs: Date.now() - startedAt,
    baselineUsedMemoryBytes,
  };
}

async function main(): Promise<void> {
  const args = parseArgs();
  const algo = getString(args, 'algo', 'token_bucket') as RateLimitAlgorithm;
  const keys = getNumber(args, 'keys', 100_000);
  const limit = getNumber(args, 'limit', LIMIT);
  const occupancy = getNumber(args, 'occupancy', 1);
  const ttlSeconds = getNumber(args, 'ttl', 86_400);
  const batchSize = getNumber(args, 'batch', 5_000);
  const prefix = getString(args, 'prefix', 'client_');

  console.log(
    `Seeding ${keys.toLocaleString('en-US')} keys for ${algo} ` +
      `(limit=${limit}, occupancy=${occupancy}, db=${process.env.REDIS_DB || 0})`
  );

  const result = await seedKeyspace({
    algo,
    keys,
    limit,
    occupancy,
    ttlSeconds,
    batchSize,
    clientPrefix: prefix,
    flush: args.flags.has('flush') || args.flags.has('no-keep'),
    verbose: true,
  });

  console.log(
    `Done: ${result.keys.toLocaleString('en-US')} keys, ` +
      `${result.commands.toLocaleString('en-US')} commands in ` +
      `${(result.elapsedMs / 1000).toFixed(1)}s`
  );

  await redis.quit();
}

const invoked = process.argv[1] ?? '';
if (/seedMemory\.(ts|js)$/.test(invoked)) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
