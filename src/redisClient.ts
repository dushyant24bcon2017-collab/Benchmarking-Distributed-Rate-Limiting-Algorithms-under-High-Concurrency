import Redis from 'ioredis';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';

export type RateLimitAlgorithm =
  | 'fixed_window'
  | 'token_bucket'
  | 'sliding_log'
  | 'sliding_counter'
  | 'gcra';

export interface RateLimitResult {
  allowed: boolean;
  metaValue: number; // REMAINING TOKENS/REQUESTS, OR RETRY_AFTER_MS FOR GCRA
}

export const redis = new Redis({
  host: process.env.REDIS_HOST || '127.0.0.1',
  port: Number(process.env.REDIS_PORT) || 6379,
  maxRetriesPerRequest: 3,
  enableReadyCheck: true,
});

const LUA_DIR = path.resolve(process.cwd(), 'scripts', 'lua');

const SCRIPT_FILES: Record<RateLimitAlgorithm, string> = {
  fixed_window: 'fixed_window.lua',
  token_bucket: 'token_bucket.lua',
  sliding_log: 'sliding_log.lua',
  sliding_counter: 'sliding_counter.lua',
  gcra: 'gcra.lua',
};

const scriptSources = new Map<RateLimitAlgorithm, string>();
const scriptShas = new Map<RateLimitAlgorithm, string>();

// LOAD ALL LUA SCRIPTS INTO REDIS SCRIPT CACHE AT STARTUP
export async function loadLuaScripts(): Promise<void> {
  for (const [algo, filename] of Object.entries(SCRIPT_FILES) as [
    RateLimitAlgorithm,
    string,
  ][]) {
    const filePath = path.join(LUA_DIR, filename);
    const source = fs.readFileSync(filePath, 'utf8');
    scriptSources.set(algo, source);

    const sha = (await redis.script('LOAD', source)) as string;
    scriptShas.set(algo, sha);
  }
}

// EXECUTE THE SELECTED ALGORITHM ATOMICALLY VIA EVALSHA
export async function checkRateLimit(
  algo: RateLimitAlgorithm,
  clientId: string
): Promise<RateLimitResult> {
  const key = `rl:${algo}:${clientId}`;
  const args = buildScriptArgs(algo);

  let sha = scriptShas.get(algo);
  if (!sha) {
    await loadLuaScripts();
    sha = scriptShas.get(algo)!;
  }

  let rawResult: [number, number];

  try {
    rawResult = (await redis.evalsha(sha, 1, key, ...args)) as [number, number];
  } catch (err: unknown) {
    // RELOAD SCRIPT AUTOMATICALLY IF FLUSHALL / SCRIPT FLUSH WAS CALLED
    if (err instanceof Error && err.message.includes('NOSCRIPT')) {
      const source = scriptSources.get(algo)!;
      const reloadedSha = (await redis.script('LOAD', source)) as string;
      scriptShas.set(algo, reloadedSha);
      rawResult = (await redis.evalsha(reloadedSha, 1, key, ...args)) as [
        number,
        number,
      ];
    } else {
      throw err;
    }
  }

  return {
    allowed: Number(rawResult[0]) === 1,
    metaValue: Number(rawResult[1] ?? 0),
  };
}

// MAP EACH ALGORITHM TO THE EXACT ARGV ORDER EXPECTED BY ITS LUA SCRIPT
// ALL CONFIGURED FOR AN EQUIVALENT STEADY-STATE BUDGET OF 100 REQ / 10 SEC (10 RPS)
function buildScriptArgs(algo: RateLimitAlgorithm): (string | number)[] {
  switch (algo) {
    case 'fixed_window':
      // ARGV[1] = LIMIT, ARGV[2] = WINDOW_SECONDS
      return [100, 10];

    case 'token_bucket':
      // ARGV[1] = CAPACITY, ARGV[2] = REFILL_RATE (TOKENS/SEC), ARGV[3] = REQUESTED
      return [100, 10, 1];

    case 'sliding_log':
      // ARGV[1] = LIMIT, ARGV[2] = WINDOW_MS, ARGV[3] = UNIQUE_REQUEST_ID
      return [100, 10000, crypto.randomUUID()];

    case 'sliding_counter':
      // ARGV[1] = LIMIT, ARGV[2] = WINDOW_SECONDS
      return [100, 10];

    case 'gcra':
      // ARGV[1] = RATE, ARGV[2] = PERIOD_SECONDS, ARGV[3] = BURST
      return [10, 1, 100];
  }
}