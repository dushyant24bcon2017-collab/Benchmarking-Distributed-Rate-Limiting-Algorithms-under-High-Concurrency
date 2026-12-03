import Redis from 'ioredis';
import fs from 'node:fs';
import path from 'node:path';
import {
  buildScriptArgs,
  keyFor,
  RateLimitAlgorithm,
} from './limits.js';

export type { RateLimitAlgorithm };

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  limit: number;
  resetAfterMs: number;
}

export const redis = new Redis({
  host: process.env.REDIS_HOST || '127.0.0.1',
  port: Number(process.env.REDIS_PORT) || 6379,
  db: Number(process.env.REDIS_DB) || 0,
  maxRetriesPerRequest: 3,
  enableReadyCheck: true,
  // Off by default: auto-pipelining changes the latency profile, so it is an
  // explicit experimental knob rather than a silent optimisation.
  enableAutoPipelining: process.env.AUTO_PIPELINE === 'true',
});

// Resolved relative to this module so the process can be started from any
// working directory. Works from both src/ (tsx) and dist/ (compiled).
const LUA_DIR = path.resolve(__dirname, '..', 'scripts', 'lua');

const SCRIPT_FILES: Record<RateLimitAlgorithm, string> = {
  fixed_window: 'fixedwindowcounter.lua',
  token_bucket: 'tokenbucket.lua',
  leaky_bucket: 'leakybucket.lua',
  sliding_log: 'slidingwindowlog.lua',
  sliding_counter: 'slidingwindowcounter.lua',
  gcra: 'gcra.lua',
};

const scriptSources = new Map<RateLimitAlgorithm, string>();
const scriptShas = new Map<RateLimitAlgorithm, string>();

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

async function evalScript(
  sha: string,
  key: string,
  args: (string | number)[]
): Promise<number[]> {
  return (await redis.evalsha(sha, 1, key, ...args)) as number[];
}

export async function checkRateLimit(
  algo: RateLimitAlgorithm,
  clientId: string
): Promise<RateLimitResult> {
  const key = keyFor(algo, clientId);
  const args = buildScriptArgs(algo);

  let sha = scriptShas.get(algo);
  if (!sha) {
    await loadLuaScripts();
    sha = scriptShas.get(algo)!;
  }

  let rawResult: number[];
  try {
    rawResult = await evalScript(sha, key, args);
  } catch (err: unknown) {
    if (err instanceof Error && err.message.includes('NOSCRIPT')) {
      // Redis restarted or SCRIPT FLUSH ran: reload once and retry.
      const source = scriptSources.get(algo)!;
      const reloadedSha = (await redis.script('LOAD', source)) as string;
      scriptShas.set(algo, reloadedSha);
      rawResult = await evalScript(reloadedSha, key, args);
    } else {
      throw err;
    }
  }

  return {
    allowed: Number(rawResult[0]) === 1,
    remaining: Number(rawResult[1] ?? 0),
    limit: Number(rawResult[2] ?? 0),
    resetAfterMs: Number(rawResult[3] ?? 0),
  };
}
