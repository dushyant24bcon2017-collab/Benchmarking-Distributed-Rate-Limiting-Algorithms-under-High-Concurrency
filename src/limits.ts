// Single source of truth for algorithm parameters and key naming.
// The gateway, the seeder and the benchmark harness all read from here so a
// seeded keyspace is guaranteed to match the keys the Lua scripts address.

export type RateLimitAlgorithm =
  | 'fixed_window'
  | 'token_bucket'
  | 'leaky_bucket'
  | 'sliding_log'
  | 'sliding_counter'
  | 'gcra';

export const ALGORITHMS: readonly RateLimitAlgorithm[] = [
  'fixed_window',
  'token_bucket',
  'leaky_bucket',
  'sliding_log',
  'sliding_counter',
  'gcra',
] as const;

function envNumber(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return fallback;
  const parsed = Number(raw);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

export const LIMIT = envNumber('LIMIT', 100);
export const WINDOW_SECONDS = envNumber('WINDOW_SECONDS', 10);
export const RATE_PER_SECOND = envNumber('RATE', LIMIT / WINDOW_SECONDS);
export const BURST = envNumber('BURST', LIMIT);

// A process-scoped tag plus a monotonic counter. Together with the server
// timestamp produced inside the Lua script this gives a unique sorted-set
// member without paying for a CSPRNG on every request.
const PROCESS_TAG = Math.floor(Math.random() * 1_000_000);
let memberSequence = 0;

function nextMemberId(): string {
  memberSequence = (memberSequence + 1) % 1_000_000_000;
  return `${PROCESS_TAG}-${memberSequence}`;
}

export function buildScriptArgs(algo: RateLimitAlgorithm): (string | number)[] {
  switch (algo) {
    case 'fixed_window':
      return [LIMIT, WINDOW_SECONDS];
    case 'token_bucket':
      return [LIMIT, RATE_PER_SECOND, 1];
    case 'leaky_bucket':
      return [LIMIT, RATE_PER_SECOND, 1];
    case 'sliding_log':
      return [LIMIT, WINDOW_SECONDS * 1000, nextMemberId()];
    case 'sliding_counter':
      return [LIMIT, WINDOW_SECONDS];
    case 'gcra':
      return [RATE_PER_SECOND, 1, BURST];
  }
}

export function keyFor(algo: RateLimitAlgorithm, clientId: string): string {
  return `rl:${algo}:${clientId}`;
}

// MATCH pattern covering every key an algorithm can create.
// sliding_counter wraps its keys in a cluster hash tag ({rl:...}:window), so a
// leading `rl:` pattern would miss them entirely.
export function keyPatternFor(algo: RateLimitAlgorithm): string {
  return algo === 'sliding_counter' ? '*rl:sliding_counter:*' : `rl:${algo}:*`;
}

export function windowIdAt(
  nowSeconds: number,
  windowSeconds: number = WINDOW_SECONDS
): number {
  return Math.floor(nowSeconds / windowSeconds);
}

// Mirrors `base_key .. ':' .. window_id` in fixedwindowcounter.lua.
export function fixedWindowKey(
  clientId: string,
  nowSeconds: number,
  windowSeconds: number = WINDOW_SECONDS
): string {
  return `${keyFor('fixed_window', clientId)}:${windowIdAt(nowSeconds, windowSeconds)}`;
}

// Mirrors `'{' .. base_key .. '}:' .. window` in slidingwindowcounter.lua.
export function slidingCounterKeys(
  clientId: string,
  nowSeconds: number,
  windowSeconds: number = WINDOW_SECONDS
): { current: string; previous: string } {
  const currentWindow = windowIdAt(nowSeconds, windowSeconds);
  const base = keyFor('sliding_counter', clientId);
  return {
    current: `{${base}}:${currentWindow}`,
    previous: `{${base}}:${currentWindow - 1}`,
  };
}
