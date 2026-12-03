import { redis } from './redisClient.js';

export interface MemoryReport {
  pattern: string;
  /** Total keys in the database (DBSIZE). Assumes a dedicated, flushed DB. */
  dbSize: number;
  /** Keys carrying a TTL. Real limiter keys always do. */
  expiresKeys: number;
  sampledKeys: number;
  sampleTarget: number;
  totalSampledBytes: number;
  avgBytesPerKey: number;
  medianBytesPerKey: number;
  p95BytesPerKey: number;
  minBytesPerKey: number;
  maxBytesPerKey: number;
  /** used_memory sampled immediately after the DB was flushed. */
  baselineUsedMemoryBytes: number;
  /** used_memory(after seeding) - baseline: the true keyspace footprint. */
  footprintBytes: number;
  footprintBytesPerKey: number;
  /**
   * MEMORY STATS dataset.bytes. Server-global and NOT attributable to a single
   * DB: it carries a fixed offset that makes dataset.bytes/keyCount wrong at
   * small populations. Kept for context only; use footprintBytesPerKey.
   */
  serverDatasetBytes: number;
  usedMemoryBytes: number;
  usedMemoryHuman: string;
  usedMemoryRssBytes: number;
  memFragmentationRatio: number;
  allocatorFragRatio: number;
}

function parseInfo(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of text.split(/\r?\n/)) {
    if (!line || line.startsWith('#')) continue;
    const idx = line.indexOf(':');
    if (idx === -1) continue;
    out[line.slice(0, idx)] = line.slice(idx + 1).trim();
  }
  return out;
}

function percentile(sorted: number[], q: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor(q * sorted.length));
  return sorted[idx];
}

function round(value: number, digits = 2): number {
  return Number(value.toFixed(digits));
}

async function readDatasetBytes(): Promise<number> {
  // MEMORY STATS returns a flat [name, value, name, value, ...] array.
  // Values may themselves be arrays (e.g. db.0), so scan pairs defensively.
  const stats = (await redis.call('MEMORY', 'STATS')) as unknown[];
  for (let i = 0; i + 1 < stats.length; i += 2) {
    if (stats[i] === 'dataset.bytes') return Number(stats[i + 1]);
  }
  return 0;
}

export async function profileRedisMemory(
  pattern = '*rl:*',
  sampleTarget = 10_000,
  baselineUsedMemoryBytes?: number
): Promise<MemoryReport> {
  const sample: number[] = [];
  let cursor = '0';

  // Sample a bounded number of keys with exact (SAMPLES 0) measurements.
  // SCAN order is hash-bucket order, which is uncorrelated with insertion
  // order, so the sample is effectively random for our purposes.
  do {
    const [nextCursor, keys] = await redis.scan(
      cursor,
      'MATCH',
      pattern,
      'COUNT',
      1000
    );
    cursor = nextCursor;

    if (keys.length > 0 && sample.length < sampleTarget) {
      const take = keys.slice(0, sampleTarget - sample.length);
      const pipeline = redis.pipeline();
      for (const key of take) {
        // SAMPLES 0 READS THE FULL DATA STRUCTURE SIZE WITHOUT APPROXIMATION
        pipeline.call('MEMORY', 'USAGE', key, 'SAMPLES', '0');
      }
      const results = await pipeline.exec();
      if (results) {
        for (const [err, bytes] of results) {
          if (!err && typeof bytes === 'number') sample.push(bytes);
        }
      }
    }
  } while (cursor !== '0' && sample.length < sampleTarget);

  sample.sort((a, b) => a - b);
  const totalSampledBytes = sample.reduce((sum, value) => sum + value, 0);
  const sampledKeys = sample.length;

  const infoMemory = parseInfo(await redis.info('memory'));
  // INFO keyspace looks like: db0:keys=100,expires=100,avg_ttl=0
  const keyspace = Object.values(parseInfo(await redis.info('keyspace')))[0] ?? '';
  const serverDatasetBytes = await readDatasetBytes();
  const dbSize = await redis.dbsize();
  const expiresMatch = keyspace.match(/expires=(\d+)/);
  const expiresKeys = expiresMatch ? Number(expiresMatch[1]) : 0;
  const usedMemoryBytes = Number(infoMemory['used_memory'] ?? 0);
  const baseline = baselineUsedMemoryBytes ?? usedMemoryBytes;
  const footprintBytes = Math.max(0, usedMemoryBytes - baseline);

  return {
    pattern,
    dbSize,
    expiresKeys,
    sampledKeys,
    sampleTarget,
    totalSampledBytes,
    avgBytesPerKey: sampledKeys > 0 ? round(totalSampledBytes / sampledKeys) : 0,
    medianBytesPerKey: round(percentile(sample, 0.5)),
    p95BytesPerKey: round(percentile(sample, 0.95)),
    minBytesPerKey: sampledKeys > 0 ? sample[0] : 0,
    maxBytesPerKey: sampledKeys > 0 ? sample[sampledKeys - 1] : 0,
    baselineUsedMemoryBytes: baseline,
    footprintBytes,
    footprintBytesPerKey: dbSize > 0 ? round(footprintBytes / dbSize) : 0,
    serverDatasetBytes,
    usedMemoryBytes,
    usedMemoryHuman: infoMemory['used_memory_human'] ?? '0B',
    usedMemoryRssBytes: Number(infoMemory['used_memory_rss'] ?? 0),
    memFragmentationRatio: Number(infoMemory['mem_fragmentation_ratio'] ?? 0),
    allocatorFragRatio: Number(infoMemory['allocator_frag_ratio'] ?? 0),
  };
}

// ALLOW STANDALONE CLI EXECUTION:
//   npx tsx src/memoryProfiler.ts [pattern] [sampleTarget]
const invoked = process.argv[1] ?? '';
const isDirectRun = /memoryProfiler\.(ts|js)$/.test(invoked);

if (isDirectRun) {
  (async () => {
    const pattern = process.argv[2] || '*rl:*';
    const sampleTarget = Number(process.argv[3]) || 10_000;
    const report = await profileRedisMemory(pattern, sampleTarget);
    console.table(report);
    await redis.quit();
  })();
}
