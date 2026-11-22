import { redis } from './redisClient.js';

export interface MemoryReport {
  pattern: string;
  sampledKeys: number;
  totalKeyBytes: number;
  avgBytesPerKey: number;
  minBytesPerKey: number;
  maxBytesPerKey: number;
  redisUsedMemoryBytes: number;
  redisUsedMemoryHuman: string;
  redisRssBytes: number;
}

export async function profileRedisMemory(
  pattern = 'rl:*',
  maxKeysToMeasure = 200_000
): Promise<MemoryReport> {
  let cursor = '0';
  let sampledKeys = 0;
  let totalKeyBytes = 0;
  let minBytes = Number.POSITIVE_INFINITY;
  let maxBytes = 0;

  // ITERATE KEYSPACE NON-BLOCKINGLY VIA SCAN
  do {
    const [nextCursor, keys] = await redis.scan(
      cursor,
      'MATCH',
      pattern,
      'COUNT',
      1000
    );
    cursor = nextCursor;

    if (keys.length > 0) {
      const pipeline = redis.pipeline();
      for (const k of keys) {
        // SAMPLES 0 READS THE FULL DATA STRUCTURE SIZE WITHOUT SAMPLING APPROXIMATION
        pipeline.call('MEMORY', 'USAGE', k, 'SAMPLES', '0');
      }

      const results = await pipeline.exec();
      if (results) {
        for (const [err, bytes] of results) {
          if (!err && typeof bytes === 'number') {
            sampledKeys++;
            totalKeyBytes += bytes;
            if (bytes < minBytes) minBytes = bytes;
            if (bytes > maxBytes) maxBytes = bytes;
          }
        }
      }
    }

    if (sampledKeys >= maxKeysToMeasure) {
      break;
    }
  } while (cursor !== '0');

  // PARSE GLOBAL REDIS PROCESS MEMORY STATS
  const infoMemory = await redis.info('memory');
  const usedMemoryMatch = infoMemory.match(/used_memory:(\d+)/);
  const usedMemoryHumanMatch = infoMemory.match(/used_memory_human:([^\r\n]+)/);
  const rssMatch = infoMemory.match(/used_memory_rss:(\d+)/);

  return {
    pattern,
    sampledKeys,
    totalKeyBytes,
    avgBytesPerKey:
      sampledKeys > 0 ? Number((totalKeyBytes / sampledKeys).toFixed(2)) : 0,
    minBytesPerKey: sampledKeys > 0 ? minBytes : 0,
    maxBytesPerKey: maxBytes,
    redisUsedMemoryBytes: usedMemoryMatch ? Number(usedMemoryMatch[1]) : 0,
    redisUsedMemoryHuman: usedMemoryHumanMatch
      ? usedMemoryHumanMatch[1].trim()
      : '0B',
    redisRssBytes: rssMatch ? Number(rssMatch[1]) : 0,
  };
}

// ALLOW STANDALONE CLI EXECUTION: npx tsx src/memoryProfiler.ts [pattern]
const isDirectRun =
  process.argv[1] && process.argv[1].endsWith('memoryProfiler.ts');

if (isDirectRun) {
  (async () => {
    const pattern = process.argv[2] || 'rl:*';
    const report = await profileRedisMemory(pattern);
    console.table(report);
    await redis.quit();
  })();
}