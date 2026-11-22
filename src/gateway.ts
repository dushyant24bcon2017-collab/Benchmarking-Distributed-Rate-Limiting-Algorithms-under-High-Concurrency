import Fastify from 'fastify';
import {
  redis,
  loadLuaScripts,
  checkRateLimit,
  RateLimitAlgorithm,
} from './redisClient.js';
import { profileRedisMemory } from './memoryProfiler.js';

const PORT = Number(process.env.PORT) || 3000;
const DEFAULT_ALGO = (process.env.ALGO as RateLimitAlgorithm) || 'token_bucket';

const VALID_ALGOS = new Set<RateLimitAlgorithm>([
  'fixed_window',
  'token_bucket',
  'sliding_log',
  'sliding_counter',
  'gcra',
]);

// DISABLE ACCESS LOGGING DURING BENCHMARKS TO AVOID STDOUT I/O BOTTLENECKS
const app = Fastify({
  logger: process.env.ENABLE_LOGS === 'true',
});

// PRIMARY BENCHMARK TARGET ENDPOINT
app.get('/api/test', async (request, reply) => {
  const clientId =
    (request.headers['x-client-id'] as string | undefined) || request.ip;

  const headerAlgo = request.headers['x-algorithm'] as
    | RateLimitAlgorithm
    | undefined;
  if ((headerAlgo as string) === 'none') {
  return reply.code(200).send({
    status: 'ok',
    algorithm: 'none',
    clientId,
  });
}
  const algo =
    headerAlgo && VALID_ALGOS.has(headerAlgo) ? headerAlgo : DEFAULT_ALGO;

  const result = await checkRateLimit(algo, clientId);

  if (!result.allowed) {
    if (algo === 'gcra') {
      reply.header('Retry-After', Math.ceil(result.metaValue / 1000));
    } else {
      reply.header('X-RateLimit-Remaining', 0);
    }

    return reply.code(429).send({
      status: 'rate_limited',
      algorithm: algo,
      clientId,
    });
  }

  if (algo !== 'gcra') {
    reply.header('X-RateLimit-Remaining', result.metaValue);
  }

  return reply.code(200).send({
    status: 'ok',
    algorithm: algo,
    clientId,
  });
});

// ADMIN ENDPOINT: SNAPSHOT REDIS MEMORY FOOTPRINT AFTER A LOAD RUN
app.get('/admin/memory', async (request, reply) => {
  const query = request.query as { pattern?: string };
  const report = await profileRedisMemory(query.pattern || 'rl:*');
  return reply.send(report);
});

// ADMIN ENDPOINT: FLUSH KEYS AND RELOAD LUA SCRIPTS BETWEEN BENCHMARKS
app.post('/admin/reset', async (_request, reply) => {
  await redis.flushdb();
  await loadLuaScripts();
  return reply.send({ status: 'flushed_and_reloaded' });
});

async function start(): Promise<void> {
  try {
    await loadLuaScripts();
    await app.listen({ port: PORT, host: '0.0.0.0' });
    console.log(
      `Gateway listening on http://localhost:${PORT} [ALGO=${DEFAULT_ALGO}]`
    );
  } catch (err) {
    console.error('Failed to start gateway:', err);
    process.exit(1);
  }
}

start();