import Fastify, { FastifyInstance } from 'fastify';
import { redis, loadLuaScripts, checkRateLimit } from './redisClient.js';
import {
  ALGORITHMS,
  BURST,
  LIMIT,
  RATE_PER_SECOND,
  RateLimitAlgorithm,
  WINDOW_SECONDS,
} from './limits.js';
import { profileRedisMemory } from './memoryProfiler.js';

const PORT = Number(process.env.PORT) || 3000;
const DEFAULT_ALGO = (process.env.ALGO as RateLimitAlgorithm | 'none') || 'token_bucket';
const ALLOW_ALGO_OVERRIDE = process.env.ALLOW_ALGO_OVERRIDE === 'true';
const ENABLE_ADMIN = process.env.ENABLE_ADMIN !== 'false';
const ADMIN_TOKEN = process.env.ADMIN_TOKEN;

const VALID_ALGOS = new Set<string>(ALGORITHMS);

// DISABLE ACCESS LOGGING DURING BENCHMARKS TO AVOID STDOUT I/O BOTTLENECKS
const app = Fastify({
  logger: process.env.ENABLE_LOGS === 'true',
});

// Returns null when the client asked for an algorithm that does not exist.
function resolveAlgorithm(
  rawHeader: string | undefined
): RateLimitAlgorithm | 'none' | null {
  if (!ALLOW_ALGO_OVERRIDE || !rawHeader) return DEFAULT_ALGO;
  if (rawHeader === 'none') return 'none';
  if (VALID_ALGOS.has(rawHeader)) return rawHeader as RateLimitAlgorithm;
  return null;
}

app.get('/health', async () => ({ status: 'ok' }));

// PRIMARY BENCHMARK TARGET ENDPOINT
app.get('/api/test', async (request, reply) => {
  const clientId =
    (request.headers['x-client-id'] as string | undefined) || request.ip;

  const algo = resolveAlgorithm(
    request.headers['x-algorithm'] as string | undefined
  );

  if (algo === null) {
    return reply.code(400).send({
      error: 'unknown_algorithm',
      algorithm: request.headers['x-algorithm'],
    });
  }

  // Baseline path: measures the framework and Redis-free ceiling. It emits the
  // same header set as the limiters (with zero values) so the only difference
  // between `none` and a limiter is the limiter's own work, not response size.
  if (algo === 'none') {
    reply.header('X-RateLimit-Limit', 0);
    reply.header('X-RateLimit-Remaining', 0);
    reply.header('X-RateLimit-Reset', 0);
    return reply.code(200).send({
      status: 'ok',
      algorithm: 'none',
      clientId,
    });
  }

  const result = await checkRateLimit(algo, clientId);

  // Every algorithm emits the same header set so response size is constant
  // across the comparison. Without this, GCRA would look faster purely because
  // it sends fewer bytes.
  reply.header('X-RateLimit-Limit', result.limit);
  reply.header('X-RateLimit-Remaining', result.remaining);
  reply.header('X-RateLimit-Reset', Math.ceil(result.resetAfterMs / 1000));

  if (!result.allowed) {
    reply.header('Retry-After', Math.max(1, Math.ceil(result.resetAfterMs / 1000)));
    return reply.code(429).send({
      status: 'rate_limited',
      algorithm: algo,
      clientId,
    });
  }

  return reply.code(200).send({
    status: 'ok',
    algorithm: algo,
    clientId,
  });
});

// ADMIN ENDPOINTS: required by the benchmark harness. Disable with
// ENABLE_ADMIN=false, and set ADMIN_TOKEN if the port is reachable at all.
async function registerAdmin(instance: FastifyInstance): Promise<void> {
  await instance.register(async (admin) => {
    admin.addHook('onRequest', async (request, reply) => {
      if (ADMIN_TOKEN && request.headers['x-admin-token'] !== ADMIN_TOKEN) {
        return reply.code(401).send({ error: 'unauthorized' });
      }
    });

    // EFFECTIVE CONFIGURATION: LETS THE HARNESS ASSERT WHAT IT IS MEASURING
    admin.get('/admin/config', async () => ({
      limit: LIMIT,
      windowSeconds: WINDOW_SECONDS,
      ratePerSecond: RATE_PER_SECOND,
      burst: BURST,
      defaultAlgo: DEFAULT_ALGO,
      allowAlgoOverride: ALLOW_ALGO_OVERRIDE,
      db: Number(process.env.REDIS_DB) || 0,
    }));

    // SNAPSHOT REDIS MEMORY FOOTPRINT AFTER A LOAD OR SEED RUN
    admin.get('/admin/memory', async (request, reply) => {
      const query = request.query as { pattern?: string; sample?: string };
      const report = await profileRedisMemory(
        query.pattern || 'rl:*',
        query.sample ? Number(query.sample) : undefined
      );
      return reply.send(report);
    });

    // FLUSH KEYS AND RELOAD LUA SCRIPTS BETWEEN BENCHMARK RUNS
    admin.post('/admin/reset', async (_request, reply) => {
      await redis.flushdb();
      await loadLuaScripts();
      return reply.send({ status: 'flushed_and_reloaded' });
    });
  });
}

async function start(): Promise<void> {
  try {
    await loadLuaScripts();
    if (ENABLE_ADMIN) await registerAdmin(app);
    await app.listen({ port: PORT, host: '0.0.0.0' });
    console.log(
      `Gateway listening on http://127.0.0.1:${PORT} [ALGO=${DEFAULT_ALGO}] [override=${ALLOW_ALGO_OVERRIDE}] [db=${process.env.REDIS_DB || 0}]`
    );
  } catch (err) {
    console.error('Failed to start gateway:', err);
    process.exit(1);
  }
}

async function shutdown(signal: string): Promise<void> {
  console.log(`Received ${signal}, shutting down.`);
  await app.close();
  await redis.quit();
  process.exit(0);
}

process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));

void start();
