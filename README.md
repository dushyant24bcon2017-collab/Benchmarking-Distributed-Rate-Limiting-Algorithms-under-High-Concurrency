# Benchmarking Redis-Backed Rate Limiting Algorithms

A measurement harness for comparing six rate limiting algorithms implemented as
atomic Redis Lua scripts. It measures three things, each with its own
experiment:

1. **Rate-enforcement accuracy** — two complementary tests:
   - *Atomicity*: under arbitrary concurrency, does the limiter admit more
     than its own time-based budget allows?
   - *Boundary accuracy*: across a window rollover, does the algorithm enforce
     the limit over a true sliding window? Fixed-window counters admit ~2× the
     limit; a sliding log admits exactly the limit.
2. **Memory footprint** — bytes per client as the key population grows from
   10k to 100k to 1M (with 10M projected for the O(limit) algorithm).
3. **Latency overhead** — p50/p95/p99/p99.9 relative to a no-limiter baseline,
   at a fixed offered rate.

## Algorithms

| Name | Redis type | State per client | Redis commands per request |
|---|---|---|---|
| `fixed_window` | string | counter per window | 3–4 |
| `token_bucket` | hash (2 fields) | tokens, last refill | 4 |
| `leaky_bucket` | hash (2 fields) | water, last leak | 4 |
| `sliding_log` | sorted set | one member per request in window | 4–5 |
| `sliding_counter` | 2 × string | current + previous window count | 4–5 |
| `gcra` | string | theoretical arrival time | 3 |

> **Note on `token_bucket` vs `leaky_bucket`.** The policing leaky bucket is
> algebraically equivalent to a token bucket with the same capacity and rate
> (`water = capacity − tokens`). They are both included deliberately: the
> harness should report them as statistically indistinguishable, which validates
> that the measurement is sensitive enough to be trusted elsewhere. If they
> differ materially, something is wrong with the setup.

## Layout

```
src/
  limits.ts          parameters + key naming (single source of truth)
  redisClient.ts     connection, script loading, EVALSHA with NOSCRIPT retry
  gateway.ts         Fastify gateway, uniform response headers, admin endpoints
  memoryProfiler.ts  sampled MEMORY USAGE + MEMORY STATS
scripts/
  lua/               the six limiters
  wrk/               uniform and Zipfian load generators
  seed/seedMemory.ts direct keyspace seeder (bypasses HTTP)
  atomicity/burst.ts concurrency burst test + racy control
  accuracy/boundary.ts window-boundary over-admission + math check
  bench/runMemory.ts memory matrix runner
  bench/runLatency.ts wrk2 latency matrix runner
  lib/cli.ts         shared argv/CSV helpers
docker/redis.conf    benchmark Redis configuration (no persistence, no eviction)
```

## Quick start

```bash
npm install

# Benchmark Redis: no persistence, no eviction, no defrag.
docker compose up -d

# Gateway must allow per-request algorithm selection for the harness.
ALLOW_ALGO_OVERRIDE=true REDIS_DB=15 npm run dev
```

Use a **dedicated Redis DB** (`REDIS_DB`) because `/admin/reset` calls
`FLUSHDB`. Never point this at a database with real data.

Copy `.env.example` to `.env` and adjust. Parameters are shared by the gateway
and the seeder via `LIMIT`, `WINDOW_SECONDS`, `RATE` and `BURST`.

## Experiment 1a — Atomicity (concurrency)

Fires `limit + extra` concurrent requests at a fresh key, repeated over many
trials, and counts admissions. The expected admission is **not** simply
`limit`:

- `token_bucket`, `leaky_bucket` and `gcra` refill continuously, so a burst that
  takes 200 ms legitimately admits `rate × 0.2` extra requests. The harness
  reads the gateway's real parameters from `/admin/config` and computes the
  allowance from the measured burst duration.
- `fixed_window` can admit up to `2 × limit` if a trial straddles a window
  boundary. Such trials are detected from the `X-RateLimit-Reset` header and
  excluded here — the boundary effect is measured separately in Experiment 1b.

```bash
# Correct implementation: expect PASS, 0 over-admission beyond the allowance.
npm run atomicity -- --algo token_bucket --concurrency 200 --trials 20

# Deliberately racy control (application-level GET/compare/INCR, no Lua):
# expect over-admission, which proves the metric detects the bug.
npm run atomicity -- --mode racy --concurrency 200 --trials 20

# Distributed: two gateway processes, one Redis.
PORT=3000 ALLOW_ALGO_OVERRIDE=true npm run dev &
PORT=3001 ALLOW_ALGO_OVERRIDE=true npm run dev &
npm run atomicity -- --urls http://127.0.0.1:3000,http://127.0.0.1:3001 --concurrency 200
```

Sweep `--concurrency` over `{1, 10, 100, 1000}` and plot over-admission against
concurrency. The racy control should rise with concurrency; the Lua
implementations should stay flat at zero.

## Experiment 1b — Accuracy (window boundary and math flaws)

Atomicity says "no race lets extra requests through." Accuracy asks a different
question: **does the algorithm enforce the intended limit over any rolling
window of length W?**

A fixed-window counter does not. It resets at the wall-clock boundary, so
`limit` requests just before the boundary and `limit` just after both fall
inside one W-second span: 2× the limit, with no race and no bug — it is the
algorithm's design. This experiment aligns two bursts to a real window boundary
using Redis `TIME` (the same clock the Lua scripts use) and reports the
admission count within one span shorter than W.

```bash
# fixed_window should report ~200 admitted (2x) -> WINDOW_BOUNDARY_FLAW
npm run accuracy -- --algo fixed_window --trials 5

# Compare with the other five.
npm run accuracy -- \
    --algos fixed_window,sliding_log,sliding_counter,token_bucket,leaky_bucket,gcra \
    --trials 5 --out results/accuracy.csv
```

Expected at `LIMIT=100`, `WINDOW_SECONDS=10`:

| Algorithm | Admitted in ~1 s span | Verdict |
|---|---:|---|
| `fixed_window` | ~200 | `WINDOW_BOUNDARY_FLAW` |
| `sliding_log` | ~100 | `PASS` |
| `token_bucket` / `leaky_bucket` / `gcra` | ~100 + refill (≈10–13) | `PASS` |
| `sliding_counter` | ~100 + `limit × post/W` (≈104) | `APPROXIMATION_EXCESS` |

The `APPROXIMATION_EXCESS` verdict is not a bug: the sliding-counter estimate is
allowed to overshoot by roughly the fraction of the window that has elapsed
since the boundary. Anything larger is reported as `FAIL_ACCURACY`.

The script also checks a **math property**: for the exact integer counters
(`fixed_window`, `sliding_log`), two admitted requests inside one phase must not
report the same `X-RateLimit-Remaining` value. A duplicate means two requests
believed they consumed the same slot. This is reported as `duplicate_remaining`.

## Experiment 2 — Memory footprint

Seeding is done **directly against Redis**, not through HTTP: populating 1M–10M
keys over the wire takes tens of minutes per cell and suffers birthday
collisions. The seeder writes the exact key shapes the Lua scripts address and
seeds a realistic steady state (a fraction of the budget consumed), not empty
hashes.

```bash
# Single cell.
npm run seed -- --algo token_bucket --keys 1000000 --occupancy 1 --flush

# Inspect the resulting footprint.
npm run profile -- "rl:token_bucket:*"

# Full matrix at the populations requested for the paper: 10k, 100k, 1M.
npm run bench:memory -- --populations 10000,100000,1000000 --out results/memory.csv

# Sliding log is O(limit) per client: sweep the limit to show the blow-up.
npm run bench:memory -- --algos sliding_log --limits 10,100,1000 \
    --populations 10000,100000 --out results/memory-sliding-log.csv
```

At 1M clients, `sliding_log` is ~5.2 GB (limit=100), which fits in the default
budget on a 16 GB machine but takes several minutes to seed. Add 10M only if it
passes the projection check: 10M × 5.2 KB ≈ 52 GB, so the runner records it as
`status=skipped_projected_oom` instead of attempting it. The other five
algorithms are ~130–280 B/client and sit comfortably below 1 GB at 1M.

The exact Redis commands behind each cell:

- `SET key value EX ttl`, `HSET key ...` + `EXPIRE`, `ZADD key score member ...`
  — direct pipelined seeding of a realistic steady state.
- `MEMORY USAGE key SAMPLES 0` — exact bytes for each sampled key (data
  structure only).
- `INFO memory` → `used_memory` — total server memory; the delta from the
  post-flush baseline is the keyspace footprint.
- `MEMORY STATS` → `dataset.bytes` — recorded for context but **not** used for
  the headline figure (it carries a ~0.6 MB fixed offset).
- `DBSIZE` and `INFO keyspace` — key count and TTL count.

The runner calibrates at 2k keys, projects the footprint of each population and
**skips cells that would exceed the memory budget** (`--budget-ratio`, default
0.6 of physical RAM), recording `status=skipped_projected_oom`.

Two metrics are reported per cell, because they answer different questions:

- **`footprint_bytes_per_client`** — `used_memory` delta between the post-flush
  baseline and the seeded state, divided by the number of *clients* seeded. This
  is the true total server cost per client, including dict and expires entries.
  Use this for the headline table: it is the only figure that stays correct for
  algorithms that create more than one Redis key per client (`sliding_counter`
  creates two).
- **`avg_bytes_per_key`** — exact `MEMORY USAGE` sampled per Redis key. This is
  the data-structure cost alone and is the number that scales with the
  algorithm's state (e.g. sliding log members).

`keys_per_client` records the key multiplier so both views are reconcilable.

Do **not** use `MEMORY STATS dataset.bytes / keyCount`: it carries a fixed
~0.6 MB offset and disagrees with the exact per-key sum by 3× at small
populations. It is recorded as `server_dataset_bytes` for context only.

Because real limiter keys carry TTLs, seeding uses a long TTL (default 24h) so
keys do not expire mid-seed. This is a synthetic steady-state snapshot; state it
explicitly when reporting.

## Experiment 3 — Latency overhead

Requires `wrk2` (open loop). Closed-loop `wrk` hides tail latency through
coordinated omission. On Windows, wrk2 runs inside WSL:

```bash
# One-time build into ~/.local/bin/wrk2. A distro package / prebuilt binary is
# often linked against LuaJIT 2.0.3 and panics at startup on modern binutils,
# so this builds wrk2 against LuaJIT 2.1 instead.
wsl -e bash scripts/setup-wrk2-wsl.sh

npm run bench:latency -- --wrk-cmd "wsl /home/<wsl-user>/.local/bin/wrk2" \
    --url http://127.0.0.1:3000
```

In PowerShell, use the literal WSL path (PowerShell does not expand `$HOME`).
On this machine that is `wsl /home/dushyant/.local/bin/wrk2`.

When `--wrk-cmd` starts with `wsl`, the runner rewrites a `127.0.0.1`/`localhost`
target to the WSL host gateway address, because WSL2 cannot reach the Windows
loopback. Gateway probes and `/admin/*` calls stay on the Windows-side URL.

```bash
npm run bench:latency -- \
    --algos none,fixed_window,token_bucket,leaky_bucket,sliding_log,sliding_counter,gcra \
    --rates 5000,10000,20000,40000 --reps 5 --duration 60 \
    --out results/latency-uniform.csv

npm run bench:latency -- --script zipf --alpha 0.99 \
    --out results/latency-zipf.csv
```

The `none` entry is the baseline. Report **overhead**, not raw latency:
`p99(algo) − p99(none)`. The runner also captures `INFO commandstats` before and
after each run and records `evalsha_usec_per_call`, which is the limiter's
Redis-side cost independent of HTTP and Node noise.

Runs are shuffled, the DB is flushed between runs, and cells are repeated
`--reps` times so you can report medians and confidence intervals. A single run
is an anecdote.

## CSV schemas

`results/accuracy.csv` — one row per (algorithm, trial):

```
algo, trial, limit, window_s, phase_a_admitted, phase_b_admitted,
total_admitted, allowance, excess, duplicate_remaining, boundary_crossed,
span_ms, verdict
```

`results/memory.csv` — one row per (algorithm, limit, population):

```
algo, limit, population, occupancy, status, db_size, sampled_keys,
avg_bytes_per_key, median_bytes_per_key, p95_bytes_per_key, min/max,
baseline_used_memory_bytes, footprint_bytes, footprint_bytes_per_key,
footprint_bytes_per_client, keys_per_client,
server_dataset_bytes, used_memory_bytes, expires_keys,
mem_fragmentation_ratio, allocator_frag_ratio, seed_elapsed_ms, note
```

`results/latency.csv` — one row per (algorithm, rate, repetition):

```
algo, rate, rep, tool, threads, connections, duration_s, keyspace, alpha,
requests_per_sec, p50_ms, p95_ms, p99_ms, p999_ms, p9999_ms, ok, limited,
other, top10_share, evalsha_calls, evalsha_usec_per_call,
redis_used_memory_bytes, db_size, exit_code, host, cpus, node, git_commit
```

## Threats to validity

Report these explicitly:

- **Shared host.** Gateway, Redis and the load generator compete for CPU unless
  separated. `runLatency` records host and CPU count; state whether they were
  co-located.
- **Closed vs open loop.** Only `wrk2` at a fixed `-R` avoids coordinated
  omission.
- **Workload regime.** Uniform over a large keyspace rarely rejects (each key
  sees far less than the limit), so it measures the allow path. Zipfian
  concentrates traffic on a few keys and measures the reject path. They are
  different experiments, not repeats.
- **Synthetic memory state.** Long-TTL seeding omits expiry churn and therefore
  slightly overestimates steady-state memory.
- **`TIME`-then-write.** The scripts call `redis.call('TIME')` before writing.
  This is safe under effect-based replication (Redis ≥ 5) but should be stated
  alongside the Redis version under test.
- **Response symmetry.** All seven configurations, including the `none`
  baseline, emit the same header set, so header cost does not bias the
  comparison. The JSON body echoes the algorithm name, whose length varies by a
  few bytes (`gcra` vs `sliding_counter`); this is negligible against the
  headers but is a reason to prefer `evalsha_usec_per_call` — the Redis-side
  cost — as the headline latency metric.
- **Boundary-test timing.** `accuracy/boundary.ts` aligns phase A to end
  `lead-ms` (default 500) before the boundary and starts phase B `post-ms`
  (default 300) after it, using the Redis `TIME` clock. If phase A overruns the
  boundary, the trial is marked `INVALID_TIMING` and excluded from the summary.
  Raise `--lead-ms` if the gateway is slow or the concurrency is high.
- **Refill allowance uses the measured span.** For rate-based algorithms the
  allowance is `floor(rate × span)`, where the span runs from phase A's first
  request to phase B's last. This is the physical upper bound, so a correct
  limiter can never exceed it, but it also means a very slow phase A makes the
  test less sensitive. Keep phase A short (`--concurrency 20` and
  `--lead-ms 500` are sized for 100 requests).
