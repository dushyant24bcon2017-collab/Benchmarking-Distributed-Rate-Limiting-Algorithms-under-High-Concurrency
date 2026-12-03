-- ZIPFIAN SKEWED KEY DISTRIBUTION LOAD GENERATOR FOR WRK / WRK2
-- USAGE : wrk2 -t4 -c100 -d30s -R10000 -s scripts/wrk/zipfian_keys.lua http://localhost:3000/api/test -- 100000 0.99 token_bucket
-- ARGS  : ARGV[1] = TOTAL UNIQUE KEYS (DEFAULT: 100000)
--         ARGV[2] = ZIPF SKEW EXPONENT ALPHA (DEFAULT: 0.99)
--         ARGV[3] = ALGORITHM NAME SENT AS X-Algorithm (DEFAULT: "" = SERVER DEFAULT)

local threads = {}
local thread_counter = 0

-- PER-THREAD STATE VARIABLES
-- Globals (not locals) so that `thread:get(name)` can read them from the main
-- thread when done() aggregates across workers.
algo = ""
num_keys = 100000
alpha = 0.99
local cdf = {}
ok_count = 0
limited_count = 0
other_count = 0
top10_hits = 0

-- BUILD NORMALIZED DISCRETE ZIPF CUMULATIVE DISTRIBUTION FUNCTION
local function build_zipf_cdf(n, skew)
    local table_cdf = {}
    local harmonic_sum = 0.0

    for i = 1, n do
        harmonic_sum = harmonic_sum + (1.0 / (i ^ skew))
        table_cdf[i] = harmonic_sum
    end

    for i = 1, n do
        table_cdf[i] = table_cdf[i] / harmonic_sum
    end

    return table_cdf
end

-- SAMPLE KEY RANK IN O(LOG N) TIME VIA BINARY SEARCH OVER CDF
local function sample_zipf()
    local u = math.random()
    local low = 1
    local high = num_keys

    while low < high do
        local mid = math.floor((low + high) / 2)
        if u <= cdf[mid] then
            high = mid
        else
            low = mid + 1
        end
    end

    return low
end

-- ASSIGN UNIQUE ID TO EACH WORKER THREAD BEFORE EXECUTION STARTS
function setup(thread)
    thread_counter = thread_counter + 1
    thread:set("id", thread_counter)
    table.insert(threads, thread)
end

-- INITIALIZE PRNG SEED AND PRECOMPUTE ZIPF CDF TABLE ONCE PER THREAD
function init(args)
    if args[1] ~= nil then
        num_keys = tonumber(args[1]) or 100000
    end
    if args[2] ~= nil then
        alpha = tonumber(args[2]) or 0.99
    end
    if args[3] ~= nil then
        algo = args[3]
    end

    local tid = id or 1
    math.randomseed(os.time() + (tid * 7919))
    math.random(); math.random(); math.random()

    cdf = build_zipf_cdf(num_keys, alpha)
end

-- GENERATE HTTP REQUEST WITH ZIPFIAN-DISTRIBUTED CLIENT KEY
function request()
    local key_id = sample_zipf()
    if key_id <= 10 then
        top10_hits = top10_hits + 1
    end

    wrk.headers["X-Client-Id"] = "client_" .. key_id
    if algo ~= "" then
        wrk.headers["X-Algorithm"] = algo
    end
    return wrk.format(nil, nil)
end

-- TRACK ALLOWED (200) VS RATE-LIMITED (429) RESPONSES PER THREAD
function response(status, headers, body)
    if status == 200 then
        ok_count = ok_count + 1
    elseif status == 429 then
        limited_count = limited_count + 1
    else
        other_count = other_count + 1
    end
end

-- AGGREGATE AND PRINT SKEW AND RATE-LIMITER OUTCOME METRICS
function done(summary, latency, requests)
    local total_ok = 0
    local total_limited = 0
    local total_other = 0
    local total_top10 = 0

    for _, thread in ipairs(threads) do
        total_ok = total_ok + (thread:get("ok_count") or 0)
        total_limited = total_limited + (thread:get("limited_count") or 0)
        total_other = total_other + (thread:get("other_count") or 0)
        total_top10 = total_top10 + (thread:get("top10_hits") or 0)
    end

    local total_reqs = total_ok + total_limited + total_other
    local top10_pct = total_reqs > 0 and ((total_top10 / total_reqs) * 100) or 0

    io.write("\n--- ZIPFIAN WORKLOAD SUMMARY ---\n")
    local t1 = threads[1]
    local algo_label = t1 and t1:get("algo") or ""
    local keys_label = t1 and t1:get("num_keys") or num_keys
    local alpha_label = t1 and t1:get("alpha") or alpha
    io.write(string.format("ALGORITHM       : %s\n", algo_label ~= "" and algo_label or "server-default"))
    io.write(string.format("KEYSPACE / ALPHA: %d / %.2f\n", keys_label, alpha_label))
    io.write(string.format("TOP-10 KEY SHARE: %.2f%% (%d reqs)\n", top10_pct, total_top10))
    io.write(string.format("200 OK          : %d\n", total_ok))
    io.write(string.format("429 LIMITED     : %d\n", total_limited))
    io.write(string.format("OTHER STATUSES  : %d\n", total_other))
    io.write(string.format("P50 LATENCY     : %.3f ms\n", latency:percentile(50) / 1000))
    io.write(string.format("P95 LATENCY     : %.3f ms\n", latency:percentile(95) / 1000))
    io.write(string.format("P99 LATENCY     : %.3f ms\n", latency:percentile(99) / 1000))
    io.write(string.format("P99.9 LATENCY   : %.3f ms\n", latency:percentile(99.9) / 1000))
    io.write(string.format("P99.99 LATENCY  : %.3f ms\n", latency:percentile(99.99) / 1000))
    io.write("--------------------------------\n")
end