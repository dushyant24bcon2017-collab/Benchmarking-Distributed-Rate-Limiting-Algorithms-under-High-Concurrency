-- UNIFORM KEY DISTRIBUTION LOAD GENERATOR FOR WRK / WRK2
-- USAGE : wrk -t4 -c100 -d30s -s scripts/wrk/uniform_keys.lua http://localhost:3000/api/test -- 100000
-- ARGS  : ARGV[1] = TOTAL UNIQUE KEYS IN KEYSPACE (DEFAULT: 100000)

local threads = {}
local thread_counter = 0

-- PER-THREAD STATE VARIABLES
local num_keys = 100000
local ok_count = 0
local limited_count = 0
local other_count = 0

-- ASSIGN UNIQUE ID TO EACH WORKER THREAD BEFORE EXECUTION STARTS
function setup(thread)
    thread_counter = thread_counter + 1
    thread:set("id", thread_counter)
    table.insert(threads, thread)
end

-- INITIALIZE PER-THREAD PRNG SEED AND PARSE CLI ARGUMENTS
function init(args)
    if args[1] ~= nil then
        num_keys = tonumber(args[1]) or 100000
    end

    -- OFFSET SEED WITH PRIME MULTIPLIER SO THREADS DO NOT GENERATE IDENTICAL SEQUENCES
    local tid = id or 1
    math.randomseed(os.time() + (tid * 7919))
    math.random(); math.random(); math.random()
end

-- GENERATE HTTP REQUEST WITH UNIFORMLY RANDOM CLIENT KEY
function request()
    local key_id = math.random(1, num_keys)
    wrk.headers["X-Client-Id"] = "client_" .. key_id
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

-- AGGREGATE AND PRINT RATE-LIMITER OUTCOME METRICS ACROSS ALL THREADS
function done(summary, latency, requests)
    local total_ok = 0
    local total_limited = 0
    local total_other = 0

    for _, thread in ipairs(threads) do
        total_ok = total_ok + (thread:get("ok_count") or 0)
        total_limited = total_limited + (thread:get("limited_count") or 0)
        total_other = total_other + (thread:get("other_count") or 0)
    end

    io.write("\n--- UNIFORM WORKLOAD SUMMARY ---\n")
    io.write(string.format("KEYSPACE SIZE   : %d\n", num_keys))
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