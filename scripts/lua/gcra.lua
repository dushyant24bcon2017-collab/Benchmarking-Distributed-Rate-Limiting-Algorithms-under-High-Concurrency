-- GENERIC CELL RATE ALGORITHM (GCRA) RATE LIMITER
-- KEYS[1] : REDIS STRING KEY STORING THEORETICAL ARRIVAL TIME (TAT)
-- ARGV[1] : SUSTAINED RATE (REQUESTS ALLOWED PER PERIOD)
-- ARGV[2] : PERIOD DURATION IN SECONDS (E.G. 1 OR 60)
-- ARGV[3] : MAX BURST CAPACITY (1 = NO BURST, N = ALLOWS N SIMULTANEOUS REQUESTS)
-- RETURNS : {ALLOWED (1 OR 0), RETRY_AFTER_MILLISECONDS}

local key = KEYS[1]
local rate = tonumber(ARGV[1])
local period_seconds = tonumber(ARGV[2])
local burst = math.max(1, tonumber(ARGV[3]) or 1)

-- FETCH CURRENT REDIS TIME IN MICROSECONDS
local time = redis.call('TIME')
local now_us = (tonumber(time[1]) * 1000000) + tonumber(time[2])

-- COMPUTE IDEAL SPACING (EMISSION INTERVAL) AND BURST TOLERANCE
local emission_interval = (period_seconds * 1000000) / rate
local delay_tolerance = emission_interval * (burst - 1)

-- LOAD STORED TAT OR INITIALIZE TO CURRENT TIMESTAMP
local tat = tonumber(redis.call('GET', key)) or now_us
local allow_at = tat - delay_tolerance

if now_us >= allow_at then
    -- REQUEST IS WITHIN BURST TOLERANCE; ADVANCE TAT
    local new_tat = math.max(now_us, tat) + emission_interval
    local ttl_ms = math.ceil((new_tat - now_us) / 1000)
    redis.call('SET', key, new_tat, 'PX', math.max(1, ttl_ms))
    return {1, 0}
end

-- REQUEST ARRIVED TOO EARLY; RETURN EXACT WAIT TIME IN MILLISECONDS
local retry_after_ms = math.ceil((allow_at - now_us) / 1000)
return {0, retry_after_ms}