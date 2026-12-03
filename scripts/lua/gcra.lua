-- GENERIC CELL RATE ALGORITHM (GCRA) RATE LIMITER
-- KEYS[1] : REDIS STRING KEY STORING THEORETICAL ARRIVAL TIME (TAT)
-- ARGV[1] : SUSTAINED RATE (REQUESTS ALLOWED PER PERIOD)
-- ARGV[2] : PERIOD DURATION IN SECONDS (E.G. 1 OR 60)
-- ARGV[3] : MAX BURST CAPACITY (1 = NO BURST, N = ALLOWS N SIMULTANEOUS REQUESTS)
-- RETURNS : {ALLOWED (1 OR 0), REMAINING, LIMIT, RESET_AFTER_MS}
--           ON REJECTION RESET_AFTER_MS IS THE EXACT RETRY-AFTER DELAY.

local key = KEYS[1]
local rate = tonumber(ARGV[1])
local period_seconds = tonumber(ARGV[2])
local burst = math.max(1, tonumber(ARGV[3]) or 1)

-- FETCH CURRENT REDIS TIME IN MICROSECONDS
local time = redis.call('TIME')
local now_us = (tonumber(time[1]) * 1000000) + tonumber(time[2])

-- COMPUTE IDEAL SPACING (EMISSION INTERVAL) AND BURST TOLERANCE
if rate <= 0 then rate = 1e-9 end
local emission_interval = (period_seconds * 1000000) / rate
local delay_tolerance = emission_interval * (burst - 1)

-- LOAD STORED TAT OR INITIALIZE TO CURRENT TIMESTAMP
local tat = tonumber(redis.call('GET', key)) or now_us
local allow_at = tat - delay_tolerance
local headroom = now_us - allow_at

-- HOW MANY REQUESTS COULD STILL BE ADMITTED RIGHT NOW, INCLUDING THIS ONE
local remaining_before = 0
if headroom >= 0 then
    remaining_before = math.min(burst, math.floor(headroom / emission_interval) + 1)
end

if headroom >= 0 then
    -- REQUEST IS WITHIN BURST TOLERANCE; ADVANCE TAT
    local new_tat = math.max(now_us, tat) + emission_interval
    local ttl_ms = math.ceil((new_tat - now_us) / 1000)
    -- %d KEEPS MICROSECOND PRECISION: PASSING A LUA NUMBER LETS REDIS
    -- FORMAT IT WITH %.14g, WHICH TRUNCATES A 16-DIGIT TIMESTAMP.
    redis.call('SET', key, string.format('%d', new_tat), 'PX', math.max(1, ttl_ms))

    local next_allow_at = new_tat - delay_tolerance
    local reset_ms = math.ceil(math.max(0, next_allow_at - now_us) / 1000)
    return {1, remaining_before - 1, burst, reset_ms}
end

-- REQUEST ARRIVED TOO EARLY; RETURN EXACT WAIT TIME IN MILLISECONDS
local retry_after_ms = math.ceil((allow_at - now_us) / 1000)
return {0, 0, burst, retry_after_ms}
