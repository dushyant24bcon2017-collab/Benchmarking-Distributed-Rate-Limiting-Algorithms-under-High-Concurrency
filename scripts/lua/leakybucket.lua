-- LEAKY BUCKET RATE LIMITER (POLICING VARIANT)
-- KEYS[1] : REDIS HASH KEY FOR THIS CLIENT
-- ARGV[1] : MAX BUCKET CAPACITY (UNITS)
-- ARGV[2] : LEAK RATE (UNITS DRAINED PER SECOND)
-- ARGV[3] : WATER UNITS ADDED BY THIS REQUEST (DEFAULT 1)
-- RETURNS : {ALLOWED (1 OR 0), REMAINING, LIMIT, RESET_AFTER_MS}
--           RESET_AFTER_MS IS THE TIME UNTIL THE BUCKET IS EMPTY AGAIN.
--
-- NOTE: THE POLICING VARIANT IS ALGEBRAICALLY EQUIVALENT TO A TOKEN BUCKET
-- WITH THE SAME CAPACITY AND RATE (WATER = CAPACITY - TOKENS). IT IS KEPT AS
-- A SEPARATE IMPLEMENTATION DELIBERATELY: THE BENCHMARK USES IT TO VALIDATE
-- THAT THE HARNESS REPORTS THE EQUIVALENCE RATHER THAN HIDING IT IN NOISE.

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local leak_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3]) or 1

-- FETCH CURRENT REDIS SERVER TIME IN SECONDS
local time = redis.call('TIME')
local now = tonumber(time[1]) + (tonumber(time[2]) / 1000000)

-- LOAD CURRENT WATER LEVEL AND LAST LEAK TIMESTAMP
local bucket = redis.call('HMGET', key, 'water', 'last_leak')
local water = tonumber(bucket[1])
local last_leak = tonumber(bucket[2])

if water == nil or last_leak == nil then
    water = 0
    last_leak = now
else
    -- DRAIN WATER PROPORTIONAL TO ELAPSED TIME
    local elapsed = math.max(0, now - last_leak)
    water = math.max(0, water - (elapsed * leak_rate))
end

-- ALLOW REQUEST ONLY IF ADDING IT DOES NOT OVERFLOW THE BUCKET
local allowed = 0
if (water + requested) <= capacity then
    allowed = 1
    water = water + requested
end

-- SAVE UPDATED LEVEL AND SET EXPIRATION TTL
redis.call('HSET', key, 'water', water, 'last_leak', now)
local ttl = math.ceil((capacity / leak_rate) * 2)
redis.call('EXPIRE', key, math.max(1, ttl))

local reset_ms = math.ceil((water / leak_rate) * 1000)
if reset_ms < 0 then reset_ms = 0 end

return {allowed, math.floor(capacity - water), capacity, reset_ms}
