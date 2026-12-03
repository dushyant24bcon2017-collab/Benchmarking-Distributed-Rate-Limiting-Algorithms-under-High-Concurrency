-- TOKEN BUCKET RATE LIMITER
-- KEYS[1] : REDIS HASH KEY FOR THIS CLIENT
-- ARGV[1] : MAX BUCKET CAPACITY (TOKENS)
-- ARGV[2] : REFILL RATE (TOKENS PER SECOND)
-- ARGV[3] : TOKENS REQUESTED FOR THIS CALL (DEFAULT 1)
-- RETURNS : {ALLOWED (1 OR 0), REMAINING, LIMIT, RESET_AFTER_MS}
--           RESET_AFTER_MS IS THE TIME UNTIL THE BUCKET IS FULL AGAIN.

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3]) or 1

-- FETCH CURRENT REDIS SERVER TIME IN SECONDS WITH MICROSECOND PRECISION
local time = redis.call('TIME')
local now = tonumber(time[1]) + (tonumber(time[2]) / 1000000)

-- LOAD EXISTING BUCKET STATE OR INITIALIZE FULL BUCKET
local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil or last_refill == nil then
    tokens = capacity
    last_refill = now
else
    -- CALCULATE NEWLY GENERATED TOKENS SINCE LAST REQUEST
    local elapsed = math.max(0, now - last_refill)
    tokens = math.min(capacity, tokens + (elapsed * refill_rate))
end

-- CHECK IF ENOUGH TOKENS EXIST TO PAY FOR THIS REQUEST
local allowed = 0
if tokens >= requested then
    allowed = 1
    tokens = tokens - requested
end

-- PERSIST UPDATED BUCKET STATE AND SET AUTO-EXPIRATION TTL
redis.call('HSET', key, 'tokens', tokens, 'last_refill', now)
local ttl = math.ceil((capacity / refill_rate) * 2)
redis.call('EXPIRE', key, math.max(1, ttl))

local reset_ms = math.ceil(((capacity - tokens) / refill_rate) * 1000)
if reset_ms < 0 then reset_ms = 0 end

return {allowed, math.floor(tokens), capacity, reset_ms}
