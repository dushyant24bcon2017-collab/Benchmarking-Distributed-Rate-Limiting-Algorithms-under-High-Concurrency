-- SLIDING WINDOW LOG RATE LIMITER
-- KEYS[1] : REDIS SORTED SET KEY FOR THIS CLIENT
-- ARGV[1] : MAX REQUESTS ALLOWED IN WINDOW
-- ARGV[2] : WINDOW DURATION IN MILLISECONDS
-- ARGV[3] : UNIQUE REQUEST ID (PREVENTS COLLISIONS WITHIN SAME MICROSECOND)
-- RETURNS : {ALLOWED (1 OR 0), REMAINING_REQUESTS}

local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local unique_id = ARGV[3]

-- GET CURRENT TIMESTAMP IN MICROSECONDS
local time = redis.call('TIME')
local now_us = (tonumber(time[1]) * 1000000) + tonumber(time[2])
local window_us = window_ms * 1000
local cutoff = now_us - window_us

-- FALLBACK UNIQUE MEMBER VALUE IF CALLER OMITS ARGV[3]
local member = tostring(now_us) .. ':' .. (unique_id or tostring(redis.call('ZCARD', key)))

-- EVICT ALL TIMESTAMPS OLDER THAN THE SLIDING WINDOW
redis.call('ZREMRANGEBYSCORE', key, 0, cutoff)

-- COUNT ACTIVE REQUESTS INSIDE THE CURRENT WINDOW
local current_count = redis.call('ZCARD', key)

if current_count < limit then
    -- LOG CURRENT REQUEST TIMESTAMP AND REFRESH TTL
    redis.call('ZADD', key, now_us, member)
    redis.call('PEXPIRE', key, window_ms)
    return {1, limit - current_count - 1}
end

-- REFRESH TTL EVEN ON REJECTION TO KEEP ACTIVE LIMITER ALIVE
redis.call('PEXPIRE', key, window_ms)
return {0, 0}