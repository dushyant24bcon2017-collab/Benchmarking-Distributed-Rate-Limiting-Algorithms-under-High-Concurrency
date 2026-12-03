-- FIXED WINDOW COUNTER RATE LIMITER
-- KEYS[1] : BASE RATE LIMIT KEY FOR THIS CLIENT
-- ARGV[1] : MAX REQUESTS ALLOWED PER WINDOW
-- ARGV[2] : WINDOW DURATION IN SECONDS
-- RETURNS : {ALLOWED (1 OR 0), REMAINING, LIMIT, RESET_AFTER_MS}

local base_key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_seconds = tonumber(ARGV[2])

-- COMPUTE CURRENT FIXED WINDOW BUCKET ID FROM REDIS SERVER TIME
local time = redis.call('TIME')
local now = tonumber(time[1]) + (tonumber(time[2]) / 1000000)
local window_id = math.floor(now / window_seconds)
local window_key = base_key .. ':' .. window_id

-- TIME UNTIL THE CURRENT WINDOW ROLLS OVER
local reset_ms = math.ceil(((window_id + 1) * window_seconds - now) * 1000)
if reset_ms < 0 then reset_ms = 0 end

-- CHECK CURRENT COUNT BEFORE INCREMENTING TO AVOID BLOATING REJECTED COUNTERS
local current = tonumber(redis.call('GET', window_key) or '0')

if current < limit then
    local new_count = redis.call('INCR', window_key)
    -- SET EXPIRATION ONLY WHEN THE WINDOW KEY IS FIRST CREATED
    if new_count == 1 then
        redis.call('EXPIRE', window_key, window_seconds)
    end
    return {1, limit - new_count, limit, reset_ms}
end

return {0, 0, limit, reset_ms}
