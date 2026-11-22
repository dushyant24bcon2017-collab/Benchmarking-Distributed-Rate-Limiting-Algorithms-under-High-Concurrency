-- FIXED WINDOW COUNTER RATE LIMITER
-- KEYS[1] : BASE RATE LIMIT KEY FOR THIS CLIENT
-- ARGV[1] : MAX REQUESTS ALLOWED PER WINDOW
-- ARGV[2] : WINDOW DURATION IN SECONDS
-- RETURNS : {ALLOWED (1 OR 0), REMAINING_REQUESTS}

local base_key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_seconds = tonumber(ARGV[2])

-- COMPUTE CURRENT FIXED WINDOW BUCKET ID
local time = redis.call('TIME')
local now = tonumber(time[1])
local window_id = math.floor(now / window_seconds)
local window_key = base_key .. ':' .. window_id

-- CHECK CURRENT COUNT BEFORE INCREMENTING TO AVOID BLOATING REJECTED COUNTERS
local current = tonumber(redis.call('GET', window_key) or '0')

if current < limit then
    local new_count = redis.call('INCR', window_key)
    -- SET EXPIRATION ONLY WHEN THE WINDOW KEY IS FIRST CREATED
    if new_count == 1 then
        redis.call('EXPIRE', window_key, window_seconds)
    end
    return {1, limit - new_count}
end

return {0, 0}