-- SLIDING WINDOW COUNTER RATE LIMITER
-- KEYS[1] : BASE RATE LIMIT KEY (USES HASH TAGS FOR REDIS CLUSTER SAFETY)
-- ARGV[1] : MAX REQUESTS ALLOWED PER WINDOW
-- ARGV[2] : WINDOW DURATION IN SECONDS
-- RETURNS : {ALLOWED (1 OR 0), ESTIMATED_REMAINING, LIMIT, RESET_AFTER_MS}

local base_key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_seconds = tonumber(ARGV[2])

-- FETCH CURRENT REDIS TIME WITH SUB-SECOND PRECISION
local time = redis.call('TIME')
local now = tonumber(time[1]) + (tonumber(time[2]) / 1000000)

-- IDENTIFY CURRENT AND PREVIOUS WINDOW INDICES
local curr_window = math.floor(now / window_seconds)
local prev_window = curr_window - 1

-- USE CLUSTER HASH TAGS SO BOTH KEYS MAP TO THE SAME REDIS SLOT
local prev_key = '{' .. base_key .. '}:' .. prev_window
local curr_key = '{' .. base_key .. '}:' .. curr_window

-- CALCULATE OVERLAP WEIGHT OF THE PREVIOUS WINDOW
local elapsed_in_curr = now - (curr_window * window_seconds)
local prev_weight = (window_seconds - elapsed_in_curr) / window_seconds

-- TIME UNTIL THE CURRENT WINDOW ROLLS OVER
local reset_ms = math.ceil(((curr_window + 1) * window_seconds - now) * 1000)
if reset_ms < 0 then reset_ms = 0 end

-- FETCH COUNTS AND COMPUTE WEIGHTED SLIDING REQUEST ESTIMATE
local prev_count = tonumber(redis.call('GET', prev_key) or '0')
local curr_count = tonumber(redis.call('GET', curr_key) or '0')
local estimated_count = (prev_count * prev_weight) + curr_count

if estimated_count < limit then
    local new_curr = redis.call('INCR', curr_key)
    -- KEEP KEY ALIVE FOR TWO FULL WINDOWS SO NEXT WINDOW CAN READ IT
    if new_curr == 1 then
        redis.call('EXPIRE', curr_key, window_seconds * 2)
    end
    local remaining = math.max(0, math.floor(limit - (estimated_count + 1)))
    return {1, remaining, limit, reset_ms}
end

return {0, 0, limit, reset_ms}
