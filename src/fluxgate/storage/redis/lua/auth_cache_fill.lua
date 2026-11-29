-- Tombstone-guarded L2 fill for the auth cache (DEV_SPEC 6.9.1).
--   KEYS[1] = cache key      (auth:apikey:{key_hash} / auth:tenant:{tenant_id})
--   KEYS[2] = tombstone key  (auth:inval:{key_hash}  / auth:inval:tenant:{tenant_id})
--   ARGV[1] = value (JSON string or the __NULL__ sentinel)
--   ARGV[2] = ttl in seconds (positive integer)
--   ARGV[3] = t0 in milliseconds, taken from Redis TIME BEFORE the MySQL read
-- Returns 1 when written, 0 when rejected because a tombstone with ts >= t0 exists
-- (the loader may have read a row that was invalidated meanwhile).
-- A malformed tombstone value is treated as "newer than t0" (fail safe: reject).
local ttl = tonumber(ARGV[2])
if ttl == nil or ttl <= 0 then
    return redis.error_reply('ERR invalid ttl_seconds')
end
local t0_ms = tonumber(ARGV[3])
if t0_ms == nil then
    return redis.error_reply('ERR invalid t0_ms')
end
local tomb = redis.call('GET', KEYS[2])
if tomb then
    local tomb_ms = tonumber(tomb)
    if tomb_ms == nil or tomb_ms >= t0_ms then
        return 0
    end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl)
return 1
