-- Atomic auth-cache invalidation (DEV_SPEC 6.9.1): DEL cache key + SET tombstone + PUBLISH.
--   KEYS[1] = cache key      (auth:apikey:{key_hash} / auth:tenant:{tenant_id})
--   KEYS[2] = tombstone key  (auth:inval:{key_hash}  / auth:inval:tenant:{tenant_id})
--   ARGV[1] = pub/sub channel
--   ARGV[2] = payload
--   ARGV[3] = tombstone ttl in seconds (positive integer)
-- The tombstone value is the Redis TIME in milliseconds (single clock for all instances).
-- Returns the number of subscribers that received the message.
local ttl = tonumber(ARGV[3])
if ttl == nil or ttl <= 0 then
    return redis.error_reply('ERR invalid tombstone_ttl_seconds')
end
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('DEL', KEYS[1])
redis.call('SET', KEYS[2], string.format('%.0f', now_ms), 'EX', ttl)
return redis.call('PUBLISH', ARGV[1], ARGV[2])
