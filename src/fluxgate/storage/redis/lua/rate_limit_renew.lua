-- 续租并发租约（DEV_SPEC 6.9.2）：仅当租约成员仍存在时刷新其 score 到 now + lease_ttl_ms，
-- 绝不复活已被释放或过期清理的成员。
--
-- KEYS[1] = conc:tenant:{tenant_id}
-- ARGV    = request_id, lease_ttl_ms
--
-- 返回 1 = 续租成功；0 = 成员不存在（不做任何写入、不延长 Key TTL）。
-- 使用 ZADD ... XX 原子保证“不存在则不插入”。

local request_id = ARGV[1]
if request_id == nil or request_id == '' then
    return redis.error_reply('ERR invalid request_id')
end
local lease_ttl_ms = tonumber(ARGV[2])
if lease_ttl_ms == nil or not (lease_ttl_ms > 0) or lease_ttl_ms == math.huge then
    return redis.error_reply('ERR invalid lease_ttl_ms')
end

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local updated = redis.call('ZADD', KEYS[1], 'XX', 'CH', now + lease_ttl_ms, request_id)
if updated == 0 then
    -- CH 仅在 score 变化时计入；同一毫秒内重复续租时需二次确认成员是否确实存在
    if redis.call('ZSCORE', KEYS[1], request_id) == false then
        return 0
    end
end

local conc_ttl = lease_ttl_ms + 1000
if redis.call('PTTL', KEYS[1]) < conc_ttl then
    redis.call('PEXPIRE', KEYS[1], conc_ttl)
end
return 1
