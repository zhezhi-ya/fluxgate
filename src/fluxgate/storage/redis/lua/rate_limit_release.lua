-- 释放并发租约并回补 TPM（DEV_SPEC 6.9.2）。
--
-- KEYS[1] = conc:tenant:{tenant_id}
-- KEYS[2] = rl:tpm:{key_id}
-- ARGV    = request_id, refund_tokens, capacity
--
-- 返回被移除的租约成员数（1 = 本次移除，0 = 成员早已释放或过期被清理）。
-- 若 refund_tokens > 0 且令牌桶仍存在，则优先以桶内记录的最新生效容量 cap（缺失时回退 ARGV[3]）
-- 作为封顶上限：tokens = min(eff_capacity, tokens + refund_tokens)，防止动态降额后旧租约携带的
-- 快照容量把已按新容量封顶的桶抬高；桶已因闲置过期消失时视同满桶，不凭空重建。RPM 不回补。
-- “同一请求至多回补一次”由调用方 Lease.release 的幂等状态位保证。

local removed = redis.call('ZREM', KEYS[1], ARGV[1])
local refund = tonumber(ARGV[2])
local capacity = tonumber(ARGV[3])

if refund ~= nil and refund > 0 and redis.call('EXISTS', KEYS[2]) == 1 then
    local stored_cap = tonumber(redis.call('HGET', KEYS[2], 'cap'))
    if stored_cap ~= nil then
        capacity = stored_cap
    end
    if capacity ~= nil and capacity >= 0 then
        local tokens = tonumber(redis.call('HGET', KEYS[2], 'tokens'))
        if tokens ~= nil then
            tokens = tokens + refund
            if tokens > capacity then
                tokens = capacity
            end
            redis.call('HSET', KEYS[2], 'tokens', string.format('%.6f', tokens))
        end
    end
end

return removed
