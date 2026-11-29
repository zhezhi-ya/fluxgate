-- 僵尸预占回收脚本（DEV_SPEC 6.10.3 / 6.10.4 阶段 1 / 决策 D5 全额退款 / 第 9 章强约束 8）。
--
-- KEYS[1] = quota:reservation:{req_id}   预冻结凭证 Hash
-- KEYS[2] = quota:balance:{tid}          租户实时可用余额 String
-- KEYS[3] = quota:inflight_zset          全局在途预占超时索引 ZSET (score=过期毫秒时间戳)
-- KEYS[4] = conc:tenant:{tid}            租户并发活跃流租约 ZSET
-- KEYS[5] = rl:tpm:{key_id}              API Key TPM 令牌桶 Hash
-- ARGV[1] = req_id                       网关内部请求 UUID4（不含 consume: 前缀）
--
-- 返回 {reclaimed, refunded_micros}：
--   {0, 0}          = 成员不存在、尚未超期（含刚被流式续租）或已被网关结算删除
--   {1, max_freeze} = 本次原子回收成功（DEL reservation 唯一幂等门控）

local req_id = ARGV[1]
if req_id == nil or req_id == '' then
    return redis.error_reply('ERR invalid req_id')
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

-- 1. 核查在途超时索引：不存在或 score > now_ms（刚被网关续租）则严禁误回收
local raw_score = redis.call('ZSCORE', KEYS[3], req_id)
if raw_score == false then
    return { 0, 0 }
end
local score = tonumber(raw_score)
if score == nil or score > now_ms then
    return { 0, 0 }
end

-- 2. 若预冻结凭证已不存在（刚被网关结算删除），仅清理残留索引并返回 {0, 0}
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('ZREM', KEYS[3], req_id)
    return { 0, 0 }
end

-- 3. 读取预占快照并以 DEL KEYS[1] == 1 作为全部副作用的唯一幂等门控（强约束 8）
local fields = redis.call('HMGET', KEYS[1], 'max_freeze', 'est_tokens', 'tpm_limit')
local max_freeze = tonumber(fields[1]) or 0
local est_tokens = tonumber(fields[2]) or 0
local tpm_limit = tonumber(fields[3]) or 0
if max_freeze < 0 then
    max_freeze = 0
end
if est_tokens < 0 then
    est_tokens = 0
end

if redis.call('DEL', KEYS[1]) == 0 then
    redis.call('ZREM', KEYS[3], req_id)
    return { 0, 0 }
end

redis.call('ZREM', KEYS[3], req_id)
if KEYS[4] ~= nil and KEYS[4] ~= '' then
    redis.call('ZREM', KEYS[4], req_id)
end

-- 4. D5 全额退款：仅当余额热键仍存在时 INCRBY（若已被驱逐则留给懒加载/对账阶段 2 重建）
if max_freeze > 0 and KEYS[2] ~= nil and KEYS[2] ~= '' and redis.call('EXISTS', KEYS[2]) == 1 then
    redis.call('INCRBY', KEYS[2], max_freeze)
end

-- 5. 按桶内记录的最新生效容量 cap（缺失时回退 tpm_limit）封顶回补 TPM（与 rate_limit_release.lua 对齐）
if est_tokens > 0 and KEYS[5] ~= nil and KEYS[5] ~= '' and redis.call('EXISTS', KEYS[5]) == 1 then
    local capacity = tpm_limit
    local stored_cap = tonumber(redis.call('HGET', KEYS[5], 'cap'))
    if stored_cap ~= nil then
        capacity = stored_cap
    end
    if capacity ~= nil and capacity >= 0 then
        local tokens = tonumber(redis.call('HGET', KEYS[5], 'tokens'))
        if tokens ~= nil then
            tokens = tokens + est_tokens
            if tokens > capacity then
                tokens = capacity
            end
            redis.call('HSET', KEYS[5], 'tokens', string.format('%.6f', tokens))
        end
    end
end

return { 1, max_freeze }
