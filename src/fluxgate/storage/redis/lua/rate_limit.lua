-- 多维原子限流（DEV_SPEC 6.9.2）：RPM 滑动窗口 + TPM 令牌桶 + 租户并发租约，全有或全无。
--
-- KEYS[1] = rl:rpm:{key_id}         ZSET   score=Redis 毫秒时间戳, member=request_id
-- KEYS[2] = rl:tpm:{key_id}         HASH   tokens(浮点), ts(毫秒), cap(当前生效容量)
-- KEYS[3] = conc:tenant:{tenant_id} ZSET   score=租约过期毫秒时间戳, member=request_id
-- ARGV    = request_id, rpm_limit, tpm_limit, est_tokens, concurrency_limit, lease_ttl_ms, window_ms
--
-- 返回 {code, retry_after_ms}：
--   0 = 通过
--   1 = RPM 超限
--   2 = TPM 超限
--   3 = 并发超限
--   4 = 单请求超过 TPM 桶容量（永远无法通过）
--
-- 原子性与无半途副作用保证：
--   1. Redis 单线程串行执行 Lua，脚本期间无其他命令穿插；
--   2. 先做全维度判定（仅对 ZSET 执行惰性过期清理，不创建新 Key、不扣减令牌、不写入成员），
--      全部通过后才统一写入 KEYS[1..3]；任一维度拒绝则零扣减、零残留；
--   3. 时间戳一律取自 Lua 内 redis.call('TIME')（毫秒），不依赖客户端时钟。

local request_id = ARGV[1]
if request_id == nil or request_id == '' then
    return redis.error_reply('ERR invalid request_id')
end
local rpm_limit = tonumber(ARGV[2])
if rpm_limit == nil or not (rpm_limit >= 0) or rpm_limit == math.huge then
    return redis.error_reply('ERR invalid rpm_limit')
end
local tpm_limit = tonumber(ARGV[3])
if tpm_limit == nil or not (tpm_limit >= 0) or tpm_limit == math.huge then
    return redis.error_reply('ERR invalid tpm_limit')
end
local est_tokens = tonumber(ARGV[4])
if est_tokens == nil or not (est_tokens >= 0) or est_tokens == math.huge then
    return redis.error_reply('ERR invalid est_tokens')
end
local concurrency_limit = tonumber(ARGV[5])
if concurrency_limit == nil or not (concurrency_limit >= 0) or concurrency_limit == math.huge then
    return redis.error_reply('ERR invalid concurrency_limit')
end
local lease_ttl_ms = tonumber(ARGV[6])
if lease_ttl_ms == nil or not (lease_ttl_ms > 0) or lease_ttl_ms == math.huge then
    return redis.error_reply('ERR invalid lease_ttl_ms')
end
local window_ms = tonumber(ARGV[7])
if window_ms == nil or not (window_ms > 0) or window_ms == math.huge then
    return redis.error_reply('ERR invalid window_ms')
end

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local OK = 0
local E_RPM = 1
local E_TPM = 2
local E_CONC = 3
local E_TOO_LARGE = 4

-- ---------------------------------------------------------------- 4. 单请求超过桶容量
if tpm_limit <= 0 or est_tokens > tpm_limit then
    return { E_TOO_LARGE, 0 }
end
if est_tokens <= 0 then
    return redis.error_reply('ERR invalid est_tokens')
end

-- ---------------------------------------------------------------- 1. RPM 滑动窗口判定
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window_ms)
if redis.call('ZCARD', KEYS[1]) >= rpm_limit then
    local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
    local retry_after = window_ms
    if oldest[2] ~= nil then
        retry_after = math.ceil(tonumber(oldest[2]) + window_ms - now)
    end
    if retry_after < 1 then
        retry_after = 1
    end
    return { E_RPM, retry_after }
end

-- ---------------------------------------------------------------- 2. TPM 令牌桶判定
local capacity = tpm_limit
local bucket = redis.call('HMGET', KEYS[2], 'tokens', 'ts')
local tokens
if bucket[1] == false or bucket[2] == false then
    tokens = capacity -- 初始满桶
else
    tokens = tonumber(bucket[1])
    local elapsed = now - tonumber(bucket[2])
    if elapsed < 0 then
        elapsed = 0 -- 防御时钟回拨
    end
    tokens = tokens + elapsed * capacity / 60000 -- 补充速率 = tpm_limit / 60 每秒
    if tokens > capacity then
        tokens = capacity -- 空闲封顶及 tpm_limit 下调截断
    end
end
if tokens < est_tokens then
    local retry_after = math.ceil((est_tokens - tokens) * 60000 / capacity)
    if retry_after < 1 then
        retry_after = 1
    end
    return { E_TPM, retry_after }
end

-- ---------------------------------------------------------------- 3. 并发租约判定
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now) -- 强杀遗留过期租约自愈
if redis.call('ZCARD', KEYS[3]) >= concurrency_limit then
    return { E_CONC, 1000 }
end

-- ---------------------------------------------------------------- 提交：三维度全部通过
local rpm_ttl = window_ms + 1000
redis.call('ZADD', KEYS[1], now, request_id)
if redis.call('PTTL', KEYS[1]) < rpm_ttl then
    redis.call('PEXPIRE', KEYS[1], rpm_ttl)
end

local tpm_ttl = 3600000
redis.call(
    'HSET',
    KEYS[2],
    'tokens',
    string.format('%.6f', tokens - est_tokens),
    'ts',
    string.format('%.0f', now),
    'cap',
    capacity
)
if redis.call('PTTL', KEYS[2]) < tpm_ttl then
    redis.call('PEXPIRE', KEYS[2], tpm_ttl)
end

local conc_ttl = lease_ttl_ms + 1000
redis.call('ZADD', KEYS[3], now + lease_ttl_ms, request_id)
if redis.call('PTTL', KEYS[3]) < conc_ttl then
    redis.call('PEXPIRE', KEYS[3], conc_ttl)
end

return { OK, 0 }
