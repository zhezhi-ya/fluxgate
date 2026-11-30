-- 分布式三态熔断器请求前准入与 HALF_OPEN 唯一探测抢占（DEV_SPEC 6.11.2）：
--   KEYS[1] = cb:channel:{channel_id}   HASH  state, epoch, opened_at_ms, open_until_ms,
--                                             probe_id, probe_expires_at_ms
--   KEYS[2] = cb:failures:{channel_id}  ZSET  score=now_ms, member=attempt_id
--
--   ARGV[1] = attempt_id        本次上游尝试唯一标识（非空字符串）
--   ARGV[2] = open_cooldown_ms  OPEN 态冷却毫秒数（正数）
--   ARGV[3] = probe_lease_ms    HALF_OPEN 单探测租约毫秒数（正数，防探测进程崩溃永久卡死）
--   ARGV[4] = state_ttl_ms      KEYS[1] 安全兜底过期毫秒数（正数）
--
-- 返回 {allowed_code, mode_or_state, epoch, retry_after_ms}：
--   {1, "closed", epoch, 0}                = CLOSED 正常放行
--   {2, "half_open", epoch, 0}             = HALF_OPEN 唯一探测放行（含 OPEN 冷却到期转入或超时重获）
--   {0, "open", epoch, retry_after_ms}     = OPEN 冷却期内拒绝
--   {0, "half_open", epoch, retry_after_ms}= HALF_OPEN 探测名额已被占用，拒绝并发请求

if KEYS[1] == nil or KEYS[1] == '' or KEYS[2] == nil or KEYS[2] == '' then
    return redis.error_reply('ERR missing circuit breaker keys')
end

local attempt_id = ARGV[1]
if attempt_id == nil or attempt_id == '' then
    return redis.error_reply('ERR invalid attempt_id')
end

local open_cooldown_ms = tonumber(ARGV[2])
if open_cooldown_ms == nil or not (open_cooldown_ms > 0) or open_cooldown_ms == math.huge then
    return redis.error_reply('ERR invalid open_cooldown_ms')
end

local probe_lease_ms = tonumber(ARGV[3])
if probe_lease_ms == nil or not (probe_lease_ms > 0) or probe_lease_ms == math.huge then
    return redis.error_reply('ERR invalid probe_lease_ms')
end

local state_ttl_ms = tonumber(ARGV[4])
if state_ttl_ms == nil or not (state_ttl_ms > 0) or state_ttl_ms == math.huge then
    return redis.error_reply('ERR invalid state_ttl_ms')
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local fields = redis.call(
    'HMGET',
    KEYS[1],
    'state',
    'epoch',
    'open_until_ms',
    'probe_id',
    'probe_expires_at_ms'
)

local state = fields[1]
if not state or state == '' then
    state = 'closed'
end

local epoch = tonumber(fields[2]) or 0
epoch = math.floor(epoch)
if epoch < 0 then
    epoch = 0
end

local open_until_ms = tonumber(fields[3]) or 0
local probe_id = fields[4] or ''
local probe_expires_at_ms = tonumber(fields[5]) or 0

if state == 'closed' then
    return { 1, 'closed', epoch, 0 }
end

if state == 'open' then
    if now_ms < open_until_ms then
        local retry_after = math.ceil(open_until_ms - now_ms)
        if retry_after < 1 then
            retry_after = 1
        end
        return { 0, 'open', epoch, retry_after }
    end

    -- 冷却期已满：原子切换为 half_open 并授予当前请求唯一探测租约
    local lease_until = math.floor(now_ms + probe_lease_ms)
    redis.call(
        'HSET',
        KEYS[1],
        'state',
        'half_open',
        'epoch',
        string.format('%.0f', epoch),
        'probe_id',
        attempt_id,
        'probe_expires_at_ms',
        string.format('%.0f', lease_until)
    )
    local ttl = math.floor(math.max(state_ttl_ms, probe_lease_ms + 60000))
    if redis.call('PTTL', KEYS[1]) < ttl then
        redis.call('PEXPIRE', KEYS[1], ttl)
    end
    return { 2, 'half_open', epoch, 0 }
end

if state == 'half_open' then
    if probe_id == '' or now_ms >= probe_expires_at_ms then
        -- 前序探测已通过 abort_probe 释放，或探测进程崩溃超时自愈：授予新探测租约
        local lease_until = math.floor(now_ms + probe_lease_ms)
        redis.call(
            'HSET',
            KEYS[1],
            'probe_id',
            attempt_id,
            'probe_expires_at_ms',
            string.format('%.0f', lease_until)
        )
        local ttl = math.floor(math.max(state_ttl_ms, probe_lease_ms + 60000))
        if redis.call('PTTL', KEYS[1]) < ttl then
            redis.call('PEXPIRE', KEYS[1], ttl)
        end
        return { 2, 'half_open', epoch, 0 }
    end

    local retry_after = math.ceil(probe_expires_at_ms - now_ms)
    if retry_after < 1 then
        retry_after = 1
    end
    return { 0, 'half_open', epoch, retry_after }
end

return redis.error_reply('ERR corrupt circuit breaker state')
