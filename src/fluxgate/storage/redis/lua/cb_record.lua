-- 分布式三态熔断器结果记录与状态转移（DEV_SPEC 6.11.2）：
--   KEYS[1] = cb:channel:{channel_id}   HASH  state, epoch, opened_at_ms, open_until_ms,
--                                             probe_id, probe_expires_at_ms
--   KEYS[2] = cb:failures:{channel_id}  ZSET  score=now_ms, member=attempt_id
--
--   ARGV[1] = attempt_id         本次上游尝试唯一标识（非空字符串）
--   ARGV[2] = mode               准入时的模式（"closed" | "half_open"）
--   ARGV[3] = acquire_epoch      准入时的 epoch（非负整数，拦截跨周期滞后慢请求）
--   ARGV[4] = event              结果事件（"success" | "failure" | "abort_probe"）
--   ARGV[5] = window_ms          CLOSED 态失败滑动窗口毫秒数（正数）
--   ARGV[6] = failure_threshold  触发 OPEN 的窗口失败次数阈值（正整数）
--   ARGV[7] = open_cooldown_ms   OPEN 态冷却毫秒数（正数）
--   ARGV[8] = state_ttl_ms       KEYS[1] 安全兜底过期毫秒数（正数）
--
-- 返回 {new_state, transitioned}（transitioned 属于 {0, 1}）

if KEYS[1] == nil or KEYS[1] == '' or KEYS[2] == nil or KEYS[2] == '' then
    return redis.error_reply('ERR missing circuit breaker keys')
end

local attempt_id = ARGV[1]
if attempt_id == nil or attempt_id == '' then
    return redis.error_reply('ERR invalid attempt_id')
end

local mode = ARGV[2]
if mode ~= 'closed' and mode ~= 'half_open' then
    return redis.error_reply('ERR invalid mode')
end

local acquire_epoch = tonumber(ARGV[3])
if
    acquire_epoch == nil
    or acquire_epoch < 0
    or acquire_epoch == math.huge
    or math.floor(acquire_epoch) ~= acquire_epoch
then
    return redis.error_reply('ERR invalid acquire_epoch')
end

local event = ARGV[4]
if event ~= 'success' and event ~= 'failure' and event ~= 'abort_probe' then
    return redis.error_reply('ERR invalid event')
end

local window_ms = tonumber(ARGV[5])
if window_ms == nil or not (window_ms > 0) or window_ms == math.huge then
    return redis.error_reply('ERR invalid window_ms')
end

local failure_threshold = tonumber(ARGV[6])
if
    failure_threshold == nil
    or failure_threshold < 1
    or failure_threshold == math.huge
    or math.floor(failure_threshold) ~= failure_threshold
then
    return redis.error_reply('ERR invalid failure_threshold')
end

local open_cooldown_ms = tonumber(ARGV[7])
if open_cooldown_ms == nil or not (open_cooldown_ms > 0) or open_cooldown_ms == math.huge then
    return redis.error_reply('ERR invalid open_cooldown_ms')
end

local state_ttl_ms = tonumber(ARGV[8])
if state_ttl_ms == nil or not (state_ttl_ms > 0) or state_ttl_ms == math.huge then
    return redis.error_reply('ERR invalid state_ttl_ms')
end
local ttl = math.floor(state_ttl_ms)

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local fields = redis.call('HMGET', KEYS[1], 'state', 'epoch', 'probe_id')
local cur_state = fields[1]
if not cur_state or cur_state == '' then
    cur_state = 'closed'
end
if cur_state ~= 'closed' and cur_state ~= 'open' and cur_state ~= 'half_open' then
    return redis.error_reply('ERR corrupt circuit breaker state')
end

local cur_epoch = tonumber(fields[2]) or 0
cur_epoch = math.floor(cur_epoch)
if cur_epoch < 0 then
    cur_epoch = 0
end
local cur_probe = fields[3] or ''

-- 1. 放弃探测（如客户端 4xx、断连、全局连接池超时）：仅释放当前探测租约，不计失败、不改状态
if event == 'abort_probe' then
    if mode == 'half_open' and cur_state == 'half_open' and cur_probe == attempt_id then
        redis.call('HSET', KEYS[1], 'probe_id', '', 'probe_expires_at_ms', '0')
        if redis.call('PTTL', KEYS[1]) < ttl then
            redis.call('PEXPIRE', KEYS[1], ttl)
        end
    end
    return { cur_state, 0 }
end

-- 2. HALF_OPEN 探测结果：仅当自身仍持有当前唯一探测名额时生效
if mode == 'half_open' then
    if cur_state ~= 'half_open' or cur_probe ~= attempt_id then
        return { cur_state, 0 }
    end

    local next_epoch = cur_epoch + 1
    if event == 'success' then
        redis.call(
            'HSET',
            KEYS[1],
            'state',
            'closed',
            'epoch',
            string.format('%.0f', next_epoch),
            'opened_at_ms',
            '0',
            'open_until_ms',
            '0',
            'probe_id',
            '',
            'probe_expires_at_ms',
            '0'
        )
        if redis.call('PTTL', KEYS[1]) < ttl then
            redis.call('PEXPIRE', KEYS[1], ttl)
        end
        redis.call('DEL', KEYS[2])
        return { 'closed', 1 }
    end

    -- event == 'failure'：重新进入 OPEN 冷却期
    local open_until = math.floor(now_ms + open_cooldown_ms)
    redis.call(
        'HSET',
        KEYS[1],
        'state',
        'open',
        'epoch',
        string.format('%.0f', next_epoch),
        'opened_at_ms',
        string.format('%.0f', now_ms),
        'open_until_ms',
        string.format('%.0f', open_until),
        'probe_id',
        '',
        'probe_expires_at_ms',
        '0'
    )
    if redis.call('PTTL', KEYS[1]) < ttl then
        redis.call('PEXPIRE', KEYS[1], ttl)
    end
    return { 'open', 1 }
end

-- 3. CLOSED 态结果处理
if event == 'success' then
    return { cur_state, 0 }
end

-- 跨周期滞后慢请求防御：准入代数落后于当前代数，或当前已非 CLOSED 态，直接忽略
if acquire_epoch < cur_epoch or cur_state ~= 'closed' then
    return { cur_state, 0 }
end

redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now_ms - window_ms)
redis.call('ZADD', KEYS[2], now_ms, attempt_id)
local failures_ttl = math.floor(window_ms + 60000)
if redis.call('PTTL', KEYS[2]) < failures_ttl then
    redis.call('PEXPIRE', KEYS[2], failures_ttl)
end

if redis.call('ZCARD', KEYS[2]) >= failure_threshold then
    local next_epoch = cur_epoch + 1
    local open_until = math.floor(now_ms + open_cooldown_ms)
    redis.call(
        'HSET',
        KEYS[1],
        'state',
        'open',
        'epoch',
        string.format('%.0f', next_epoch),
        'opened_at_ms',
        string.format('%.0f', now_ms),
        'open_until_ms',
        string.format('%.0f', open_until),
        'probe_id',
        '',
        'probe_expires_at_ms',
        '0'
    )
    if redis.call('PTTL', KEYS[1]) < ttl then
        redis.call('PEXPIRE', KEYS[1], ttl)
    end
    return { 'open', 1 }
end

return { 'closed', 0 }
