-- 流式请求前额度原子预冻结（DEV_SPEC 6.10.3 第 1~3 条）：
--   KEYS[1] = quota:balance:{tid}
--   KEYS[2] = quota:reservation:{req_id}
--   KEYS[3] = quota:inflight_zset
--   ARGV[1] = req_id（服务端内部 UUID4）
--   ARGV[2] = tenant_id（正整数）
--   ARGV[3] = api_key_id（正整数）
--   ARGV[4] = model（逻辑模型名）
--   ARGV[5] = max_freeze（非负整数，微元）
--   ARGV[6] = est_tokens（非负整数；若 lease.is_noop 为真则传 0）
--   ARGV[7] = tpm_limit（非负整数）
--   ARGV[8] = reservation_ttl_ms（正整数，毫秒）
--   ARGV[9] = hash_pexpire_ms（可选，正整数；安全兜底至少 max(ttl_ms * 10, 86_400_000)）
--
-- 返回 {code, balance_micros}：
--   {-1, 0}                 = KEYS[1] 不存在，需触发冷启动带锁懒加载
--   {0, current_balance}    = 余额 < max_freeze，拒绝并抛 402 insufficient_quota
--   {1, remaining_balance}  = 预冻结并登记成功（若 KEYS[2] 已存在则幂等返回当前余额）

if KEYS[1] == nil or KEYS[1] == '' or KEYS[2] == nil or KEYS[2] == '' or KEYS[3] == nil or KEYS[3] == '' then
    return redis.error_reply('ERR missing prefreeze keys')
end

local req_id = ARGV[1]
if req_id == nil or req_id == '' then
    return redis.error_reply('ERR invalid req_id')
end

local raw_tid = ARGV[2]
if raw_tid == nil or not string.match(raw_tid, '^%d+$') or tonumber(raw_tid) <= 0 then
    return redis.error_reply('ERR invalid tenant_id')
end

local raw_kid = ARGV[3]
if raw_kid == nil or not string.match(raw_kid, '^%d+$') or tonumber(raw_kid) <= 0 then
    return redis.error_reply('ERR invalid api_key_id')
end

local model = ARGV[4]
if model == nil or model == '' then
    return redis.error_reply('ERR invalid model')
end

local raw_freeze = ARGV[5]
if raw_freeze == nil or not string.match(raw_freeze, '^%d+$') then
    return redis.error_reply('ERR invalid max_freeze')
end
local max_freeze = tonumber(raw_freeze)
if max_freeze == nil or max_freeze < 0 or max_freeze == math.huge then
    return redis.error_reply('ERR invalid max_freeze')
end

local raw_est = ARGV[6]
if raw_est == nil or not string.match(raw_est, '^%d+$') then
    return redis.error_reply('ERR invalid est_tokens')
end
local est_tokens = tonumber(raw_est)
if est_tokens == nil or est_tokens < 0 or est_tokens == math.huge then
    return redis.error_reply('ERR invalid est_tokens')
end

local raw_tpm = ARGV[7]
if raw_tpm == nil or not string.match(raw_tpm, '^%d+$') then
    return redis.error_reply('ERR invalid tpm_limit')
end
local tpm_limit = tonumber(raw_tpm)
if tpm_limit == nil or tpm_limit < 0 or tpm_limit == math.huge then
    return redis.error_reply('ERR invalid tpm_limit')
end

local raw_ttl = ARGV[8]
if raw_ttl == nil or not string.match(raw_ttl, '^%d+$') then
    return redis.error_reply('ERR invalid reservation_ttl_ms')
end
local ttl_ms = tonumber(raw_ttl)
if ttl_ms == nil or not (ttl_ms > 0) or ttl_ms == math.huge then
    return redis.error_reply('ERR invalid reservation_ttl_ms')
end

local min_pexpire = math.max(ttl_ms * 10, 86400000)
local hash_pexpire_ms = min_pexpire
if ARGV[9] ~= nil and ARGV[9] ~= '' then
    if not string.match(ARGV[9], '^%d+$') then
        return redis.error_reply('ERR invalid hash_pexpire_ms')
    end
    local parsed_pexpire = tonumber(ARGV[9])
    if parsed_pexpire == nil or not (parsed_pexpire > 0) or parsed_pexpire == math.huge then
        return redis.error_reply('ERR invalid hash_pexpire_ms')
    end
    hash_pexpire_ms = math.max(parsed_pexpire, min_pexpire)
end

-- 幂等返回：同一 internal_request_id 已预冻结成功则不重复扣减
if redis.call('EXISTS', KEYS[2]) == 1 then
    local existing_bal = tonumber(redis.call('GET', KEYS[1]) or '0') or 0
    return { 1, existing_bal }
end

local raw_bal = redis.call('GET', KEYS[1])
if raw_bal == false then
    return { -1, 0 }
end

local bal = tonumber(raw_bal)
if bal == nil then
    return redis.error_reply('ERR corrupt quota balance')
end

if bal < max_freeze then
    return { 0, bal }
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local remaining = bal
if max_freeze > 0 then
    remaining = redis.call('DECRBY', KEYS[1], raw_freeze)
end

redis.call(
    'HSET',
    KEYS[2],
    'tenant_id',
    raw_tid,
    'api_key_id',
    raw_kid,
    'model',
    model,
    'max_freeze',
    raw_freeze,
    'est_tokens',
    raw_est,
    'tpm_limit',
    raw_tpm,
    'created_at_ms',
    string.format('%.0f', now_ms)
)
redis.call('PEXPIRE', KEYS[2], string.format('%.0f', hash_pexpire_ms))
redis.call('ZADD', KEYS[3], string.format('%.0f', now_ms + ttl_ms), req_id)

return { 1, remaining }
