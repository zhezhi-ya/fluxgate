-- 流式期间在途预冻结凭证续租（DEV_SPEC 6.10.3 第 2 条）：
--   KEYS[1] = quota:reservation:{req_id}
--   KEYS[2] = quota:inflight_zset
--   ARGV[1] = req_id
--   ARGV[2] = ttl_ms（正整数，毫秒）
--
-- 返回：
--   1 = 凭证仍存在，已用 ZADD XX 刷新 inflight_zset 过期分数并顺延 Hash 安全兜底 PEXPIRE
--   0 = 凭证已结算或已被回收，零写入（绝不复活已清理成员）

if KEYS[1] == nil or KEYS[1] == '' or KEYS[2] == nil or KEYS[2] == '' then
    return redis.error_reply('ERR missing renew keys')
end

local req_id = ARGV[1]
if req_id == nil or req_id == '' then
    return redis.error_reply('ERR invalid req_id')
end

local raw_ttl = ARGV[2]
if raw_ttl == nil or not string.match(raw_ttl, '^%d+$') then
    return redis.error_reply('ERR invalid ttl_ms')
end
local ttl_ms = tonumber(raw_ttl)
if ttl_ms == nil or not (ttl_ms > 0) or ttl_ms == math.huge then
    return redis.error_reply('ERR invalid ttl_ms')
end

if redis.call('EXISTS', KEYS[1]) == 0 then
    return 0
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

redis.call('ZADD', KEYS[2], 'XX', string.format('%.0f', now_ms + ttl_ms), req_id)

local safe_pexpire = math.max(ttl_ms * 10, 86400000)
if redis.call('PTTL', KEYS[1]) < safe_pexpire then
    redis.call('PEXPIRE', KEYS[1], string.format('%.0f', safe_pexpire))
end

return 1
