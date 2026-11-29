-- 冷启动余额懒加载原子初始化（DEV_SPEC 6.10.2）：
--   KEYS[1] = quota:balance:{tid}
--   KEYS[2] = quota:recharge_watermark:{tid}
--   ARGV[1] = init_balance（非负整数，微元）
--   ARGV[2] = max_recharge_id（非负整数，快照内最大 RECHARGE 流水 ID）
--
-- 返回：
--   1 = KEYS[1] 原先不存在，已原子写入余额与充值水位
--   0 = KEYS[1] 已存在，保持原状不覆盖

if KEYS[1] == nil or KEYS[1] == '' or KEYS[2] == nil or KEYS[2] == '' then
    return redis.error_reply('ERR missing balance or watermark key')
end

local raw_balance = ARGV[1]
if raw_balance == nil or not string.match(raw_balance, '^%d+$') then
    return redis.error_reply('ERR invalid init_balance')
end
local init_balance = tonumber(raw_balance)
if init_balance == nil or init_balance < 0 or init_balance == math.huge then
    return redis.error_reply('ERR invalid init_balance')
end

local raw_wm = ARGV[2]
if raw_wm == nil or not string.match(raw_wm, '^%d+$') then
    return redis.error_reply('ERR invalid max_recharge_id')
end
local max_recharge_id = tonumber(raw_wm)
if max_recharge_id == nil or max_recharge_id < 0 or max_recharge_id == math.huge then
    return redis.error_reply('ERR invalid max_recharge_id')
end

local function max_uint_str(a_raw, b_raw)
    local a = tostring(a_raw or '0')
    if not string.match(a, '^%d+$') then
        a = '0'
    else
        a = string.gsub(a, '^0+', '')
        if a == '' then a = '0' end
    end
    local b = tostring(b_raw or '0')
    if not string.match(b, '^%d+$') then
        b = '0'
    else
        b = string.gsub(b, '^0+', '')
        if b == '' then b = '0' end
    end
    if #a ~= #b then
        return (#a > #b) and a or b
    end
    return (a >= b) and a or b
end

if redis.call('EXISTS', KEYS[1]) == 0 then
    local norm_balance = string.gsub(raw_balance, '^0+', '')
    if norm_balance == '' then norm_balance = '0' end
    local cur_wm_raw = redis.call('GET', KEYS[2])
    local cur_wm = tonumber(cur_wm_raw or '0') or 0
    local _ = math.max(cur_wm, max_recharge_id)
    local next_wm = max_uint_str(cur_wm_raw or '0', raw_wm)
    redis.call('SET', KEYS[1], norm_balance)
    redis.call('SET', KEYS[2], next_wm)
    return 1
end

return 0
