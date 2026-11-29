-- 充值同步水位去重原子增量（DEV_SPEC 6.10.2 / 强约束 3）：
--   KEYS[1] = quota:balance:{tid}
--   KEYS[2] = quota:recharge_watermark:{tid}（当 ledger_id > 0 时必填）
--   KEYS[3] = quota:recharge_applied:{ledger_id}（当 ledger_id > 0 时必填）
--   ARGV[1] = amount_micros（正整数，微元）
--   ARGV[2] = ledger_id（可选，非负整数；生产充值传 >=1 的流水 ID，缺省 0 兼容旧单测）
--   ARGV[3] = applied_ttl_seconds（可选，正整数，默认 600）
--
-- 返回：
--   - KEYS[1] 不存在 → nil/false（不创建余额 Key，留给冷启动懒加载从 MySQL 重建）
--   - ledger_id > 0 且 ledger_id <= watermark → 当前余额（已包含在懒加载/对账快照中，跳过防双倍加款）
--   - ledger_id > 0 且 KEYS[3] 已存在 → 当前余额（该流水已应用过，跳过防重）
--   - 否则 → INCRBY KEYS[1] amount_micros（并当 ledger_id > 0 时写入 KEYS[3] EX applied_ttl），返回新余额

if KEYS[1] == nil or KEYS[1] == '' then
    return redis.error_reply('ERR missing balance key')
end

local raw_amount = ARGV[1]
if raw_amount == nil or not string.match(raw_amount, '^%d+$') then
    return redis.error_reply('ERR invalid amount_micros')
end
local amount = tonumber(raw_amount)
if amount == nil or not (amount > 0) or amount == math.huge then
    return redis.error_reply('ERR invalid amount_micros')
end

local ledger_id = 0
if ARGV[2] ~= nil and ARGV[2] ~= '' then
    if not string.match(ARGV[2], '^%d+$') then
        return redis.error_reply('ERR invalid ledger_id')
    end
    ledger_id = tonumber(ARGV[2])
    if ledger_id == nil or ledger_id < 0 or ledger_id == math.huge then
        return redis.error_reply('ERR invalid ledger_id')
    end
end

local applied_ttl = 600
if ARGV[3] ~= nil and ARGV[3] ~= '' then
    if not string.match(ARGV[3], '^%d+$') then
        return redis.error_reply('ERR invalid applied_ttl_seconds')
    end
    applied_ttl = tonumber(ARGV[3])
    if applied_ttl == nil or not (applied_ttl > 0) or applied_ttl == math.huge then
        return redis.error_reply('ERR invalid applied_ttl_seconds')
    end
end

if redis.call('EXISTS', KEYS[1]) == 0 then
    return false
end

if ledger_id > 0 then
    if KEYS[2] == nil or KEYS[2] == '' or KEYS[3] == nil or KEYS[3] == '' then
        return redis.error_reply('ERR missing watermark or applied key')
    end

    local raw_wm = redis.call('GET', KEYS[2])
    local watermark = 0
    if raw_wm ~= false then
        watermark = tonumber(raw_wm)
        if watermark == nil then
            return redis.error_reply('ERR corrupt recharge watermark')
        end
    end

    if ledger_id <= watermark then
        local cur = tonumber(redis.call('GET', KEYS[1]))
        if cur == nil then
            return redis.error_reply('ERR invalid balance value')
        end
        return cur
    end

    if redis.call('EXISTS', KEYS[3]) == 1 then
        local cur = tonumber(redis.call('GET', KEYS[1]))
        if cur == nil then
            return redis.error_reply('ERR invalid balance value')
        end
        return cur
    end

    local new_bal = redis.call('INCRBY', KEYS[1], raw_amount)
    redis.call('SET', KEYS[3], '1', 'EX', string.format('%.0f', applied_ttl))
    return new_bal
end

return redis.call('INCRBY', KEYS[1], raw_amount)
