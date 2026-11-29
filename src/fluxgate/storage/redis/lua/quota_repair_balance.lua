-- 对账阶段 2：1.3 资金不变式无锁乐观 CAS 修复脚本（DEV_SPEC 1.3 / 6.10.4）。
--
-- KEYS[1]    = quota:balance:{tid}
-- KEYS[2]    = quota:recharge_watermark:{tid}
-- KEYS[3]    = quota:inflight_zset
-- KEYS[4]    = stream:billing_ledger
-- KEYS[5..N] = 采集阶段观测到的该租户 quota:reservation:{req_id} 键（兜底覆盖未入 inflight_zset 的凭证）
--
-- ARGV[1] = tid                        租户 ID 字符串
-- ARGV[2] = expected_has_balance       "1" 或 "0"
-- ARGV[3] = expected_current_balance   采集时 GET quota:balance:{tid} 原值（不存在时为 ""）
-- ARGV[4] = expected_inflight_sum      采集时该租户在途 reservation 的 max_freeze 之和
-- ARGV[5] = expected_inflight_count    采集时该租户在途 reservation 条数
-- ARGV[6] = expected_last_stream_id    采集时 stream:billing_ledger 的 last-generated-id（不存在为 "0-0"）
-- ARGV[7] = expected_new_balance       根据 MySQL 快照算出的期望可用余额（>= 0）
-- ARGV[8] = max_recharge_id            MySQL 快照中的最大 RECHARGE 流水 ID（>= 0）
--
-- 返回：
--   1 = Redis 指纹完全一致，已原子覆盖 quota:balance:{tid} 与 quota:recharge_watermark:{tid}
--   0 = [T_a, T_c] 期间发生并发预冻结/结算/充值变更，放弃本次覆盖（由调用方按需重试）

local tid_str = ARGV[1]
if tid_str == nil or tid_str == '' then
    return redis.error_reply('ERR invalid tenant_id')
end

local expected_has_balance = tonumber(ARGV[2])
if expected_has_balance ~= 0 and expected_has_balance ~= 1 then
    return redis.error_reply('ERR invalid expected_has_balance')
end

local expected_balance_raw = ARGV[3] or ''
local expected_inflight_sum = tonumber(ARGV[4])
local expected_inflight_count = tonumber(ARGV[5])
local expected_last_stream_id = ARGV[6] or '0-0'
local raw_new_balance = ARGV[7]
local raw_max_recharge_id = ARGV[8]
local new_balance = (raw_new_balance ~= nil and string.match(raw_new_balance, '^%d+$'))
    and tonumber(raw_new_balance)
    or nil
local max_recharge_id = (raw_max_recharge_id ~= nil and string.match(raw_max_recharge_id, '^%d+$'))
    and tonumber(raw_max_recharge_id)
    or nil

if expected_inflight_sum == nil or expected_inflight_sum < 0 then
    return redis.error_reply('ERR invalid expected_inflight_sum')
end
if expected_inflight_count == nil or expected_inflight_count < 0 then
    return redis.error_reply('ERR invalid expected_inflight_count')
end
if new_balance == nil or new_balance < 0 or new_balance == math.huge then
    return redis.error_reply('ERR invalid new_balance')
end
if max_recharge_id == nil or max_recharge_id < 0 or max_recharge_id == math.huge then
    return redis.error_reply('ERR invalid max_recharge_id')
end

-- 1. 核对 quota:balance:{tid} 是否与采集瞬间一致
local cur_has_balance = redis.call('EXISTS', KEYS[1])
if cur_has_balance ~= expected_has_balance then
    return 0
end
if cur_has_balance == 1 then
    local cur_balance_raw = redis.call('GET', KEYS[1])
    if cur_balance_raw ~= expected_balance_raw then
        return 0
    end
end

-- 2. 核对 stream:billing_ledger 最后生成 ID（任何新结算 XADD 都会推进 last-generated-id，而 XTRIM 不影响）
local cur_last_stream_id = '0-0'
if redis.call('EXISTS', KEYS[4]) == 1 then
    local info = redis.call('XINFO', 'STREAM', KEYS[4])
    for i = 1, #info, 2 do
        if info[i] == 'last-generated-id' then
            cur_last_stream_id = tostring(info[i + 1])
            break
        end
    end
end
if cur_last_stream_id ~= expected_last_stream_id then
    return 0
end

-- 3. 核对该租户当前在途 reservation 集合的冻结总额与条数
local seen = {}
local cur_inflight_sum = 0
local cur_inflight_count = 0

local function inspect_reservation(res_key)
    if res_key == nil or res_key == '' or seen[res_key] then
        return
    end
    seen[res_key] = true
    if redis.call('EXISTS', res_key) == 1 then
        local res_tid = redis.call('HGET', res_key, 'tenant_id')
        if res_tid == tid_str then
            cur_inflight_count = cur_inflight_count + 1
            local mf = tonumber(redis.call('HGET', res_key, 'max_freeze')) or 0
            if mf > 0 then
                cur_inflight_sum = cur_inflight_sum + mf
            end
        end
    end
end

local zmembers = redis.call('ZRANGE', KEYS[3], 0, -1)
for i = 1, #zmembers do
    inspect_reservation('quota:reservation:' .. zmembers[i])
end
for i = 5, #KEYS do
    inspect_reservation(KEYS[i])
end

if cur_inflight_sum ~= expected_inflight_sum or cur_inflight_count ~= expected_inflight_count then
    return 0
end

-- 4. 指纹完全吻合：原子写入期望余额并按单调不减原则推进充值水位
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

local norm_balance = string.gsub(raw_new_balance, '^0+', '')
if norm_balance == '' then norm_balance = '0' end
local cur_wm_raw = redis.call('GET', KEYS[2])
local cur_wm = tonumber(cur_wm_raw or '0') or 0
local _ = math.max(cur_wm, max_recharge_id)
local next_wm = max_uint_str(cur_wm_raw or '0', raw_max_recharge_id)

redis.call('SET', KEYS[1], norm_balance)
redis.call('SET', KEYS[2], next_wm)
return 1
