-- 幂等结算与多退少补 + 释放并发槽 + 回补 TPM + 双 Stream 投递（DEV_SPEC 6.10.3 第 4~6 条）：
--   KEYS[1] = quota:reservation:{req_id}
--   KEYS[2] = quota:balance:{tid}
--   KEYS[3] = quota:inflight_zset
--   KEYS[4] = conc:tenant:{tid}
--   KEYS[5] = rl:tpm:{key_id}
--   KEYS[6] = stream:billing_ledger（严禁 MAXLEN ~）
--   KEYS[7] = stream:request_logs（MAXLEN ~ 100000）
--
--   ARGV[1]  = internal_request_id
--   ARGV[2]  = trace_request_id（链路 X-Request-ID，为空时回退 internal_request_id）
--   ARGV[3]  = actual_cost（非负整数，微元；脚本内再次按 max_freeze 封顶防御）
--   ARGV[4]  = prompt_tokens（非负整数）
--   ARGV[5]  = completion_tokens（非负整数）
--   ARGV[6]  = usage_source（"upstream" | "estimated" | "none"）
--   ARGV[7]  = tpm_refund（非负整数；lease.is_noop 时调用方传 0）
--   ARGV[8]  = channel_id（整数字符串或 ""）
--   ARGV[9]  = ttft_ms（非负整数字符串或 ""）
--   ARGV[10] = latency_ms（非负整数）
--   ARGV[11] = is_stream（"1" | "0"）
--   ARGV[12] = fallback_count（非负整数，如 "0"）
--   ARGV[13] = status_code（正整数，HTTP/内部状态码）
--   ARGV[14] = outcome（"completed" | "client_disconnected" | "upstream_aborted" | "upstream_error"）
--
-- 返回 {settled_flag, actual_cost}：
--   {0, 0}           = KEYS[1] 已不存在（已被结算或被 Reconciler 回收），零副作用
--   {1, actual_cost} = 本次原子完成全部结算副作用

for i = 1, 7 do
    if KEYS[i] == nil or KEYS[i] == '' then
        return redis.error_reply('ERR missing settle key at index ' .. i)
    end
end

local internal_req_id = ARGV[1]
if internal_req_id == nil or internal_req_id == '' then
    return redis.error_reply('ERR invalid internal_request_id')
end

local trace_req_id = ARGV[2]
if trace_req_id == nil or trace_req_id == '' then
    trace_req_id = internal_req_id
end

local raw_cost = ARGV[3]
if raw_cost == nil or not string.match(raw_cost, '^%d+$') then
    return redis.error_reply('ERR invalid actual_cost')
end
local actual_cost = tonumber(raw_cost)
if actual_cost == nil or actual_cost < 0 or actual_cost == math.huge then
    return redis.error_reply('ERR invalid actual_cost')
end

local raw_prompt = ARGV[4]
if raw_prompt == nil or not string.match(raw_prompt, '^%d+$') then
    return redis.error_reply('ERR invalid prompt_tokens')
end

local raw_completion = ARGV[5]
if raw_completion == nil or not string.match(raw_completion, '^%d+$') then
    return redis.error_reply('ERR invalid completion_tokens')
end

local usage_source = ARGV[6]
if usage_source ~= 'upstream' and usage_source ~= 'estimated' and usage_source ~= 'none' then
    return redis.error_reply('ERR invalid usage_source')
end
if actual_cost > 0 and usage_source == 'none' then
    return redis.error_reply('ERR positive actual_cost requires upstream or estimated usage_source')
end

local raw_tpm_refund = ARGV[7]
if raw_tpm_refund == nil or not string.match(raw_tpm_refund, '^%d+$') then
    return redis.error_reply('ERR invalid tpm_refund')
end
local tpm_refund = tonumber(raw_tpm_refund)
if tpm_refund == nil or tpm_refund < 0 or tpm_refund == math.huge then
    return redis.error_reply('ERR invalid tpm_refund')
end

local channel_id = ARGV[8] or ''
if channel_id ~= '' and not string.match(channel_id, '^%d+$') then
    return redis.error_reply('ERR invalid channel_id')
end

local ttft_ms = ARGV[9] or ''
if ttft_ms ~= '' and not string.match(ttft_ms, '^%d+$') then
    return redis.error_reply('ERR invalid ttft_ms')
end

local raw_latency = ARGV[10]
if raw_latency == nil or not string.match(raw_latency, '^%d+$') then
    return redis.error_reply('ERR invalid latency_ms')
end

local is_stream = ARGV[11]
if is_stream ~= '1' and is_stream ~= '0' then
    return redis.error_reply('ERR invalid is_stream')
end

local raw_fallback = ARGV[12]
if raw_fallback == nil or not string.match(raw_fallback, '^%d+$') then
    return redis.error_reply('ERR invalid fallback_count')
end

local raw_status = ARGV[13]
if raw_status == nil or not string.match(raw_status, '^%d+$') then
    return redis.error_reply('ERR invalid status_code')
end

local outcome = ARGV[14]
if outcome == nil or outcome == '' then
    return redis.error_reply('ERR invalid outcome')
end

-- 唯一幂等门控：先校验并读取 reservation 字段，再执行 DEL KEYS[1]
if redis.call('EXISTS', KEYS[1]) == 0 then
    return { 0, 0 }
end

local fields = redis.call(
    'HMGET',
    KEYS[1],
    'tenant_id',
    'api_key_id',
    'model',
    'max_freeze',
    'tpm_limit'
)
local tenant_id = fields[1]
local api_key_id = fields[2]
local model = fields[3]
local max_freeze = tonumber(fields[4])
local tpm_limit = tonumber(fields[5]) or 0

if not tenant_id or not api_key_id or not model or max_freeze == nil or max_freeze < 0 then
    return redis.error_reply('ERR corrupt reservation hash')
end

local deleted = redis.call('DEL', KEYS[1])
if deleted == 0 then
    return { 0, 0 }
end

-- 防御性封顶：任何情况下实际扣费绝不超过预冻结额，确保余额恒 >= 0
if actual_cost > max_freeze then
    actual_cost = max_freeze
end
local actual_cost_str = string.format('%.0f', actual_cost)

-- 1. 移除在途超时索引
redis.call('ZREM', KEYS[3], internal_req_id)

-- 2. 多退少补退还差价（仅当余额热副本存在且差额 > 0 时 INCRBY，不凭空重建缺失的余额 Key）
local refund_micros = max_freeze - actual_cost
if refund_micros > 0 and redis.call('EXISTS', KEYS[2]) == 1 then
    redis.call('INCRBY', KEYS[2], string.format('%.0f', refund_micros))
end

-- 3. 释放租户并发活跃流租约
redis.call('ZREM', KEYS[4], internal_req_id)

-- 4. 按桶内当前生效容量 cap（缺失时回退快照 tpm_limit）封顶回补 TPM
if tpm_refund > 0 and redis.call('EXISTS', KEYS[5]) == 1 then
    local capacity = tpm_limit
    local stored_cap = tonumber(redis.call('HGET', KEYS[5], 'cap'))
    if stored_cap ~= nil then
        capacity = stored_cap
    end
    if capacity ~= nil and capacity >= 0 then
        local tokens = tonumber(redis.call('HGET', KEYS[5], 'tokens'))
        if tokens ~= nil then
            tokens = tokens + tpm_refund
            if tokens > capacity then
                tokens = capacity
            end
            redis.call('HSET', KEYS[5], 'tokens', string.format('%.6f', tokens))
        end
    end
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local created_at_ms = string.format('%.0f', now_ms)

-- 5. 仅当 actual_cost > 0 时写入可靠账务流（9 个精确字段，严禁 MAXLEN ~）
if actual_cost > 0 then
    redis.call(
        'XADD',
        KEYS[6],
        '*',
        'request_id',
        'consume:' .. internal_req_id,
        'tenant_id',
        tenant_id,
        'api_key_id',
        api_key_id,
        'model',
        model,
        'amount_micros',
        actual_cost_str,
        'prompt_tokens',
        raw_prompt,
        'completion_tokens',
        raw_completion,
        'usage_source',
        usage_source,
        'created_at_ms',
        created_at_ms
    )
end

-- 6. 始终写入请求审计日志流（17 个精确字段，MAXLEN ~ 100000）
redis.call(
    'XADD',
    KEYS[7],
    'MAXLEN',
    '~',
    '100000',
    '*',
    'request_id',
    trace_req_id,
    'internal_request_id',
    internal_req_id,
    'tenant_id',
    tenant_id,
    'api_key_id',
    api_key_id,
    'model',
    model,
    'channel_id',
    channel_id,
    'prompt_tokens',
    raw_prompt,
    'completion_tokens',
    raw_completion,
    'usage_source',
    usage_source,
    'cost_micros',
    actual_cost_str,
    'ttft_ms',
    ttft_ms,
    'latency_ms',
    raw_latency,
    'is_stream',
    is_stream,
    'fallback_count',
    raw_fallback,
    'status_code',
    raw_status,
    'outcome',
    outcome,
    'created_at_ms',
    created_at_ms
)

return { 1, actual_cost }
