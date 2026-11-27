-- 仅当 Key 已存在时才 INCRBY（原子，避免 EXISTS + INCRBY 的竞态）。
--   KEYS[1] = 目标 Key（如 quota:balance:{tenant_id}）
--   ARGV[1] = 增量（整数，微元）
-- 返回：Key 存在 → INCRBY 之后的新值（整数）；Key 不存在 → nil（不创建 Key，留给懒加载）。
if redis.call('EXISTS', KEYS[1]) == 1 then
    return redis.call('INCRBY', KEYS[1], ARGV[1])
end
return false
