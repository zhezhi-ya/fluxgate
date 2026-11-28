-- 安全释放分布式互斥锁（对应 DEV_SPEC 6.1 / 6.9.1）。
--   KEYS[1] = 锁 Key（如 auth:lock:{key_hash}）
--   ARGV[1] = 持锁者唯一标识（owner token）
-- 返回：当前锁值等于 owner 时原子 DEL 并返回 1；Key 不存在或已被其他持锁者占有时返回 0。
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
