-- Dual token bucket (requests/min + tokens/min), evaluated atomically.
-- Neither bucket is debited unless both can satisfy the request.
--
-- KEYS[1] = request bucket key   (e.g. aegis:rl:{tenant}:rpm)
-- KEYS[2] = token bucket key     (e.g. aegis:rl:{tenant}:tpm)
-- ARGV[1] = request bucket capacity
-- ARGV[2] = request bucket refill rate (tokens per millisecond)
-- ARGV[3] = token bucket capacity
-- ARGV[4] = token bucket refill rate (tokens per millisecond)
-- ARGV[5] = estimated LLM tokens cost of this request
--
-- Returns { allowed (1|0), reason (0=ok, 1=rpm, 2=tpm), retry_after_ms }

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local function load(key, capacity, rate)
  local data = redis.call('HMGET', key, 'tokens', 'ts')
  local tokens = tonumber(data[1])
  local ts = tonumber(data[2])
  if tokens == nil or ts == nil then
    return capacity
  end
  local elapsed = now_ms - ts
  if elapsed < 0 then
    elapsed = 0
  end
  return math.min(capacity, tokens + elapsed * rate)
end

local function save(key, tokens, capacity, rate)
  redis.call('HSET', key, 'tokens', string.format('%.6f', tokens), 'ts', string.format('%d', now_ms))
  -- keep the key until the bucket would be full again (plus margin)
  local ttl = math.ceil(capacity / rate) * 2
  if ttl < 1000 then
    ttl = 1000
  end
  redis.call('PEXPIRE', key, ttl)
end

local req_cap = tonumber(ARGV[1])
local req_rate = tonumber(ARGV[2])
local tok_cap = tonumber(ARGV[3])
local tok_rate = tonumber(ARGV[4])
local cost = tonumber(ARGV[5])

local req_tokens = load(KEYS[1], req_cap, req_rate)
local tok_tokens = load(KEYS[2], tok_cap, tok_rate)

local reason = 0
local retry_ms = 0

if req_tokens < 1 then
  reason = 1
  retry_ms = math.ceil((1 - req_tokens) / req_rate)
elseif tok_tokens < cost then
  reason = 2
  retry_ms = math.ceil((cost - tok_tokens) / tok_rate)
end

if reason == 0 then
  req_tokens = req_tokens - 1
  tok_tokens = tok_tokens - cost
end

save(KEYS[1], req_tokens, req_cap, req_rate)
save(KEYS[2], tok_tokens, tok_cap, tok_rate)

if reason == 0 then
  return { 1, 0, 0 }
end
return { 0, reason, retry_ms }
