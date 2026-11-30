package lua

import "github.com/redis/go-redis/v9"

// QueueEmailLua binds an HTTP command ID to its payload and enqueues it once.
var QueueEmailLua = redis.NewScript(`
local fingerprint = redis.call("GET", KEYS[1])
if fingerprint then
	if fingerprint == ARGV[1] then return 2 end
	return 0
end
redis.call("XADD", KEYS[2], "*", unpack(ARGV, 3))
redis.call("SET", KEYS[1], ARGV[1], "EX", ARGV[2])
return 1
`)

// AcquireDispatchLua acknowledges terminal and superseded entries, or claims their job lock.
var AcquireDispatchLua = redis.NewScript(`
local expected = redis.call("GET", KEYS[4])
if redis.call("EXISTS", KEYS[2]) == 1 or (expected and tonumber(expected) > tonumber(ARGV[5])) then
	redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
	return 2
end
if redis.call("SET", KEYS[3], ARGV[3], "PX", ARGV[4], "NX") then
	return 1
end
return 0
`)

// BeginProviderSendLua durably records that a provider call may occur. Only the
// current lock owner can start one, and an uncertain attempt survives its lock.
var BeginProviderSendLua = redis.NewScript(`
if redis.call("GET", KEYS[1]) ~= ARGV[1] then return 0 end
if not redis.call("SET", KEYS[2], ARGV[1], "EX", ARGV[2], "NX") then return 0 end
redis.call("ZADD", KEYS[3], ARGV[3], ARGV[4])
return 1
`)

// CompleteLua persists Core's status with the dispatch acknowledgment. A
// terminal status already known to Core can be acknowledged without a callback.
var CompleteLua = redis.NewScript(`
if redis.call("GET", KEYS[3]) ~= ARGV[3] then return 0 end
if ARGV[7] ~= "" then redis.call("ZADD", KEYS[6], ARGV[6], ARGV[7]) end
redis.call("SET", KEYS[2], ARGV[4], "EX", ARGV[5])
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("DEL", KEYS[3], KEYS[4], KEYS[5])
return 1
`)

// RetryAndAckLua persists the next attempt and its Core status before acknowledging
// the old stream entry, so a replay of an older entry cannot bypass the delay.
var RetryAndAckLua = redis.NewScript(`
if redis.call("GET", KEYS[3]) ~= ARGV[3] then return 0 end
redis.call("ZADD", KEYS[6], ARGV[8], ARGV[9])
redis.call("ZADD", KEYS[2], ARGV[4], ARGV[5])
redis.call("SET", KEYS[5], ARGV[6], "EX", ARGV[7])
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("DEL", KEYS[3], KEYS[4])
return 1
`)

// DlqLua records the failure or uncertain outcome with its Core callback before
// acknowledging the original stream entry.
var DlqLua = redis.NewScript(`
if redis.call("GET", KEYS[4]) ~= ARGV[3] then return 0 end
redis.call("ZADD", KEYS[7], ARGV[10], ARGV[11])
redis.call("XADD", KEYS[2], "*",
	"outbox_id", ARGV[4],
	"reason", ARGV[5],
	"attempts", ARGV[6],
	"failed_at", ARGV[7]
)
redis.call("SET", KEYS[3], ARGV[8], "EX", ARGV[9])
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("DEL", KEYS[4], KEYS[5], KEYS[6])
return 1
`)

// PromoteDelayedLua moves a retry without a gap between the ZSET and the stream.
var PromoteDelayedLua = redis.NewScript(`
local score = redis.call("ZSCORE", KEYS[1], ARGV[1])
if not score or tonumber(score) > tonumber(ARGV[2]) then return 0 end
redis.call("XADD", KEYS[2], "*", unpack(ARGV, 3))
return redis.call("ZREM", KEYS[1], ARGV[1])
`)

// ClaimStatusLua uses the score as a lease and keeps the payload in Redis.
var ClaimStatusLua = redis.NewScript(`
local due = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", ARGV[1], "LIMIT", 0, 1)
if #due == 0 then return false end
redis.call("ZADD", KEYS[1], ARGV[2], due[1])
return due[1]
`)

// FinishStatusLua updates only the current lease after Core acknowledges or
// the scheduler requests another attempt.
var FinishStatusLua = redis.NewScript(`
local score = redis.call("ZSCORE", KEYS[1], ARGV[1])
if not score or tonumber(score) ~= tonumber(ARGV[2]) then return 0 end
if ARGV[3] ~= "" then
	redis.call("ZADD", KEYS[1], ARGV[4], ARGV[3])
	if ARGV[3] == ARGV[1] then return 1 end
end
return redis.call("ZREM", KEYS[1], ARGV[1])
`)
