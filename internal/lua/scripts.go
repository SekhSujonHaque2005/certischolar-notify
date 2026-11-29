package lua

import "github.com/redis/go-redis/v9"

// AckIfAcceptedLua returns 1 and ACKs/removes the lock if the outbox ID was already completed,
// guaranteeing fast idempotency without double-sending.
// KEYS[1]=streamName, KEYS[2]=processedKey, KEYS[3]=lockKey
// ARGV[1]=groupName, ARGV[2]=messageID
var AckIfAcceptedLua = redis.NewScript(`
if redis.call("EXISTS", KEYS[2]) == 1 then
	redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
	redis.call("DEL", KEYS[3])
	return 1
end
return 0
`)

// SuccessLua atomically marks an outbox item processed (30d TTL), ACKs the stream entry,
// and releases the distributed lock.
// KEYS[1]=streamName, KEYS[2]=processedKey, KEYS[3]=lockKey
// ARGV[1]=groupName, ARGV[2]=messageID, ARGV[3]=ttlSeconds
var SuccessLua = redis.NewScript(`
redis.call("SET", KEYS[2], "accepted", "EX", tonumber(ARGV[3]))
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("DEL", KEYS[3])
return 1
`)

// RetryAndAckLua atomically schedules a future retry payload in the delayed ZSET,
// ACKs the current stream message, and releases the distributed lock.
// KEYS[1]=streamName, KEYS[2]=delayedZSet, KEYS[3]=lockKey
// ARGV[1]=groupName, ARGV[2]=messageID, ARGV[3]=nextRetryUnixSeconds, ARGV[4]=serializedJobPayload
var RetryAndAckLua = redis.NewScript(`
redis.call("ZADD", KEYS[2], tonumber(ARGV[3]), ARGV[4])
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("DEL", KEYS[3])
return 1
`)

// DlqLua atomically pushes a permanently failed message onto the dead-letter stream,
// marks it terminal in processedKey so stale deliveries cannot revive it, ACKs it, and unlocks.
// KEYS[1]=streamName, KEYS[2]=dlqStream, KEYS[3]=processedKey, KEYS[4]=lockKey
// ARGV[1]=groupName, ARGV[2]=messageID, ARGV[3]=outboxID, ARGV[4]=reason, ARGV[5]=attempts, ARGV[6]=failedAt, ARGV[7]=ttlSeconds
var DlqLua = redis.NewScript(`
redis.call("XADD", KEYS[2], "*",
	"outbox_id", ARGV[3],
	"reason", ARGV[4],
	"attempts", ARGV[5],
	"failed_at", ARGV[6]
)
redis.call("SET", KEYS[3], "dead_lettered", "EX", tonumber(ARGV[7]))
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("DEL", KEYS[4])
return 1
`)

// SkipTerminalLua atomically records a terminal status (accepted/expired/dead_lettered),
// ACKs the stream message, and releases the lock.
// KEYS[1]=streamName, KEYS[2]=processedKey, KEYS[3]=lockKey
// ARGV[1]=groupName, ARGV[2]=messageID, ARGV[3]=terminalStatus, ARGV[4]=ttlSeconds
var SkipTerminalLua = redis.NewScript(`
redis.call("SET", KEYS[2], ARGV[3], "EX", tonumber(ARGV[4]))
redis.call("XACK", KEYS[1], ARGV[1], ARGV[2])
redis.call("DEL", KEYS[3])
return 1
`)

// DelayedPopLua atomically pops up to ARGV[2] due retry entries from the delayed ZSET
// whose score <= ARGV[1] (current unix timestamp). Returning them to Go preserves zero-cjson
// portability while preventing duplicate promotions across concurrent scheduler instances.
// KEYS[1]=delayedZSet
// ARGV[1]=nowUnixSeconds, ARGV[2]=batchLimit
var DelayedPopLua = redis.NewScript(`
local due = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", ARGV[1], "LIMIT", 0, tonumber(ARGV[2]))
if #due == 0 then
	return {}
end
for _, member in ipairs(due) do
	redis.call("ZREM", KEYS[1], member)
end
return due
`)
