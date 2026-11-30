package lua

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestLuaAtomicScripts(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	stream := "certischolar:notify:dispatch"
	group := "certischolar-notify-workers"
	delayed := "certischolar:notify:delayed"
	dlq := "certischolar:notify:dlq"
	processedKey := "certischolar:notify:processed:job-1"
	lockKey := "certischolar:notify:lock:job-1"

	if err := rdb.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
		t.Fatalf("xgroup create: %v", err)
	}
	msgID, err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: stream,
		Values: map[string]any{"outbox_id": "job-1"},
	}).Result()
	if err != nil {
		t.Fatalf("xadd: %v", err)
	}
	if _, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: group, Consumer: "w1", Streams: []string{stream, ">"}, Count: 1,
	}).Result(); err != nil {
		t.Fatalf("xreadgroup: %v", err)
	}

	const owner = "test-owner"
	status := "certischolar:notify:status_retry"
	active := processedKey + ":send"
	attempt := processedKey + ":attempt"
	keys := []string{stream, processedKey, lockKey, attempt}
	if res, err := AcquireDispatchLua.Run(ctx, rdb, keys, group, msgID, owner, time.Minute.Milliseconds(), 0).Int(); err != nil || res != 1 {
		t.Fatalf("dispatch lock: %d, %v", res, err)
	}
	if res, err := BeginProviderSendLua.Run(ctx, rdb, []string{lockKey, active, status}, owner, 3600, 1, "in_flight").Int(); err != nil || res != 1 {
		t.Fatalf("provider intent: %d, %v", res, err)
	}
	if res, err := CompleteLua.Run(ctx, rdb, []string{stream, processedKey, lockKey, active, attempt, status},
		group, msgID, "old-owner", "accepted", 3600, 1, "accepted").Int(); err != nil || res != 0 {
		t.Fatalf("stale lock owner committed a result: %d, %v", res, err)
	}
	if res, err := CompleteLua.Run(ctx, rdb, []string{stream, processedKey, lockKey, active, attempt, status},
		group, msgID, owner, "accepted", 3600, 1, "accepted").Int(); err != nil || res != 1 {
		t.Fatalf("accepted commit: %d, %v", res, err)
	}
	if res, err := AcquireDispatchLua.Run(ctx, rdb, keys, group, msgID, owner, time.Minute.Milliseconds(), 0).Int(); err != nil || res != 2 {
		t.Fatalf("duplicate should be acknowledged: %d, %v", res, err)
	}
	if mr.Exists(lockKey) || mr.Exists(active) {
		t.Fatal("completed dispatch should release lock and provider intent")
	}
	pending, err := rdb.XPending(ctx, stream, group).Result()
	if err != nil || pending.Count != 0 {
		t.Fatalf("dispatch acknowledgment: %v, %v", pending, err)
	}
	if _, err := rdb.ZScore(ctx, status, "accepted").Result(); err != nil {
		t.Fatalf("acknowledged dispatch lost core status: %v", err)
	}
	if err := rdb.ZRem(ctx, status, "in_flight").Err(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().Unix()
	raw, err := ClaimStatusLua.Run(ctx, rdb, []string{status}, now, now+30).Text()
	if err != nil || raw != "accepted" {
		t.Fatalf("lease accepted status: %q, %v", raw, err)
	}
	// Another scheduler recovers after the original lease expires.
	raw, err = ClaimStatusLua.Run(ctx, rdb, []string{status}, now+31, now+61).Text()
	if err != nil || raw != "accepted" {
		t.Fatalf("recover status queue: %q, %v", raw, err)
	}
	if res, err := FinishStatusLua.Run(ctx, rdb, []string{status}, "accepted", now, "", 0).Int(); err != nil || res != 0 {
		t.Fatalf("stale scheduler acknowledged a status: %d, %v", res, err)
	}

	if err := rdb.ZAdd(ctx, delayed, redis.Z{Score: float64(now - 5), Member: "test-retry"}).Err(); err != nil {
		t.Fatal(err)
	}
	// Redis errors during XADD must leave the delayed item ready for another try.
	if err := rdb.Set(ctx, dlq, "wrong-key-type", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := PromoteDelayedLua.Run(ctx, rdb, []string{delayed, dlq}, "test-retry", now, "outbox_id", "job-2").Err(); err == nil {
		t.Fatal("promotion should fail when destination is not a stream")
	}
	if _, err := rdb.ZScore(ctx, delayed, "test-retry").Result(); err != nil {
		t.Fatalf("retry was lost after failed promotion: %v", err)
	}
}
