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

	// Not processed yet -> AckIfAccepted returns 0.
	res, err := AckIfAcceptedLua.Run(ctx, rdb, []string{stream, processedKey, lockKey}, group, msgID).Int()
	if err != nil || res != 0 {
		t.Fatalf("expected AckIfAccepted=0, got res=%d err=%v", res, err)
	}

	// Mark success -> processedKey exists & AckIfAccepted returns 1 on replay.
	if err := rdb.Set(ctx, lockKey, "1", time.Minute).Err(); err != nil {
		t.Fatalf("set lock: %v", err)
	}
	if err := SuccessLua.Run(ctx, rdb, []string{stream, processedKey, lockKey}, group, msgID, 3600).Err(); err != nil {
		t.Fatalf("SuccessLua: %v", err)
	}
	if mr.Exists(lockKey) {
		t.Fatal("expected lockKey deleted by SuccessLua")
	}
	res, err = AckIfAcceptedLua.Run(ctx, rdb, []string{stream, processedKey, lockKey}, group, msgID).Int()
	if err != nil || res != 1 {
		t.Fatalf("expected AckIfAccepted=1 after success, got res=%d err=%v", res, err)
	}

	// Delayed pop pops due items atomically and leaves future items intact.
	now := time.Now().Unix()
	rdb.ZAdd(ctx, delayed, redis.Z{Score: float64(now - 5), Member: `{"outbox_id":"due-1"}`})
	rdb.ZAdd(ctx, delayed, redis.Z{Score: float64(now + 60), Member: `{"outbox_id":"future-1"}`})

	popped, err := DelayedPopLua.Run(ctx, rdb, []string{delayed}, now, 10).StringSlice()
	if err != nil || len(popped) != 1 || popped[0] != `{"outbox_id":"due-1"}` {
		t.Fatalf("unexpected DelayedPopLua result: %v err=%v", popped, err)
	}

	// DLQ records message in DLQ stream and marks processed key as dead_lettered.
	msg2, _ := rdb.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"outbox_id": "job-2"}}).Result()
	_, _ = rdb.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: "w1", Streams: []string{stream, ">"}, Count: 1}).Result()
	err = DlqLua.Run(ctx, rdb, []string{stream, dlq, "certischolar:notify:processed:job-2", "certischolar:notify:lock:job-2"},
		group, msg2, "job-2", "permanent 400", "5", now, 3600).Err()
	if err != nil {
		t.Fatalf("DlqLua: %v", err)
	}
	if n, _ := rdb.XLen(ctx, dlq).Result(); n != 1 {
		t.Fatalf("expected 1 entry in dlq stream, got %d", n)
	}
}
