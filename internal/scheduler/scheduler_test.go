package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/redis/go-redis/v9"
)

func TestPromoteDueMovesReadyJobsToStream(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	cfg := &config.Config{
		StreamName:            "certischolar:notify:dispatch",
		DelayedZSet:           "certischolar:notify:delayed",
		SchedulerPollInterval: time.Second,
	}
	reg := metrics.NewRegistry()
	sched := New(rdb, cfg, reg, nil)

	now := time.Now().Unix()
	rdb.ZAdd(ctx, cfg.DelayedZSet, redis.Z{
		Score:  float64(now - 2),
		Member: `{"outbox_id":"due-job","to":"a@lpu.in","attempt":1}`,
	})
	rdb.ZAdd(ctx, cfg.DelayedZSet, redis.Z{
		Score:  float64(now + 120),
		Member: `{"outbox_id":"later-job","to":"b@lpu.in","attempt":1}`,
	})

	promoted := sched.PromoteDue(ctx)
	if promoted != 1 {
		t.Fatalf("expected 1 promoted job, got %d", promoted)
	}
	if n, _ := rdb.XLen(ctx, cfg.StreamName).Result(); n != 1 {
		t.Fatalf("expected 1 job in dispatch stream, got %d", n)
	}
	if reg.DelayedQueueDepth.Load() != 1 {
		t.Fatalf("expected remaining delayed depth 1, got %d", reg.DelayedQueueDepth.Load())
	}
}
