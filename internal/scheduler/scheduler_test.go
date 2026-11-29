package scheduler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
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
	sched := New(rdb, cfg, nil, reg, nil)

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

func TestFlushStatusRetriesAndCoreOutboxReplay(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx := context.Background()

	var statusCalls atomic.Int32
	var replayCalled atomic.Bool

	coreSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Internal-Engine-Secret") != "eng-sec" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/internal/v1/notify/job/job-status-1/status/":
			if statusCalls.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/internal/v1/notify/outbox/replay/":
			replayCalled.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]int{"checked": 1, "republished": 1, "expired": 0})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer coreSrv.Close()

	cfg := &config.Config{
		CoreInternalURL:      coreSrv.URL,
		InternalEngineSecret: "eng-sec",
		StatusRetryZSet:      "certischolar:notify:status_retry",
		OutboxReplayInterval: time.Minute,
	}
	reg := metrics.NewRegistry()
	sched := New(rdb, cfg, coreSrv.Client(), reg, nil)

	now := time.Now().Unix()
	rdb.ZAdd(ctx, cfg.StatusRetryZSet, redis.Z{
		Score:  float64(now - 1),
		Member: `{"outbox_id":"job-status-1","status":"accepted","provider":"brevo","attempt":0}`,
	})

	// First flush encounters Core 503 -> re-queues retry back into StatusRetryZSet.
	if delivered := sched.FlushStatusRetries(ctx); delivered != 0 {
		t.Fatalf("expected 0 delivered while core 503, got %d", delivered)
	}
	if cnt, _ := rdb.ZCard(ctx, cfg.StatusRetryZSet).Result(); cnt != 1 {
		t.Fatalf("expected status retry re-queued, zcard=%d", cnt)
	}

	// Make item immediately due and flush again -> succeeds 200 OK and empties ZSET.
	members, _ := rdb.ZRange(ctx, cfg.StatusRetryZSet, 0, -1).Result()
	rdb.ZAdd(ctx, cfg.StatusRetryZSet, redis.Z{Score: float64(now - 1), Member: members[0]})
	if delivered := sched.FlushStatusRetries(ctx); delivered != 1 {
		t.Fatalf("expected 1 delivered after core recovery, got %d", delivered)
	}
	if cnt, _ := rdb.ZCard(ctx, cfg.StatusRetryZSet).Result(); cnt != 0 {
		t.Fatalf("expected empty status_retry zset, got %d", cnt)
	}

	if !sched.TriggerCoreOutboxReplay(ctx) || !replayCalled.Load() {
		t.Fatal("expected TriggerCoreOutboxReplay to call core replay endpoint")
	}
}
