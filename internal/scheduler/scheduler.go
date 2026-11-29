package scheduler

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/lua"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/redis/go-redis/v9"
)

// Scheduler promotes delayed retry jobs from the delayed ZSET back onto the main
// Redis dispatch stream on a configurable Upstash-friendly interval.
type Scheduler struct {
	rdb     *redis.Client
	cfg     *config.Config
	metrics *metrics.Registry
	logger  *slog.Logger
}

// New constructs a Scheduler.
func New(rdb *redis.Client, cfg *config.Config, reg *metrics.Registry, logger *slog.Logger) *Scheduler {
	if logger == nil {
		logger = slog.Default()
	}
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	return &Scheduler{
		rdb:     rdb,
		cfg:     cfg,
		metrics: reg,
		logger:  logger,
	}
}

// Start runs the periodic promotion loop until ctx is canceled.
func (s *Scheduler) Start(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.SchedulerPollInterval)
	defer ticker.Stop()

	s.logger.Info("delayed retry scheduler started",
		"poll_interval", s.cfg.SchedulerPollInterval.String(),
		"delayed_zset", s.cfg.DelayedZSet,
	)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.PromoteDue(ctx)
		}
	}
}

// PromoteDue atomically pops due retry entries and republishes them to the main dispatch stream.
func (s *Scheduler) PromoteDue(ctx context.Context) int {
	now := time.Now().Unix()
	dueEntries, err := lua.DelayedPopLua.Run(ctx, s.rdb, []string{s.cfg.DelayedZSet}, now, 50).StringSlice()
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("delayed retry poll failed", "error", err)
		}
		return 0
	}

	promoted := 0
	for _, raw := range dueEntries {
		var job map[string]any
		if err := json.Unmarshal([]byte(raw), &job); err != nil {
			s.logger.Error("invalid delayed job payload; dropping", "error", err)
			continue
		}
		outboxID, _ := job["outbox_id"].(string)
		if outboxID == "" {
			continue
		}
		if err := s.rdb.XAdd(ctx, &redis.XAddArgs{
			Stream: s.cfg.StreamName,
			Values: job,
		}).Err(); err != nil {
			s.logger.Warn("failed repromoting delayed job to stream", "outbox_id", outboxID, "error", err)
			continue
		}
		promoted++
	}

	if depth, err := s.rdb.ZCard(ctx, s.cfg.DelayedZSet).Result(); err == nil {
		s.metrics.DelayedQueueDepth.Store(depth)
	}
	return promoted
}
