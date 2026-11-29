package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/consumer"
	"github.com/certischolar/certischolar-notifications/internal/lua"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/redis/go-redis/v9"
)

// Scheduler promotes delayed retry jobs from the delayed ZSET back onto the main
// Redis dispatch stream, flushes failed Core status callbacks, and periodically triggers
// Core outbox replay so jobs stuck during Redis/Core outages recover automatically.
type Scheduler struct {
	rdb        *redis.Client
	cfg        *config.Config
	httpClient *http.Client
	metrics    *metrics.Registry
	logger     *slog.Logger
}

// New constructs a Scheduler.
func New(rdb *redis.Client, cfg *config.Config, httpClient *http.Client, reg *metrics.Registry, logger *slog.Logger) *Scheduler {
	if logger == nil {
		logger = slog.Default()
	}
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	return &Scheduler{
		rdb:        rdb,
		cfg:        cfg,
		httpClient: httpClient,
		metrics:    reg,
		logger:     logger,
	}
}

// Start runs the periodic promotion, status retry, and Core outbox replay loops until ctx cancels.
func (s *Scheduler) Start(ctx context.Context) {
	pollInterval := s.cfg.SchedulerPollInterval
	if pollInterval <= 0 {
		pollInterval = 15 * time.Second
	}
	replayInterval := s.cfg.OutboxReplayInterval
	if replayInterval <= 0 {
		replayInterval = 60 * time.Second
	}

	pollTicker := time.NewTicker(pollInterval)
	replayTicker := time.NewTicker(replayInterval)
	defer pollTicker.Stop()
	defer replayTicker.Stop()

	s.logger.Info("scheduler started",
		"poll_interval", pollInterval.String(),
		"outbox_replay_interval", replayInterval.String(),
		"delayed_zset", s.cfg.DelayedZSet,
	)

	for {
		select {
		case <-ctx.Done():
			return
		case <-pollTicker.C:
			s.PromoteDue(ctx)
			s.FlushStatusRetries(ctx)
		case <-replayTicker.C:
			s.TriggerCoreOutboxReplay(ctx)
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

// FlushStatusRetries delivers Core status callbacks that failed during transient Core outages.
func (s *Scheduler) FlushStatusRetries(ctx context.Context) int {
	if s.cfg.StatusRetryZSet == "" {
		return 0
	}
	now := time.Now().Unix()
	dueEntries, err := lua.DelayedPopLua.Run(ctx, s.rdb, []string{s.cfg.StatusRetryZSet}, now, 50).StringSlice()
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("status retry poll failed", "error", err)
		}
		return 0
	}

	delivered := 0
	for _, raw := range dueEntries {
		var n consumer.StatusNotification
		if err := json.Unmarshal([]byte(raw), &n); err != nil || n.OutboxID == "" {
			continue
		}
		pCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := consumer.PostCoreStatus(pCtx, s.httpClient, s.cfg, n)
		cancel()
		if err != nil {
			_ = consumer.EnqueueStatusRetry(ctx, s.rdb, s.cfg, s.metrics, n)
			continue
		}
		delivered++
	}
	return delivered
}

// TriggerCoreOutboxReplay asks certischolar-core to republish pending/stuck outbox rows
// created while Redis or workers were unreachable.
func (s *Scheduler) TriggerCoreOutboxReplay(ctx context.Context) bool {
	if s.cfg.CoreInternalURL == "" || s.cfg.InternalEngineSecret == "" {
		return false
	}
	rCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(
		rCtx,
		http.MethodPost,
		s.cfg.CoreInternalURL+"/internal/v1/notify/outbox/replay/",
		bytes.NewReader([]byte(`{}`)),
	)
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Engine-Secret", s.cfg.InternalEngineSecret)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("core outbox replay request failed", "error", err)
		}
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
