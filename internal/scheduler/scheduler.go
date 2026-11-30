package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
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

	callbacksDone := make(chan struct{})
	go func() {
		defer close(callbacksDone)
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.FlushStatusRetries(ctx)
			}
		}
	}()
	defer func() { <-callbacksDone }()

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
		case <-replayTicker.C:
			s.TriggerCoreOutboxReplay(ctx)
		}
	}
}

// PromoteDue moves ready retries to dispatch. A failed XADD leaves the retry queued.
func (s *Scheduler) PromoteDue(ctx context.Context) int {
	now := time.Now().Unix()
	entries, err := s.rdb.ZRangeByScore(ctx, s.cfg.DelayedZSet, &redis.ZRangeBy{
		Min: "-inf", Max: strconv.FormatInt(now, 10), Count: 50,
	}).Result()
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("delayed retry poll failed", "error", err)
		}
		return 0
	}

	promoted := 0
	for _, raw := range entries {
		var job map[string]any
		err := json.Unmarshal([]byte(raw), &job)
		outboxID, _ := job["outbox_id"].(string)
		if err != nil || outboxID == "" {
			s.logger.Error("invalid delayed retry payload")
			_ = s.rdb.ZRem(ctx, s.cfg.DelayedZSet, raw).Err()
			continue
		}
		args := []any{raw, now}
		for field, value := range job {
			switch value.(type) {
			case string, float64, bool:
				args = append(args, field, value)
			}
		}
		moved, err := lua.PromoteDelayedLua.Run(ctx, s.rdb, []string{s.cfg.DelayedZSet, s.cfg.StreamName}, args...).Int()
		if err != nil {
			s.logger.Warn("failed promoting delayed notification", "outbox_id", outboxID, "error", err)
			break
		}
		promoted += moved
	}

	if depth, err := s.rdb.ZCard(ctx, s.cfg.DelayedZSet).Result(); err == nil {
		s.metrics.DelayedQueueDepth.Store(depth)
	}
	return promoted
}

// FlushStatusRetries retains each callback until Core acknowledges it.
// A crashed scheduler's lease expires and another scheduler can deliver it.
func (s *Scheduler) FlushStatusRetries(ctx context.Context) int {
	if s.cfg.StatusRetryZSet == "" {
		return 0
	}
	keys := []string{s.cfg.StatusRetryZSet}
	delivered := 0
	for i := 0; i < 50 && ctx.Err() == nil; i++ {
		now := time.Now()
		lease := now.Add(30 * time.Second).Unix()
		raw, err := lua.ClaimStatusLua.Run(ctx, s.rdb, keys, now.Unix(), lease).Text()
		if err == redis.Nil {
			break
		}
		if err != nil {
			s.logger.Warn("could not claim notification status", "error", err)
			break
		}

		var status consumer.StatusNotification
		if err := json.Unmarshal([]byte(raw), &status); err != nil || status.OutboxID == "" || status.Status == "" {
			s.logger.Error("invalid persisted notification status")
			_ = lua.FinishStatusLua.Run(ctx, s.rdb, keys, raw, lease, "", 0).Err()
			continue
		}

		postCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = consumer.PostCoreStatus(postCtx, s.httpClient, s.cfg, status)
		cancel()
		var replacement string
		var due int64
		if err != nil {
			delay := min(5*time.Minute, 5*time.Second<<min(6, max(0, status.RetryCount)))
			status.RetryCount = min(6, status.RetryCount+1)
			payload, _ := json.Marshal(status)
			replacement = string(payload)
			due = time.Now().Add(delay).Unix()
			s.logger.Warn("Core notification status will retry", "outbox_id", status.OutboxID, "error", err)
		}
		finished, finishErr := lua.FinishStatusLua.Run(ctx, s.rdb, keys, raw, lease, replacement, due).Int()
		if finishErr != nil {
			s.logger.Warn("notification status lease will expire", "outbox_id", status.OutboxID, "error", finishErr)
			break
		}
		if finished == 1 {
			if err == nil {
				delivered++
			} else {
				s.metrics.StatusRetryQueued.Add(1)
			}
		}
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
