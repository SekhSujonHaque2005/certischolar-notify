package consumer

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/redis/go-redis/v9"
)

// Consumer runs the Redis Streams XReadGroup worker pool plus an XAutoClaim reaper
// for abandoned PEL messages from crashed workers.
type Consumer struct {
	rdb    *redis.Client
	cfg    *config.Config
	worker *Worker
	logger *slog.Logger
	sem    chan struct{}
}

// NewConsumer constructs a stream Consumer.
func NewConsumer(rdb *redis.Client, cfg *config.Config, worker *Worker, logger *slog.Logger) *Consumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{
		rdb:    rdb,
		cfg:    cfg,
		worker: worker,
		logger: logger,
		sem:    make(chan struct{}, cfg.Concurrency),
	}
}

// Start blocks until ctx is canceled, then waits for active worker goroutines to drain.
func (c *Consumer) Start(ctx context.Context) {
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		c.runAutoclaimLoop(ctx)
	}()

	c.logger.Info("stream consumer started",
		"stream", c.cfg.StreamName,
		"group", c.cfg.ConsumerGroup,
		"consumer", c.cfg.ConsumerName,
		"concurrency", c.cfg.Concurrency,
		"block", c.cfg.StreamBlockDuration.String(),
	)

	for {
		if ctx.Err() != nil {
			break
		}

		streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.cfg.ConsumerGroup,
			Consumer: c.cfg.ConsumerName,
			Streams:  []string{c.cfg.StreamName, ">"},
			Count:    int64(c.cfg.BatchSize),
			Block:    c.cfg.StreamBlockDuration,
		}).Result()

		if err != nil {
			if errors.Is(err, redis.Nil) || ctx.Err() != nil {
				continue
			}
			if strings.Contains(err.Error(), "NOGROUP") {
				_ = c.rdb.XGroupCreateMkStream(ctx, c.cfg.StreamName, c.cfg.ConsumerGroup, "0").Err()
			}
			c.logger.Warn("XReadGroup error", "error", err)
			select {
			case <-ctx.Done():
				break
			case <-time.After(2 * time.Second):
			}
			continue
		}

		for _, stream := range streams {
			for _, msg := range stream.Messages {
				c.dispatchToPool(ctx, &wg, msg)
			}
		}
	}

	wg.Wait()
	c.logger.Info("stream consumer stopped cleanly")
}

func (c *Consumer) runAutoclaimLoop(ctx context.Context) {
	ticker := time.NewTicker(c.cfg.AutoclaimInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.reclaimAbandoned(ctx)
		}
	}
}

func (c *Consumer) reclaimAbandoned(ctx context.Context) {
	minIdle := c.cfg.DispatchLockTTL + 30*time.Second
	start := "0-0"

	for {
		if ctx.Err() != nil {
			return
		}
		msgs, nextStart, err := c.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   c.cfg.StreamName,
			Group:    c.cfg.ConsumerGroup,
			Consumer: c.cfg.ConsumerName,
			MinIdle:  minIdle,
			Start:    start,
			Count:    int64(c.cfg.BatchSize),
		}).Result()
		if err != nil {
			if ctx.Err() == nil {
				c.logger.Warn("XAutoClaim failed", "error", err)
			}
			return
		}
		if len(msgs) == 0 {
			return
		}

		var wg sync.WaitGroup
		for _, msg := range msgs {
			c.dispatchToPool(ctx, &wg, msg)
		}
		wg.Wait()

		if nextStart == "0-0" {
			return
		}
		start = nextStart
	}
}

func (c *Consumer) dispatchToPool(ctx context.Context, wg *sync.WaitGroup, msg redis.XMessage) {
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		return
	}
	wg.Add(1)
	go func(m redis.XMessage) {
		defer func() {
			<-c.sem
			wg.Done()
		}()
		c.worker.ProcessMessage(ctx, m)
	}(msg)
}
