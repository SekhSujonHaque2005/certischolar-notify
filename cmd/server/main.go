package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/consumer"
	"github.com/certischolar/certischolar-notifications/internal/dispatcher"
	"github.com/certischolar/certischolar-notifications/internal/email"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/internal/scheduler"
	"github.com/certischolar/certischolar-notifications/internal/sms"
	"github.com/certischolar/certischolar-notifications/providers"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("failed loading configuration", "error", err)
		os.Exit(1)
	}
	if !cfg.AllowHTTPOnly && (cfg.RedisURL == "" || cfg.InternalEngineSecret == "") {
		logger.Error("durable dispatch requires REDIS_URL and INTERNAL_ENGINE_SECRET")
		os.Exit(1)
	}

	httpClient := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 25,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	reg := metrics.NewRegistry()
	var rdb *redis.Client
	if cfg.RedisURL != "" {
		rdb, err = connectRedis(cfg)
		if err != nil {
			logger.Error("failed connecting to Redis", "error", err)
			os.Exit(1)
		}
		reg.RedisConnected.Store(1)
		defer rdb.Close()

		ctxInit, cancelInit := context.WithTimeout(context.Background(), 5*time.Second)
		if err := rdb.XGroupCreateMkStream(ctxInit, cfg.StreamName, cfg.ConsumerGroup, "0").Err(); err != nil &&
			!strings.Contains(err.Error(), "BUSYGROUP") {
			logger.Error("failed creating consumer group", "stream", cfg.StreamName, "group", cfg.ConsumerGroup, "error", err)
			cancelInit()
			os.Exit(1)
		}
		cancelInit()
	} else {
		logger.Warn("REDIS_URL not set; running in HTTP-only dispatch mode (stream worker disabled)")
	}

	provs := buildProviders(cfg, httpClient, logger)
	if len(provs) == 0 && !cfg.AllowHTTPOnly {
		logger.Error("durable dispatch requires at least one email provider")
		os.Exit(1)
	}
	disp := dispatcher.New(provs, rdb, cfg, logger)

	appCtx, cancelApp := context.WithCancel(context.Background())
	defer cancelApp()

	var background sync.WaitGroup
	if rdb != nil {
		worker := consumer.NewWorker(rdb, cfg, disp, httpClient, reg, logger)
		cons := consumer.NewConsumer(rdb, cfg, worker, logger)
		sched := scheduler.New(rdb, cfg, httpClient, reg, logger)
		background.Add(2)
		go func() {
			defer background.Done()
			cons.Start(appCtx)
		}()
		go func() {
			defer background.Done()
			sched.Start(appCtx)
		}()
	}

	mux := newRouter(cfg, rdb, disp, httpClient, reg, logger)
	srv := &http.Server{
		Addr:              ":" + cfg.HTTPPort,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Info("certischolar-notifications listening",
			"port", cfg.HTTPPort,
			"providers", disp.Providers(),
			"redis_stream_enabled", rdb != nil,
		)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server crashed", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	logger.Info("shutting down gracefully", "signal", sig.String())

	shutCtx, cancelShut := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelShut()
	_ = srv.Shutdown(shutCtx)

	cancelApp()
	drained := make(chan struct{})
	go func() {
		background.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-shutCtx.Done():
		logger.Warn("notification worker shutdown deadline reached")
	}
	logger.Info("certischolar-notifications shutdown complete")
}

func connectRedis(cfg *config.Config) (*redis.Client, error) {
	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, err
	}
	if opts.TLSConfig != nil {
		opts.TLSConfig.MinVersion = tls.VersionTLS12
	}
	opts.ReadTimeout = cfg.StreamBlockDuration + 10*time.Second
	opts.WriteTimeout = 5 * time.Second
	opts.ContextTimeoutEnabled = true

	rdb := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return rdb, nil
}

func buildProviders(cfg *config.Config, client *http.Client, logger *slog.Logger) []providers.EmailProvider {
	var out []providers.EmailProvider
	if cfg.BrevoAPIKey != "" {
		out = append(out, providers.NewBrevoProvider(cfg.BrevoAPIKey, cfg.BrevoSenderEmail, cfg.BrevoSenderName, cfg.BrevoBaseURL, client))
	}
	if cfg.MailjetAPIKey != "" && cfg.MailjetSecretKey != "" {
		out = append(out, providers.NewMailjetProvider(cfg.MailjetAPIKey, cfg.MailjetSecretKey, cfg.MailjetSenderEmail, cfg.MailjetSenderName, cfg.MailjetBaseURL, client))
	}
	if cfg.ResendAPIKey != "" {
		out = append(out, providers.NewResendProvider(cfg.ResendAPIKey, cfg.ResendFromEmail, cfg.ResendFromName, cfg.ResendBaseURL, client))
	}
	if len(out) == 0 {
		logger.Warn("no email provider API keys configured; outbound email dispatch will fail until keys are set")
	}
	return out
}

func newRouter(
	cfg *config.Config,
	rdb *redis.Client,
	disp *dispatcher.Dispatcher,
	httpClient *http.Client,
	reg *metrics.Registry,
	logger *slog.Logger,
) http.Handler {
	mux := http.NewServeMux()

	liveHandler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  "alive",
			"service": "certischolar-notifications",
			"srs_ref": "CS-SRS-002-FR10.1",
		})
	}
	mux.HandleFunc("GET /healthz", liveHandler)
	mux.HandleFunc("GET /health/live", liveHandler)

	readyHandler := func(w http.ResponseWriter, r *http.Request) {
		redisState := "disabled"
		if rdb != nil {
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			err := rdb.Ping(ctx).Err()
			cancel()
			if err != nil {
				reg.RedisConnected.Store(0)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"status": "degraded",
					"redis":  "disconnected",
				})
				return
			}
			reg.RedisConnected.Store(1)
			redisState = "connected"
		}
		smsState := "unconfigured"
		if cfg.SMSWebhookURL != "" {
			smsState = "configured"
		} else if cfg.SMSSimulate {
			smsState = "simulated"
		}
		if cfg.RequireSMSGateway && smsState != "configured" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":      "degraded",
				"redis":       redisState,
				"sms_gateway": smsState,
				"providers":   disp.Providers(),
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":      "ready",
			"redis":       redisState,
			"sms_gateway": smsState,
			"providers":   disp.Providers(),
		})
	}
	mux.HandleFunc("GET /readyz", readyHandler)
	mux.HandleFunc("GET /health/ready", readyHandler)

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		reg.WritePrometheus(w)
	})

	emailH := email.NewHandler(cfg, rdb, disp, reg, logger)
	smsH := sms.NewHandler(cfg, httpClient, reg, logger)
	mux.Handle("/v1/notifications/email", emailH)
	mux.Handle("/v1/notifications/sms", smsH)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", uuid.NewString())
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
}
