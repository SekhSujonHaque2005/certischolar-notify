package consumer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/dispatcher"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/providers"
	"github.com/redis/go-redis/v9"
)

func TestWorkerHydratesSecretAndPersistsCoreStatus(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	var deliveredBody string

	coreSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Internal-Engine-Secret") != "shared-secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/status/"):
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "published", "is_terminal": false})
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/secret/"):
			_ = json.NewEncoder(w).Encode(map[string]any{"secret": "482913"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer coreSrv.Close()

	brevoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		deliveredBody = body["htmlContent"].(string)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"messageId":"<msg-otp-1>"}`))
	}))
	defer brevoSrv.Close()

	cfg := &config.Config{
		CoreInternalURL:      coreSrv.URL,
		InternalEngineSecret: "shared-secret",
		StreamName:           "certischolar:notify:dispatch",
		ConsumerGroup:        "certischolar-notify-workers",
		ConsumerName:         "worker-test",
		DelayedZSet:          "certischolar:notify:delayed",
		StatusRetryZSet:      "certischolar:notify:status_retry",
		DLQStream:            "certischolar:notify:dlq",
		ReconcileStream:      "certischolar:notify:reconcile",
		KeyPrefix:            "certischolar:notify",
		Concurrency:          2,
		MaxRetries:           3,
		BatchSize:            5,
		DispatchLockTTL:      15 * time.Second,
		HTTPWriteTimeout:     5 * time.Second,
		RedisPersistTimeout:  3 * time.Second,
	}

	if err := rdb.XGroupCreateMkStream(ctx, cfg.StreamName, cfg.ConsumerGroup, "0").Err(); err != nil {
		t.Fatalf("xgroup: %v", err)
	}
	msgID, _ := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: cfg.StreamName,
		Values: map[string]any{
			"outbox_id": "11111111-1111-1111-1111-111111111111",
			"to":        "scholar@lpu.in",
			"template":  "password_reset",
			"subject":   "Your recovery code",
			"html_body": "<p>Code: {{OTP_PLACEHOLDER}}</p>",
			"priority":  "critical",
			"attempt":   "0",
		},
	}).Result()

	streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: cfg.ConsumerGroup, Consumer: cfg.ConsumerName, Streams: []string{cfg.StreamName, ">"}, Count: 1,
	}).Result()
	if err != nil || len(streams) == 0 {
		t.Fatalf("xreadgroup: %v", err)
	}

	brevo := providers.NewBrevoProvider("key", "noreply@certischolar.company", "CertiScholar", brevoSrv.URL, brevoSrv.Client())
	reg := metrics.NewRegistry()
	disp := dispatcher.New([]providers.EmailProvider{brevo}, rdb, cfg, nil)
	worker := NewWorker(rdb, cfg, disp, coreSrv.Client(), reg, nil)

	worker.ProcessMessage(ctx, streams[0].Messages[0])

	mu.Lock()
	body := deliveredBody
	mu.Unlock()
	if !strings.Contains(body, "482913") || strings.Contains(body, "{{OTP_PLACEHOLDER}}") {
		t.Fatalf("expected hydrated OTP in delivered HTML, got %q", body)
	}
	queued, err := rdb.ZRange(ctx, cfg.StatusRetryZSet, 0, -1).Result()
	if err != nil || !strings.Contains(strings.Join(queued, " "), `"status":"accepted"`) {
		t.Fatalf("expected an accepted status in Redis, got %v (err=%v)", queued, err)
	}
	if reg.SentTotal.Load() != 1 {
		t.Fatalf("expected SentTotal=1, got %d", reg.SentTotal.Load())
	}
	pending, _ := rdb.XPending(context.Background(), cfg.StreamName, cfg.ConsumerGroup).Result()
	if pending.Count != 0 {
		t.Fatalf("expected 0 pending messages after ack of %s, got %d", msgID, pending.Count)
	}

	const interrupted = "33333333-3333-3333-3333-333333333333"
	if err := rdb.Set(ctx, worker.jobKeys(delivery{outboxID: interrupted}).inFlight, "interrupted-worker", time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	_, err = rdb.XAdd(ctx, &redis.XAddArgs{Stream: cfg.StreamName, Values: map[string]any{"outbox_id": interrupted}}).Result()
	if err != nil {
		t.Fatal(err)
	}
	streams, err = rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: cfg.ConsumerGroup, Consumer: cfg.ConsumerName, Streams: []string{cfg.StreamName, ">"}, Count: 1,
	}).Result()
	if err != nil {
		t.Fatal(err)
	}
	worker.ProcessMessage(ctx, streams[0].Messages[0])
	if n, err := rdb.XLen(ctx, cfg.ReconcileStream).Result(); err != nil || n != 1 || reg.ProcessedTotal.Load() != 1 {
		t.Fatalf("interrupted send should move to reconciliation without resending, len=%d err=%v", n, err)
	}
}

func TestAmbiguousTimeoutHaltsWithoutRetryAndQueuesStatusRetryOnCoreOutage(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	coreSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/status/"):
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "published", "is_terminal": false})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/status/"):
			// Simulate Core outage during status reporting so StatusRetryZSet is populated.
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer coreSrv.Close()

	// Slow provider triggers context deadline -> OutcomeAmbiguousTimeout.
	slowBrevo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	}))
	defer slowBrevo.Close()

	cfg := &config.Config{
		CoreInternalURL:      coreSrv.URL,
		InternalEngineSecret: "shared-secret",
		StreamName:           "certischolar:notify:dispatch",
		ConsumerGroup:        "certischolar-notify-workers",
		ConsumerName:         "worker-timeout-test",
		DelayedZSet:          "certischolar:notify:delayed",
		StatusRetryZSet:      "certischolar:notify:status_retry",
		DLQStream:            "certischolar:notify:dlq",
		ReconcileStream:      "certischolar:notify:reconcile",
		KeyPrefix:            "certischolar:notify",
		Concurrency:          1,
		MaxRetries:           5,
		BatchSize:            5,
		DispatchLockTTL:      15 * time.Second,
		HTTPWriteTimeout:     4 * time.Second,
		RedisPersistTimeout:  3 * time.Second,
	}

	_ = rdb.XGroupCreateMkStream(ctx, cfg.StreamName, cfg.ConsumerGroup, "0").Err()
	_, _ = rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: cfg.StreamName,
		Values: map[string]any{
			"outbox_id": "22222222-2222-2222-2222-222222222222",
			"to":        "scholar@lpu.in",
			"template":  "application_submitted",
			"subject":   "Submitted",
			"html_body": "<p>Application submitted</p>",
			"attempt":   "0",
		},
	}).Result()

	streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: cfg.ConsumerGroup, Consumer: cfg.ConsumerName, Streams: []string{cfg.StreamName, ">"}, Count: 1,
	}).Result()
	if err != nil || len(streams) == 0 {
		t.Fatalf("xreadgroup: %v", err)
	}

	providerClient := slowBrevo.Client()
	providerClient.Timeout = 20 * time.Millisecond
	brevo := providers.NewBrevoProvider("key", "noreply@certischolar.company", "CertiScholar", slowBrevo.URL, providerClient)
	reg := metrics.NewRegistry()
	disp := dispatcher.New([]providers.EmailProvider{brevo}, rdb, cfg, nil)
	worker := NewWorker(rdb, cfg, disp, coreSrv.Client(), reg, nil)

	worker.ProcessMessage(ctx, streams[0].Messages[0])

	if delayedCount, _ := rdb.ZCard(context.Background(), cfg.DelayedZSet).Result(); delayedCount != 0 {
		t.Fatalf("expected 0 blind retries scheduled on ambiguous timeout, got %d", delayedCount)
	}
	if recLen, _ := rdb.XLen(context.Background(), cfg.ReconcileStream).Result(); recLen != 1 {
		t.Fatalf("expected 1 entry in ReconcileStream, got %d", recLen)
	}
	if reg.AmbiguousTimeoutTotal.Load() != 1 {
		t.Fatalf("expected AmbiguousTimeoutTotal=1, got %d", reg.AmbiguousTimeoutTotal.Load())
	}
	if retryCount, _ := rdb.ZCard(context.Background(), cfg.StatusRetryZSet).Result(); retryCount == 0 {
		t.Fatal("expected Core status callback failure to be queued in StatusRetryZSet")
	}
}
