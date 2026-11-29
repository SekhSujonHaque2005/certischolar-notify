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

func TestWorkerHydratesSecretDispatchesAndNotifiesCore(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	var statuses []string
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
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/status/"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			statuses = append(statuses, body["status"].(string))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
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
		DLQStream:            "certischolar:notify:dlq",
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
	worker := NewWorker(ctx, rdb, cfg, disp, coreSrv.Client(), reg, nil)

	worker.ProcessMessage(ctx, streams[0].Messages[0])
	cancel()
	worker.Close()

	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(deliveredBody, "482913") || strings.Contains(deliveredBody, "{{OTP_PLACEHOLDER}}") {
		t.Fatalf("expected hydrated OTP in delivered HTML, got %q", deliveredBody)
	}
	if len(statuses) < 2 || statuses[len(statuses)-1] != "accepted" {
		t.Fatalf("expected core status notifications ending in accepted, got %v", statuses)
	}
	if reg.SentTotal.Load() != 1 {
		t.Fatalf("expected SentTotal=1, got %d", reg.SentTotal.Load())
	}
	pending, _ := rdb.XPending(context.Background(), cfg.StreamName, cfg.ConsumerGroup).Result()
	if pending.Count != 0 {
		t.Fatalf("expected 0 pending messages after ack of %s, got %d", msgID, pending.Count)
	}
}
