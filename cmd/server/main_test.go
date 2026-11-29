package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/dispatcher"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/providers"
	"github.com/redis/go-redis/v9"
)

func TestHTTPHandlersHealthPrivacyAndDispatch(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})

	brevoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"messageId":"<msg-http-1>"}`))
	}))
	defer brevoSrv.Close()

	cfg := &config.Config{
		HTTPPort:             "8081",
		InternalEngineSecret: "secret-123",
		StreamName:           "certischolar:notify:dispatch",
		KeyPrefix:            "certischolar:notify",
		BrevoBaseURL:         brevoSrv.URL,
	}
	reg := metrics.NewRegistry()
	prov := providers.NewBrevoProvider("k", "noreply@certischolar.company", "CertiScholar", brevoSrv.URL, brevoSrv.Client())
	disp := dispatcher.New([]providers.EmailProvider{prov}, rdb, cfg, nil)
	router := newRouter(cfg, rdb, disp, brevoSrv.Client(), reg, nil)

	// 1. /healthz and /readyz
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"redis":"connected"`) {
		t.Fatalf("unexpected /readyz response: %d %s", rec.Code, rec.Body.String())
	}

	// 2. Unauthorized email dispatch rejected
	reqUnauth := httptest.NewRequest(http.MethodPost, "/v1/notifications/email", strings.NewReader(`{}`))
	recUnauth := httptest.NewRecorder()
	router.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without internal secret, got %d", recUnauth.Code)
	}

	// 3. SRS FR-10.1 Aadhaar leakage blocked with 422
	badBody, _ := json.Marshal(map[string]any{
		"to_email":  "student@lpu.in",
		"subject":   "Update",
		"html_body": "<p>Your Aadhaar 2345 6789 0123 is verified</p>",
	})
	reqBad := httptest.NewRequest(http.MethodPost, "/v1/notifications/email", bytes.NewReader(badBody))
	reqBad.Header.Set("X-Internal-Engine-Secret", "secret-123")
	recBad := httptest.NewRecorder()
	router.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on Aadhaar leakage, got %d (%s)", recBad.Code, recBad.Body.String())
	}

	// 4. Clean email dispatches through Brevo and updates Prometheus /metrics
	goodBody, _ := json.Marshal(map[string]any{
		"to_email":  "student@lpu.in",
		"subject":   "Application submitted",
		"html_body": "<p>Your application CS-2026-001 was received.</p>",
	})
	reqGood := httptest.NewRequest(http.MethodPost, "/v1/notifications/email", bytes.NewReader(goodBody))
	reqGood.Header.Set("X-Internal-Engine-Secret", "secret-123")
	recGood := httptest.NewRecorder()
	router.ServeHTTP(recGood, reqGood)
	if recGood.Code != http.StatusAccepted || !strings.Contains(recGood.Body.String(), `"provider":"brevo"`) {
		t.Fatalf("expected 202 ACCEPTED from brevo, got %d %s", recGood.Code, recGood.Body.String())
	}

	recMetrics := httptest.NewRecorder()
	router.ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recMetrics.Code != http.StatusOK || !strings.Contains(recMetrics.Body.String(), "certischolar_notify_sent_total 1") {
		t.Fatalf("expected Prometheus sent_total 1, got %d %s", recMetrics.Code, recMetrics.Body.String())
	}
}
