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
	reqBad.Header.Set("Content-Type", "application/json")
	recBad := httptest.NewRecorder()
	router.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on Aadhaar leakage, got %d (%s)", recBad.Code, recBad.Body.String())
	}

	// 4. The production email intake is durable even when async was omitted.
	goodBody, _ := json.Marshal(map[string]any{
		"outbox_id": "d32ced67-6eb2-4851-a302-0b566771f344",
		"to_email":  "student@lpu.in",
		"subject":   "Application submitted",
		"html_body": "<p>Your application CS-2026-001 was received.</p>",
	})
	reqGood := httptest.NewRequest(http.MethodPost, "/v1/notifications/email", bytes.NewReader(goodBody))
	reqGood.Header.Set("X-Internal-Engine-Secret", "secret-123")
	reqGood.Header.Set("Content-Type", "application/json")
	recGood := httptest.NewRecorder()
	router.ServeHTTP(recGood, reqGood)
	if recGood.Code != http.StatusAccepted || !strings.Contains(recGood.Body.String(), `"status":"QUEUED_FOR_DISPATCH"`) {
		t.Fatalf("expected queued 202, got %d %s", recGood.Code, recGood.Body.String())
	}
	repeat := httptest.NewRequest(http.MethodPost, "/v1/notifications/email", bytes.NewReader(goodBody))
	repeat.Header = reqGood.Header.Clone()
	recRepeat := httptest.NewRecorder()
	router.ServeHTTP(recRepeat, repeat)
	if recRepeat.Code != http.StatusAccepted || recRepeat.Header().Get("Idempotency-Replayed") != "true" ||
		rdb.XLen(repeat.Context(), cfg.StreamName).Val() != 1 {
		t.Fatalf("same command should be queued only once, got %d %s", recRepeat.Code, recRepeat.Body.String())
	}
	different := bytes.Replace(goodBody, []byte("Application submitted"), []byte("Other subject"), 1)
	reused := httptest.NewRequest(http.MethodPost, "/v1/notifications/email", bytes.NewReader(different))
	reused.Header = reqGood.Header.Clone()
	recReused := httptest.NewRecorder()
	router.ServeHTTP(recReused, reused)
	if recReused.Code != http.StatusConflict {
		t.Fatalf("expected 409 for a reused identifier, got %d", recReused.Code)
	}

	recMetrics := httptest.NewRecorder()
	router.ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recMetrics.Code != http.StatusOK || !strings.Contains(recMetrics.Body.String(), "certischolar_notify_sent_total 0") {
		t.Fatalf("queued mail should not count as sent, got %d %s", recMetrics.Code, recMetrics.Body.String())
	}

	// 5. SMS without SMS_WEBHOOK_URL and without SMS_SIMULATE=true fails closed 503 and exposes unconfigured readiness
	recReady := httptest.NewRecorder()
	router.ServeHTTP(recReady, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if !strings.Contains(recReady.Body.String(), `"sms_gateway":"unconfigured"`) {
		t.Fatalf("expected sms_gateway unconfigured in /readyz, got %s", recReady.Body.String())
	}
	smsBody := `{"phone_number":"+919876543210","message":"Your application status updated."}`
	reqSMS := httptest.NewRequest(http.MethodPost, "/v1/notifications/sms", strings.NewReader(smsBody))
	reqSMS.Header.Set("X-Internal-Engine-Secret", "secret-123")
	reqSMS.Header.Set("Content-Type", "application/json")
	recSMS := httptest.NewRecorder()
	router.ServeHTTP(recSMS, reqSMS)
	if recSMS.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when SMS gateway is unconfigured, got %d %s", recSMS.Code, recSMS.Body.String())
	}

	// 6. Explicit SMSSimulate=true returns explicit SIMULATED status and separate counter
	cfg.SMSSimulate = true
	reqSim := httptest.NewRequest(http.MethodPost, "/v1/notifications/sms", strings.NewReader(smsBody))
	reqSim.Header.Set("X-Internal-Engine-Secret", "secret-123")
	reqSim.Header.Set("Content-Type", "application/json")
	recSim := httptest.NewRecorder()
	router.ServeHTTP(recSim, reqSim)
	if recSim.Code != http.StatusAccepted || !strings.Contains(recSim.Body.String(), `"status":"SIMULATED"`) {
		t.Fatalf("expected 202 SIMULATED when SMSSimulate=true, got %d %s", recSim.Code, recSim.Body.String())
	}
	recMetrics2 := httptest.NewRecorder()
	router.ServeHTTP(recMetrics2, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(recMetrics2.Body.String(), "certischolar_notify_sms_simulated_total 1") ||
		!strings.Contains(recMetrics2.Body.String(), "certischolar_notify_sent_total 0") {
		t.Fatalf("expected sms_simulated_total 1 and sent_total still 0, got %s", recMetrics2.Body.String())
	}
}
