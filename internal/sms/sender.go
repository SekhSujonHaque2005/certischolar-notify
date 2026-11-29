package sms

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/email"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/internal/privacy"
	"github.com/google/uuid"
)

// DispatchPayload represents an instant SMS notification payload.
type DispatchPayload struct {
	PhoneNumber    string `json:"phone_number"`
	Message        string `json:"message"`
	IdempotencyKey string `json:"idempotency_key"`
}

// Handler sends instant SMS notifications via an optional HTTP gateway webhook
// with strict SRS FR-10.1 redaction and validation.
type Handler struct {
	cfg        *config.Config
	httpClient *http.Client
	metrics    *metrics.Registry
	logger     *slog.Logger
}

// NewHandler constructs an SMS HTTP handler.
func NewHandler(cfg *config.Config, httpClient *http.Client, reg *metrics.Registry, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	return &Handler{
		cfg:        cfg,
		httpClient: httpClient,
		metrics:    reg,
		logger:     logger,
	}
}

// ServeHTTP dispatches an SMS alert with SRS FR-10.1 privacy validation.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	if !email.AuthorizedInternal(h.cfg, r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "Unauthorized internal dispatch caller"})
		return
	}

	var payload DispatchPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid JSON SMS payload"})
		return
	}
	payload.PhoneNumber = strings.TrimSpace(payload.PhoneNumber)
	payload.Message = strings.TrimSpace(payload.Message)
	if payload.PhoneNumber == "" || payload.Message == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "phone_number and message are required"})
		return
	}

	if err := privacy.ValidateOutboundContent(payload.Message); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	idemKey := strings.TrimSpace(payload.IdempotencyKey)
	if idemKey == "" {
		idemKey = uuid.NewString()
	}

	if h.cfg.SMSWebhookURL == "" {
		if !h.cfg.SMSSimulate {
			h.metrics.FailedTotal.Add(1)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "SMS gateway is not configured"})
			return
		}
		h.logger.Warn("SMS dispatched in explicit simulation mode (no external SMS sent)",
			"idempotency_key", idemKey,
			"recipient", privacy.MaskRecipient(payload.PhoneNumber),
		)
		h.metrics.ProcessedTotal.Add(1)
		h.metrics.SMSSimulatedTotal.Add(1)
		writeJSON(w, http.StatusAccepted, map[string]any{
			"status":          "SIMULATED",
			"simulated":       true,
			"channel":         "SMS",
			"idempotency_key": idemKey,
		})
		return
	}

	bodyBytes, _ := json.Marshal(map[string]string{
		"phone_number":    payload.PhoneNumber,
		"message":         payload.Message,
		"idempotency_key": idemKey,
	})
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, h.cfg.SMSWebhookURL, bytes.NewReader(bodyBytes))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed building SMS request"})
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if h.cfg.SMSAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+h.cfg.SMSAPIKey)
	}
	resp, err := h.httpClient.Do(req)
	if err != nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp != nil {
			_ = resp.Body.Close()
		}
		h.metrics.FailedTotal.Add(1)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "upstream SMS gateway rejected request"})
		return
	}
	_ = resp.Body.Close()

	h.metrics.ProcessedTotal.Add(1)
	h.metrics.SentTotal.Add(1)
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":          "SENT_TO_GATEWAY",
		"channel":         "SMS",
		"idempotency_key": idemKey,
	})
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
