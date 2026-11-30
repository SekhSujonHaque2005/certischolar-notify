package sms

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"regexp"
	"strings"

	"github.com/certischolar/certischolar-notifications/internal/api"
	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/email"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/internal/privacy"
	"github.com/google/uuid"
)

var phoneNumber = regexp.MustCompile(`^\+[1-9][0-9]{7,14}$`)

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
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	if !email.AuthorizedInternal(h.cfg, r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "Unauthorized internal dispatch caller"})
		return
	}

	var payload DispatchPayload
	if status, msg := api.DecodeJSON(w, r, 64<<10, &payload); status != 0 {
		writeJSON(w, status, map[string]string{"error": msg})
		return
	}
	payload.PhoneNumber = strings.TrimSpace(payload.PhoneNumber)
	payload.Message = strings.TrimSpace(payload.Message)
	if !phoneNumber.MatchString(payload.PhoneNumber) || len(payload.Message) == 0 || len(payload.Message) > 2048 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Use an international phone number and a message of at most 2048 bytes"})
		return
	}

	if err := privacy.ValidateOutboundContent(payload.Message); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	idemKey := strings.TrimSpace(payload.IdempotencyKey)

	if h.cfg.SMSWebhookURL == "" {
		if !h.cfg.SMSSimulate {
			h.metrics.FailedTotal.Add(1)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "SMS gateway is not configured"})
			return
		}
		if idemKey == "" {
			idemKey = uuid.NewString()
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

	if idemKey == "" || len(idemKey) > 128 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "idempotency_key is required and must be at most 128 bytes"})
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
	req.Header.Set("Idempotency-Key", idemKey)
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
