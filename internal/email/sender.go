package email

import (
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/dispatcher"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/internal/privacy"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// DispatchPayload represents a direct email notification request.
type DispatchPayload struct {
	OutboxID string `json:"outbox_id"`
	ToEmail  string `json:"to_email"`
	Subject  string `json:"subject"`
	HTMLBody string `json:"html_body"`
	Template string `json:"template_code"`
	Priority string `json:"priority"`
	Async    bool   `json:"async"`
}

// Handler handles direct HTTP email dispatch or async stream queueing.
type Handler struct {
	cfg        *config.Config
	rdb        *redis.Client
	dispatcher *dispatcher.Dispatcher
	metrics    *metrics.Registry
	logger     *slog.Logger
}

// NewHandler constructs an email HTTP handler.
func NewHandler(cfg *config.Config, rdb *redis.Client, disp *dispatcher.Dispatcher, reg *metrics.Registry, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	return &Handler{
		cfg:        cfg,
		rdb:        rdb,
		dispatcher: disp,
		metrics:    reg,
		logger:     logger,
	}
}

// ServeHTTP dispatches or enqueues an email notification while enforcing SRS FR-10.1.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	if !AuthorizedInternal(h.cfg, r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "Unauthorized internal dispatch caller"})
		return
	}

	var payload DispatchPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 512<<10)).Decode(&payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid JSON email payload"})
		return
	}
	payload.ToEmail = strings.TrimSpace(payload.ToEmail)
	payload.Subject = strings.TrimSpace(payload.Subject)
	if payload.ToEmail == "" || payload.Subject == "" || strings.TrimSpace(payload.HTMLBody) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "to_email, subject, and html_body are required"})
		return
	}

	if err := privacy.ValidateOutboundContent(payload.Subject, payload.HTMLBody); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	outboxID := strings.TrimSpace(payload.OutboxID)
	if outboxID == "" {
		outboxID = uuid.NewString()
	}

	if payload.Async && h.rdb != nil {
		err := h.rdb.XAdd(r.Context(), &redis.XAddArgs{
			Stream: h.cfg.StreamName,
			Values: map[string]any{
				"outbox_id": outboxID,
				"to":        payload.ToEmail,
				"template":  payload.Template,
				"subject":   payload.Subject,
				"html_body": payload.HTMLBody,
				"priority":  payload.Priority,
				"attempt":   "0",
			},
		}).Err()
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "failed enqueueing notification stream"})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"status":    "QUEUED_FOR_DISPATCH",
			"outbox_id": outboxID,
			"channel":   "EMAIL_STREAM",
		})
		return
	}

	outcome, provider, msgID, err := h.dispatcher.Dispatch(r.Context(), outboxID, payload.ToEmail, payload.Subject, payload.HTMLBody)
	if outcome != dispatcher.OutcomeAccepted {
		h.metrics.FailedTotal.Add(1)
		statusCode := http.StatusBadGateway
		if outcome == dispatcher.OutcomePermanentFailure {
			statusCode = http.StatusBadRequest
		}
		errMsg := "dispatch failed"
		if err != nil {
			errMsg = err.Error()
		}
		writeJSON(w, statusCode, map[string]any{
			"status":    "FAILED",
			"outbox_id": outboxID,
			"provider":  provider,
			"outcome":   outcome.String(),
			"error":     errMsg,
		})
		return
	}

	h.metrics.ProcessedTotal.Add(1)
	h.metrics.SentTotal.Add(1)
	h.logger.Info("dispatched direct email notification",
		"outbox_id", outboxID,
		"recipient", privacy.MaskRecipient(payload.ToEmail),
		"provider", provider,
	)

	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":              "ACCEPTED",
		"outbox_id":           outboxID,
		"channel":             "EMAIL",
		"provider":            provider,
		"provider_message_id": msgID,
	})
}

// AuthorizedInternal checks X-Internal-Engine-Secret / X-Internal-Secret using constant-time comparison.
// If no secret is configured (local unauthenticated smoke mode), requests are allowed.
func AuthorizedInternal(cfg *config.Config, r *http.Request) bool {
	expected := strings.TrimSpace(cfg.InternalEngineSecret)
	if expected == "" {
		return true
	}
	provided := strings.TrimSpace(r.Header.Get("X-Internal-Engine-Secret"))
	if provided == "" {
		provided = strings.TrimSpace(r.Header.Get("X-Internal-Secret"))
	}
	if len(provided) != len(expected) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) == 1
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
