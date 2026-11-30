package email

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/mail"
	"strings"

	"github.com/certischolar/certischolar-notifications/internal/api"
	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/dispatcher"
	"github.com/certischolar/certischolar-notifications/internal/lua"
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
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	if !AuthorizedInternal(h.cfg, r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "Unauthorized internal dispatch caller"})
		return
	}

	var payload DispatchPayload
	if status, msg := api.DecodeJSON(w, r, 512<<10, &payload); status != 0 {
		writeJSON(w, status, map[string]string{"error": msg})
		return
	}
	payload.ToEmail = strings.TrimSpace(payload.ToEmail)
	payload.Subject = strings.TrimSpace(payload.Subject)
	if payload.ToEmail == "" || payload.Subject == "" || strings.TrimSpace(payload.HTMLBody) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "to_email, subject, and html_body are required"})
		return
	}
	address, addressErr := mail.ParseAddress(payload.ToEmail)
	if addressErr != nil || address.Address != payload.ToEmail || len(payload.ToEmail) > 254 ||
		len(payload.Subject) > 200 || strings.ContainsAny(payload.Subject, "\r\n") ||
		len(payload.Template) > 64 || len(payload.Priority) > 16 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid email address or dispatch metadata"})
		return
	}

	if err := privacy.ValidateOutboundContent(payload.Subject, payload.HTMLBody); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	outboxID := strings.TrimSpace(payload.OutboxID)
	if h.rdb != nil {
		id, err := uuid.Parse(outboxID)
		if err != nil || id == uuid.Nil || id.String() != strings.ToLower(outboxID) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "A stable outbox_id UUID is required"})
			return
		}
		outboxID = id.String()
		fields := []string{payload.ToEmail, payload.Template, payload.Subject, payload.HTMLBody, payload.Priority}
		digestInput, _ := json.Marshal(fields)
		digest := sha256.Sum256(digestInput)
		result, err := lua.QueueEmailLua.Run(r.Context(), h.rdb,
			[]string{h.cfg.KeyPrefix + ":intake:" + outboxID, h.cfg.StreamName},
			digest[:], 30*24*60*60, "outbox_id", outboxID,
			"to", payload.ToEmail, "template", payload.Template, "subject", payload.Subject,
			"html_body", payload.HTMLBody, "priority", payload.Priority, "attempt", "0",
		).Int()
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "failed enqueueing notification stream"})
			return
		}
		if result == 0 {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "outbox_id was already used for different content"})
			return
		}
		if result == 2 {
			w.Header().Set("Idempotency-Replayed", "true")
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"status":    "QUEUED_FOR_DISPATCH",
			"outbox_id": outboxID,
			"channel":   "EMAIL_STREAM",
		})
		return
	}
	if !h.cfg.AllowHTTPOnly || payload.Async {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Durable email dispatch is unavailable"})
		return
	}
	if outboxID == "" {
		outboxID = uuid.NewString()
	}

	outcome, provider, msgID, _ := h.dispatcher.Dispatch(r.Context(), outboxID, payload.ToEmail, payload.Subject, payload.HTMLBody)
	if outcome != dispatcher.OutcomeAccepted {
		h.metrics.FailedTotal.Add(1)
		statusCode := http.StatusBadGateway
		if outcome == dispatcher.OutcomePermanentFailure {
			statusCode = http.StatusBadRequest
		}
		writeJSON(w, statusCode, map[string]any{
			"status":    "FAILED",
			"outbox_id": outboxID,
			"provider":  provider,
			"outcome":   outcome.String(),
			"error":     "Provider could not confirm email dispatch",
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
// The explicitly enabled HTTP-only smoke mode can run without credentials.
func AuthorizedInternal(cfg *config.Config, r *http.Request) bool {
	expected := strings.TrimSpace(cfg.InternalEngineSecret)
	if expected == "" {
		return cfg.AllowHTTPOnly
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
