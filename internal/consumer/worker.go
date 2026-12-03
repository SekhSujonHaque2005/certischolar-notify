package consumer

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/dispatcher"
	"github.com/certischolar/certischolar-notifications/internal/lua"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/internal/privacy"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var (
	ErrAlreadyTerminal = errors.New("job already terminal in core")
	ErrSecretExpired   = errors.New("secret expired before dispatch")
)

const processedTTLSeconds = 30 * 24 * 3600

type StatusNotification struct {
	OutboxID   string `json:"outbox_id"`
	Status     string `json:"status"`
	Provider   string `json:"provider"`
	MsgID      string `json:"msg_id"`
	Reason     string `json:"reason"`
	Attempt    int    `json:"attempt"`
	RetryCount int    `json:"retry_count,omitempty"`
}

type delivery struct {
	outboxID  string
	messageID string
	owner     string
	attempt   int
}

func (d delivery) status(status, provider, messageID, reason string) string {
	payload, _ := json.Marshal(StatusNotification{
		OutboxID: d.outboxID, Status: status, Provider: provider, MsgID: messageID,
		Reason: reason, Attempt: d.attempt,
	})
	return string(payload)
}

type Worker struct {
	rdb        *redis.Client
	cfg        *config.Config
	dispatcher *dispatcher.Dispatcher
	httpClient *http.Client
	logger     *slog.Logger
	metrics    *metrics.Registry
}

func NewWorker(
	rdb *redis.Client,
	cfg *config.Config,
	disp *dispatcher.Dispatcher,
	httpClient *http.Client,
	reg *metrics.Registry,
	logger *slog.Logger,
) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	return &Worker{rdb: rdb, cfg: cfg, dispatcher: disp, httpClient: httpClient, logger: logger, metrics: reg}
}

// ProcessMessage persists a send intent before contacting any provider and
// records its outcome with the stream acknowledgment.
func (w *Worker) ProcessMessage(ctx context.Context, msg redis.XMessage) {
	job := delivery{
		outboxID:  stringValue(msg.Values["outbox_id"]),
		messageID: msg.ID,
		owner:     uuid.NewString(),
		attempt:   parseAttempt(msg.Values["attempt"], msg.Values["attempt_count"]),
	}
	if job.outboxID == "" {
		w.logger.Error("malformed stream message without outbox_id", "msg_id", msg.ID)
		_ = w.rdb.XAck(ctx, w.cfg.StreamName, w.cfg.ConsumerGroup, msg.ID).Err()
		return
	}

	keys := w.jobKeys(job)
	result, err := lua.AcquireDispatchLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, keys.processed, keys.lock, keys.nextAttempt},
		w.cfg.ConsumerGroup, job.messageID, job.owner, w.cfg.DispatchLockTTL.Milliseconds(), job.attempt,
	).Int()
	if err != nil {
		w.logger.Warn("failed acquiring dispatch lock", "outbox_id", job.outboxID, "error", err)
		return
	}
	if result != 1 {
		return
	}

	workCtx, cancelWork := context.WithTimeout(ctx, w.cfg.HTTPWriteTimeout)
	defer cancelWork()
	active, err := w.rdb.Exists(workCtx, keys.inFlight).Result()
	if err != nil {
		w.logger.Warn("failed checking active provider attempt", "outbox_id", job.outboxID, "error", err)
		return
	}
	if active != 0 {
		w.haltForReconciliation(ctx, job, "", "provider outcome unknown after interrupted dispatch")
		return
	}

	to := stringValue(msg.Values["to"])
	template := stringValue(msg.Values["template"])
	subject := stringValue(msg.Values["subject"])
	htmlBody := stringValue(msg.Values["html_body"])
	priority := stringValue(msg.Values["priority"])

	if to == "" || subject == "" || htmlBody == "" {
		recoveredTo, recoveredSubject, recoveredBody, err := w.recoverPayload(workCtx, job.outboxID)
		if err != nil {
			if errors.Is(err, ErrAlreadyTerminal) {
				w.complete(ctx, job, "accepted", "")
			} else {
				w.retry(ctx, job, to, template, subject, htmlBody, priority, "Core payload recovery failed")
			}
			return
		}
		if to == "" {
			to = recoveredTo
		}
		if subject == "" {
			subject = recoveredSubject
		}
		if htmlBody == "" {
			htmlBody = recoveredBody
		}
	}

	terminal, status, err := w.checkDurableJobStatus(workCtx, job.outboxID)
	if err != nil {
		w.retry(ctx, job, to, template, subject, htmlBody, priority, "Core status check failed")
		return
	}
	if terminal {
		w.complete(ctx, job, status, "")
		return
	}

	if err := privacy.ValidateOutboundContent(subject, htmlBody); err != nil {
		w.moveToDLQ(ctx, job, "", err.Error())
		return
	}

	finalHTML, err := w.hydrateBody(workCtx, job.outboxID, htmlBody)
	if err != nil {
		switch {
		case errors.Is(err, ErrAlreadyTerminal):
			w.complete(ctx, job, "accepted", "")
		case errors.Is(err, ErrSecretExpired):
			w.complete(ctx, job, "failed", job.status("failed", "", "", ErrSecretExpired.Error()))
		default:
			w.retry(ctx, job, to, template, subject, htmlBody, priority, "Core secret hydration failed")
		}
		return
	}

	begun, err := lua.BeginProviderSendLua.Run(workCtx, w.rdb,
		[]string{keys.lock, keys.inFlight, w.cfg.StatusRetryZSet},
		job.owner, processedTTLSeconds, time.Now().Unix(), job.status("in_flight", "", "", ""),
	).Int()
	if err != nil {
		w.logger.Error("failed to record provider send intent", "outbox_id", job.outboxID, "error", err)
		return
	}
	if begun != 1 {
		return
	}
	w.metrics.ProcessedTotal.Add(1)
	outcome, provider, messageID, dispatchErr := w.dispatcher.Dispatch(workCtx, job.outboxID, to, subject, finalHTML)

	// An interrupted Redis commit leaves the send intent visible to a reclaiming
	// worker, which moves the uncertain attempt to reconciliation.
	persistCtx, cancelPersist := context.WithTimeout(context.Background(), w.cfg.RedisPersistTimeout)
	defer cancelPersist()
	errReason := ""
	if dispatchErr != nil {
		errReason = dispatchErr.Error()
	}
	switch outcome {
	case dispatcher.OutcomeAccepted:
		if w.complete(persistCtx, job, "accepted", job.status("accepted", provider, messageID, "")) {
			w.metrics.SentTotal.Add(1)
		}
	case dispatcher.OutcomePermanentFailure:
		w.metrics.FailedTotal.Add(1)
		if errReason == "" {
			errReason = "Provider permanently rejected the message"
		}
		w.moveToDLQ(persistCtx, job, provider, errReason)
	case dispatcher.OutcomeAmbiguousTimeout:
		if errReason == "" {
			errReason = "Provider outcome unknown after timeout or connection failure"
		}
		w.haltForReconciliation(persistCtx, job, provider, errReason)
	default:
		w.metrics.FailedTotal.Add(1)
		if errReason == "" {
			errReason = "Provider temporarily rejected the message"
		}
		w.retry(persistCtx, job, to, template, subject, htmlBody, priority, errReason)
	}
}

type deliveryKeys struct {
	processed   string
	lock        string
	inFlight    string
	nextAttempt string
}

func (w *Worker) jobKeys(job delivery) deliveryKeys {
	return deliveryKeys{
		processed:   w.cfg.ProcessedKey(job.outboxID),
		lock:        w.cfg.LockKey(job.outboxID),
		inFlight:    w.cfg.KeyPrefix + ":send:" + job.outboxID,
		nextAttempt: w.cfg.KeyPrefix + ":attempt:" + job.outboxID,
	}
}

func (w *Worker) complete(ctx context.Context, job delivery, state, status string) bool {
	keys := w.jobKeys(job)
	result, err := lua.CompleteLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, keys.processed, keys.lock, keys.inFlight, keys.nextAttempt, w.cfg.StatusRetryZSet},
		w.cfg.ConsumerGroup, job.messageID, job.owner, state, processedTTLSeconds, time.Now().Unix(), status,
	).Int()
	return w.committed(job, state, result, err)
}

func (w *Worker) retry(ctx context.Context, job delivery, to, template, subject, htmlBody, priority, reason string) {
	job.attempt++
	if job.attempt >= w.cfg.MaxRetries {
		w.moveToDLQ(ctx, job, "", reason)
		return
	}
	now := time.Now()
	payload, _ := json.Marshal(map[string]any{
		"outbox_id": job.outboxID, "to": to, "template": template, "subject": subject,
		"html_body": htmlBody, "priority": priority, "attempt": job.attempt,
	})
	keys := w.jobKeys(job)
	result, err := lua.RetryAndAckLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, w.cfg.DelayedZSet, keys.lock, keys.inFlight, keys.nextAttempt, w.cfg.StatusRetryZSet},
		w.cfg.ConsumerGroup, job.messageID, job.owner, now.Add(computeBackoff(job.attempt)).Unix(), string(payload),
		job.attempt, processedTTLSeconds, now.Unix(), job.status("retrying", "", "", reason),
	).Int()
	if w.committed(job, "retrying", result, err) {
		w.metrics.RetriedTotal.Add(1)
	}
}

func (w *Worker) haltForReconciliation(ctx context.Context, job delivery, provider, reason string) {
	target := w.cfg.ReconcileStream
	if target == "" {
		target = w.cfg.DLQStream
	}
	if w.recordFailure(ctx, job, target, "failed", provider, reason) {
		w.metrics.FailedTotal.Add(1)
		w.metrics.AmbiguousTimeoutTotal.Add(1)
		w.logger.Warn("send requires reconciliation", "outbox_id", job.outboxID, "stream", target)
	}
}

func (w *Worker) moveToDLQ(ctx context.Context, job delivery, provider, reason string) {
	if w.recordFailure(ctx, job, w.cfg.DLQStream, "dead_lettered", provider, reason) {
		w.metrics.DLQTotal.Add(1)
		w.logger.Warn("moved job to dead-letter queue", "outbox_id", job.outboxID, "reason", reason)
	}
}

func (w *Worker) recordFailure(ctx context.Context, job delivery, stream, state, provider, reason string) bool {
	keys := w.jobKeys(job)
	now := time.Now()
	result, err := lua.DlqLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, stream, keys.processed, keys.lock, keys.inFlight, keys.nextAttempt, w.cfg.StatusRetryZSet},
		w.cfg.ConsumerGroup, job.messageID, job.owner, job.outboxID, reason, job.attempt,
		now.UTC().Format(time.RFC3339), state, processedTTLSeconds, now.Unix(), job.status(state, provider, "", reason),
	).Int()
	return w.committed(job, state, result, err)
}

func (w *Worker) committed(job delivery, state string, result int, err error) bool {
	if err != nil || result != 1 {
		w.logger.Error("dispatch state was not confirmed", "outbox_id", job.outboxID, "state", state, "error", err)
		return false
	}
	return true
}

func (w *Worker) hydrateBody(ctx context.Context, outboxID, htmlBody string) (string, error) {
	hasOTP := strings.Contains(htmlBody, "{{OTP_PLACEHOLDER}}")
	hasReset := strings.Contains(htmlBody, "{{RESET_LINK_PLACEHOLDER}}")
	if !hasOTP && !hasReset {
		return htmlBody, nil
	}

	secretBytes, err := w.resolveSecret(ctx, outboxID)
	if err != nil {
		return "", err
	}
	defer zeroBytes(secretBytes)

	escaped := html.EscapeString(string(secretBytes))
	if hasOTP {
		htmlBody = strings.ReplaceAll(htmlBody, "{{OTP_PLACEHOLDER}}", escaped)
	}
	if hasReset {
		htmlBody = strings.ReplaceAll(htmlBody, "{{RESET_LINK_PLACEHOLDER}}", escaped)
	}
	return htmlBody, nil
}

func (w *Worker) recoverPayload(ctx context.Context, outboxID string) (to, subject, htmlBody string, err error) {
	endpoint := fmt.Sprintf("%s/internal/v1/notify/recover/%s/", w.cfg.CoreInternalURL, url.PathEscape(outboxID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", "", "", err
	}
	req.Header.Set("X-Internal-Engine-Secret", w.cfg.InternalEngineSecret)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return "", "", "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusConflict {
		return "", "", "", ErrAlreadyTerminal
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", "", fmt.Errorf("core recover returned HTTP %d", resp.StatusCode)
	}

	var data struct {
		To       string `json:"to"`
		Subject  string `json:"subject"`
		HTMLBody string `json:"html_body"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return "", "", "", err
	}
	return data.To, data.Subject, data.HTMLBody, nil
}

func (w *Worker) checkDurableJobStatus(ctx context.Context, outboxID string) (bool, string, error) {
	endpoint := fmt.Sprintf("%s/internal/v1/notify/job/%s/status/", w.cfg.CoreInternalURL, url.PathEscape(outboxID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, "", err
	}
	req.Header.Set("X-Internal-Engine-Secret", w.cfg.InternalEngineSecret)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return false, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return false, "", nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, "", fmt.Errorf("core status returned HTTP %d", resp.StatusCode)
	}

	var data struct {
		Status     string `json:"status"`
		IsTerminal bool   `json:"is_terminal"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return false, "", err
	}
	return data.IsTerminal, data.Status, nil
}

func (w *Worker) resolveSecret(ctx context.Context, outboxID string) ([]byte, error) {
	endpoint := fmt.Sprintf("%s/internal/v1/notify/secret/%s/", w.cfg.CoreInternalURL, url.PathEscape(outboxID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Internal-Engine-Secret", w.cfg.InternalEngineSecret)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusConflict {
		return nil, ErrAlreadyTerminal
	}
	if resp.StatusCode == http.StatusGone {
		return nil, ErrSecretExpired
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("core secret returned HTTP %d", resp.StatusCode)
	}

	var data struct {
		Secret string `json:"secret"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return nil, err
	}
	return []byte(data.Secret), nil
}

// PostCoreStatus delivers an outbox status update to certischolar-core.
// HTTP-only dispatch callers can enqueue messages without a corresponding Core row.
func PostCoreStatus(ctx context.Context, client *http.Client, cfg *config.Config, n StatusNotification) error {
	endpoint := fmt.Sprintf("%s/internal/v1/notify/job/%s/status/", cfg.CoreInternalURL, url.PathEscape(n.OutboxID))
	payload := map[string]any{
		"status":              n.Status,
		"provider":            n.Provider,
		"provider_message_id": n.MsgID,
		"reason":              n.Reason,
		"attempt_count":       n.Attempt,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Engine-Secret", cfg.InternalEngineSecret)

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if (resp.StatusCode >= 200 && resp.StatusCode < 300) || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("core rejected notification status with HTTP %d", resp.StatusCode)
}

func computeBackoff(attempt int) time.Duration {
	baseSeconds := 30.0 * math.Pow(2, float64(attempt-1))
	if baseSeconds > 600 {
		baseSeconds = 600
	}
	jitterMs := int64(0)
	if n, err := rand.Int(rand.Reader, big.NewInt(5000)); err == nil {
		jitterMs = n.Int64()
	}
	return time.Duration(baseSeconds)*time.Second + time.Duration(jitterMs)*time.Millisecond
}

func zeroBytes(buf []byte) {
	for i := range buf {
		buf[i] = 0
	}
}

func stringValue(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	if v == nil {
		return ""
	}
	return fmt.Sprintf("%v", v)
}

func parseAttempt(primary, fallback any) int {
	for _, raw := range []any{primary, fallback} {
		s := stringValue(raw)
		if s == "" {
			continue
		}
		if n, err := strconv.Atoi(s); err == nil && n >= 0 {
			return n
		}
	}
	return 0
}
