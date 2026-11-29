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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/internal/dispatcher"
	"github.com/certischolar/certischolar-notifications/internal/lua"
	"github.com/certischolar/certischolar-notifications/internal/metrics"
	"github.com/certischolar/certischolar-notifications/internal/privacy"
	"github.com/redis/go-redis/v9"
)

var (
	// ErrAlreadyTerminal indicates certischolar-core already transitioned the outbox row to a terminal state.
	ErrAlreadyTerminal = errors.New("job already terminal in core")
	// ErrSecretExpired indicates the short-lived OTP or recovery secret expired before delivery.
	ErrSecretExpired = errors.New("secret expired before dispatch")
)

const (
	processedTTLSeconds   = 30 * 24 * 3600
	statusNotifyTimeout   = 5 * time.Second
	maxStatusRetryAttempts = 20
)

// StatusNotification represents a durable Core outbox status callback.
type StatusNotification struct {
	OutboxID   string `json:"outbox_id"`
	Status     string `json:"status"`
	Provider   string `json:"provider"`
	MsgID      string `json:"msg_id"`
	Reason     string `json:"reason"`
	Attempt    int    `json:"attempt"`
	RetryCount int    `json:"retry_count,omitempty"`
}

// Worker processes Redis Stream notification jobs with Line-1 idempotency,
// Core secret hydration, SRS FR-10.1 privacy validation, and 3-tier waterfall dispatch.
type Worker struct {
	rdb        *redis.Client
	cfg        *config.Config
	dispatcher *dispatcher.Dispatcher
	httpClient *http.Client
	logger     *slog.Logger
	metrics    *metrics.Registry

	notifyChan chan StatusNotification
	notifyOnce sync.Once
	notifyWg   sync.WaitGroup
}

// NewWorker initializes a Worker and starts its background Core status reporter.
func NewWorker(
	ctx context.Context,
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
	w := &Worker{
		rdb:        rdb,
		cfg:        cfg,
		dispatcher: disp,
		httpClient: httpClient,
		logger:     logger,
		metrics:    reg,
		notifyChan: make(chan StatusNotification, 1024),
	}
	w.startNotifier(ctx)
	return w
}

// Close closes the status notification queue and waits for pending Core callbacks to flush.
func (w *Worker) Close() {
	w.notifyOnce.Do(func() {
		close(w.notifyChan)
	})
	w.notifyWg.Wait()
}

// ProcessMessage executes the full lifecycle for one Redis Stream entry.
func (w *Worker) ProcessMessage(ctx context.Context, msg redis.XMessage) {
	msgID := msg.ID
	outboxID := stringValue(msg.Values["outbox_id"])
	if outboxID == "" {
		w.logger.Error("malformed stream message without outbox_id; acking", "msg_id", msgID)
		_ = w.rdb.XAck(ctx, w.cfg.StreamName, w.cfg.ConsumerGroup, msgID).Err()
		return
	}

	processedKey := w.cfg.ProcessedKey(outboxID)
	lockKey := w.cfg.LockKey(outboxID)

	// 1. Fast Redis idempotency check.
	ackRes, err := lua.AckIfAcceptedLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, processedKey, lockKey},
		w.cfg.ConsumerGroup, msgID,
	).Int()
	if err == nil && ackRes == 1 {
		w.logger.Info("skipped already-processed job", "outbox_id", outboxID)
		return
	}

	// 2. Distributed lock so concurrent workers never race on the same outbox ID.
	acquired, err := w.rdb.SetNX(ctx, lockKey, w.cfg.ConsumerName, w.cfg.DispatchLockTTL).Result()
	if err != nil {
		w.logger.Warn("failed acquiring distributed lock", "outbox_id", outboxID, "error", err)
		return
	}
	if !acquired {
		w.logger.Info("job locked by another worker", "outbox_id", outboxID)
		return
	}

	workCtx, cancelWork := context.WithTimeout(ctx, w.cfg.HTTPWriteTimeout)
	defer cancelWork()

	to := stringValue(msg.Values["to"])
	template := stringValue(msg.Values["template"])
	subject := stringValue(msg.Values["subject"])
	htmlBody := stringValue(msg.Values["html_body"])
	priority := stringValue(msg.Values["priority"])
	attempt := parseAttempt(msg.Values["attempt"], msg.Values["attempt_count"])

	// 3. Recover missing payload fields from Core if needed.
	if to == "" || subject == "" || htmlBody == "" {
		rTo, rSub, rBody, rErr := w.recoverPayload(workCtx, outboxID)
		if rErr != nil {
			if errors.Is(rErr, ErrAlreadyTerminal) {
				w.skipTerminal(ctx, msgID, outboxID, processedKey, lockKey, "accepted")
				return
			}
			w.handleRetryOrDLQ(ctx, msgID, outboxID, to, template, subject, htmlBody, priority, attempt,
				fmt.Sprintf("core payload recovery failed: %v", rErr))
			return
		}
		if to == "" {
			to = rTo
		}
		if subject == "" {
			subject = rSub
		}
		if htmlBody == "" {
			htmlBody = rBody
		}
	}

	// 4. Durable terminal guard against certischolar-core.
	isTerminal, status, stErr := w.checkDurableJobStatus(workCtx, outboxID)
	if stErr != nil {
		w.handleRetryOrDLQ(ctx, msgID, outboxID, to, template, subject, htmlBody, priority, attempt,
			fmt.Sprintf("core status check failed: %v", stErr))
		return
	}
	if isTerminal {
		w.skipTerminal(ctx, msgID, outboxID, processedKey, lockKey, status)
		return
	}

	// 5. Enforce SRS FR-10.1 privacy guard before hydrating any secret.
	if pErr := privacy.ValidateOutboundContent(subject, htmlBody); pErr != nil {
		w.moveToDLQ(ctx, msgID, outboxID, lockKey, attempt, pErr.Error())
		w.queueCoreStatus(outboxID, "dead_lettered", "", "", pErr.Error(), attempt)
		return
	}

	// 6. Hydrate ephemeral secret from Core and zeroize buffer immediately after.
	finalHTML, hErr := w.hydrateBody(workCtx, outboxID, htmlBody)
	if hErr != nil {
		switch {
		case errors.Is(hErr, ErrAlreadyTerminal):
			w.skipTerminal(ctx, msgID, outboxID, processedKey, lockKey, "accepted")
		case errors.Is(hErr, ErrSecretExpired):
			w.skipTerminal(ctx, msgID, outboxID, processedKey, lockKey, "failed")
			w.queueCoreStatus(outboxID, "failed", "", "", ErrSecretExpired.Error(), attempt)
		default:
			w.handleRetryOrDLQ(ctx, msgID, outboxID, to, template, subject, htmlBody, priority, attempt,
				fmt.Sprintf("secret hydration failed: %v", hErr))
		}
		return
	}

	// 7. Mark in-flight and execute 3-tier waterfall dispatch.
	w.metrics.ProcessedTotal.Add(1)
	w.queueCoreStatus(outboxID, "in_flight", "", "", "", attempt)

	outcome, providerName, providerMsgID, dispatchErr := w.dispatcher.Dispatch(workCtx, outboxID, to, subject, finalHTML)

	persistCtx, cancelPersist := context.WithTimeout(context.Background(), w.cfg.RedisPersistTimeout)
	defer cancelPersist()

	switch outcome {
	case dispatcher.OutcomeAccepted:
		w.metrics.SentTotal.Add(1)
		if err := lua.SuccessLua.Run(persistCtx, w.rdb,
			[]string{w.cfg.StreamName, processedKey, lockKey},
			w.cfg.ConsumerGroup, msgID, processedTTLSeconds,
		).Err(); err != nil {
			w.logger.Error("SuccessLua failed after accepted send", "outbox_id", outboxID, "error", err)
		}
		w.queueCoreStatus(outboxID, "accepted", providerName, providerMsgID, "", attempt)
		w.logger.Info("dispatched email successfully",
			"outbox_id", outboxID,
			"recipient", privacy.MaskRecipient(to),
			"provider", providerName,
		)

	case dispatcher.OutcomePermanentFailure:
		w.metrics.FailedTotal.Add(1)
		reason := fmt.Sprintf("permanent failure (%s): %v", providerName, dispatchErr)
		w.moveToDLQ(persistCtx, msgID, outboxID, lockKey, attempt, reason)
		w.queueCoreStatus(outboxID, "dead_lettered", providerName, "", reason, attempt)

	case dispatcher.OutcomeAmbiguousTimeout:
		// Never blindly auto-retry after an ambiguous provider timeout because the provider
		// may have already accepted the email. Halt safely for explicit reconciliation.
		w.metrics.FailedTotal.Add(1)
		w.metrics.AmbiguousTimeoutTotal.Add(1)
		reason := fmt.Sprintf("ambiguous_timeout (%s): halted resend pending reconciliation (%v)", providerName, dispatchErr)
		w.haltForReconciliation(persistCtx, msgID, outboxID, lockKey, attempt, reason)
		w.queueCoreStatus(outboxID, "failed", providerName, "", reason, attempt)

	default: // DefiniteTransientFailure
		w.metrics.FailedTotal.Add(1)
		reason := fmt.Sprintf("%s (%s): %v", outcome.String(), providerName, dispatchErr)
		w.handleRetryOrDLQ(persistCtx, msgID, outboxID, to, template, subject, htmlBody, priority, attempt, reason)
	}
}

func (w *Worker) skipTerminal(ctx context.Context, msgID, outboxID, processedKey, lockKey, status string) {
	persistCtx, cancel := context.WithTimeout(ctx, w.cfg.RedisPersistTimeout)
	defer cancel()
	if err := lua.SkipTerminalLua.Run(persistCtx, w.rdb,
		[]string{w.cfg.StreamName, processedKey, lockKey},
		w.cfg.ConsumerGroup, msgID, status, processedTTLSeconds,
	).Err(); err != nil {
		w.logger.Warn("SkipTerminalLua failed", "outbox_id", outboxID, "error", err)
	}
}

func (w *Worker) handleRetryOrDLQ(
	ctx context.Context,
	msgID, outboxID, to, template, subject, htmlBody, priority string,
	attempt int,
	reason string,
) {
	nextAttempt := attempt + 1
	lockKey := w.cfg.LockKey(outboxID)

	if nextAttempt >= w.cfg.MaxRetries {
		w.moveToDLQ(ctx, msgID, outboxID, lockKey, nextAttempt, reason)
		w.queueCoreStatus(outboxID, "dead_lettered", "", "", reason, nextAttempt)
		return
	}

	delay := computeBackoff(nextAttempt)
	nextRetryAt := time.Now().Add(delay).Unix()
	jobPayload, _ := json.Marshal(map[string]any{
		"outbox_id": outboxID,
		"to":        to,
		"template":  template,
		"subject":   subject,
		"html_body": htmlBody,
		"priority":  priority,
		"attempt":   nextAttempt,
	})

	if err := lua.RetryAndAckLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, w.cfg.DelayedZSet, lockKey},
		w.cfg.ConsumerGroup, msgID, nextRetryAt, string(jobPayload),
	).Err(); err != nil {
		w.logger.Error("RetryAndAckLua failed", "outbox_id", outboxID, "error", err)
		return
	}

	w.metrics.RetriedTotal.Add(1)
	w.queueCoreStatus(outboxID, "retrying", "", "", reason, nextAttempt)
	w.logger.Warn("scheduled job retry",
		"outbox_id", outboxID,
		"attempt", nextAttempt,
		"delay_seconds", int(delay.Seconds()),
		"reason", reason,
	)
}

func (w *Worker) haltForReconciliation(ctx context.Context, msgID, outboxID, lockKey string, attempts int, reason string) {
	targetStream := w.cfg.ReconcileStream
	if targetStream == "" {
		targetStream = w.cfg.DLQStream
	}
	processedKey := w.cfg.ProcessedKey(outboxID)
	failedAt := time.Now().UTC().Format(time.RFC3339)
	if err := lua.DlqLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, targetStream, processedKey, lockKey},
		w.cfg.ConsumerGroup, msgID, outboxID, reason, strconv.Itoa(attempts), failedAt, processedTTLSeconds,
	).Err(); err != nil {
		w.logger.Error("failed halting ambiguous job for reconciliation", "outbox_id", outboxID, "error", err)
		return
	}
	w.logger.Warn("halted job after ambiguous timeout pending reconciliation", "outbox_id", outboxID, "stream", targetStream)
}

func (w *Worker) moveToDLQ(ctx context.Context, msgID, outboxID, lockKey string, attempts int, reason string) {
	processedKey := w.cfg.ProcessedKey(outboxID)
	failedAt := time.Now().UTC().Format(time.RFC3339)

	if err := lua.DlqLua.Run(ctx, w.rdb,
		[]string{w.cfg.StreamName, w.cfg.DLQStream, processedKey, lockKey},
		w.cfg.ConsumerGroup, msgID, outboxID, reason, strconv.Itoa(attempts), failedAt, processedTTLSeconds,
	).Err(); err != nil {
		w.logger.Error("DlqLua failed", "outbox_id", outboxID, "error", err)
		return
	}
	w.metrics.DLQTotal.Add(1)
	w.logger.Error("moved job to dead-letter queue", "outbox_id", outboxID, "attempts", attempts, "reason", reason)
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
	url := fmt.Sprintf("%s/internal/v1/notify/recover/%s/", w.cfg.CoreInternalURL, outboxID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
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
	url := fmt.Sprintf("%s/internal/v1/notify/job/%s/status/", w.cfg.CoreInternalURL, outboxID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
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
	url := fmt.Sprintf("%s/internal/v1/notify/secret/%s/", w.cfg.CoreInternalURL, outboxID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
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

func (w *Worker) startNotifier(ctx context.Context) {
	w.notifyWg.Add(1)
	go func() {
		defer w.notifyWg.Done()
		for {
			select {
			case <-ctx.Done():
				drainCtx, cancel := context.WithTimeout(context.Background(), statusNotifyTimeout)
				for {
					select {
					case n, ok := <-w.notifyChan:
						if !ok {
							cancel()
							return
						}
						w.sendCoreStatus(drainCtx, n)
					default:
						cancel()
						return
					}
				}
			case n, ok := <-w.notifyChan:
				if !ok {
					return
				}
				pCtx, cancel := context.WithTimeout(context.Background(), statusNotifyTimeout)
				w.sendCoreStatus(pCtx, n)
				cancel()
			}
		}
	}()
}

func (w *Worker) queueCoreStatus(outboxID, status, provider, msgID, reason string, attempt int) {
	n := StatusNotification{
		OutboxID: outboxID,
		Status:   status,
		Provider: provider,
		MsgID:    msgID,
		Reason:   reason,
		Attempt:  attempt,
	}
	select {
	case w.notifyChan <- n:
	default:
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), statusNotifyTimeout)
			defer cancel()
			w.sendCoreStatus(ctx, n)
		}()
	}
}

func (w *Worker) sendCoreStatus(ctx context.Context, n StatusNotification) {
	if err := PostCoreStatus(ctx, w.httpClient, w.cfg, n); err != nil {
		w.logger.Warn("core status callback failed; queueing durable status retry",
			"outbox_id", n.OutboxID, "status", n.Status, "error", err)
		if err := EnqueueStatusRetry(context.Background(), w.rdb, w.cfg, w.metrics, n); err != nil {
			w.logger.Error("failed queueing durable status retry", "outbox_id", n.OutboxID, "error", err)
		}
	}
}

// PostCoreStatus delivers an outbox status update to certischolar-core.
// It returns a non-nil error only for transient failures (network, 429, 5xx) so callers know to retry.
func PostCoreStatus(ctx context.Context, client *http.Client, cfg *config.Config, n StatusNotification) error {
	url := fmt.Sprintf("%s/internal/v1/notify/job/%s/status/", cfg.CoreInternalURL, n.OutboxID)
	payload := map[string]any{
		"status":              n.Status,
		"provider":            n.Provider,
		"provider_message_id": n.MsgID,
		"reason":              n.Reason,
		"attempt_count":       n.Attempt,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Engine-Secret", cfg.InternalEngineSecret)

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		return fmt.Errorf("core returned transient HTTP %d", resp.StatusCode)
	}
	return nil
}

// EnqueueStatusRetry stores an undelivered status update in Redis for periodic scheduler retry.
func EnqueueStatusRetry(ctx context.Context, rdb *redis.Client, cfg *config.Config, reg *metrics.Registry, n StatusNotification) error {
	if rdb == nil || cfg.StatusRetryZSet == "" {
		return errors.New("status retry store unconfigured")
	}
	if n.RetryCount >= maxStatusRetryAttempts {
		return fmt.Errorf("exceeded max status retry attempts (%d)", maxStatusRetryAttempts)
	}
	n.RetryCount++
	delaySeconds := math.Min(300, 5*math.Pow(2, float64(n.RetryCount-1)))
	raw, err := json.Marshal(n)
	if err != nil {
		return err
	}
	pCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := rdb.ZAdd(pCtx, cfg.StatusRetryZSet, redis.Z{
		Score:  float64(time.Now().Add(time.Duration(delaySeconds) * time.Second).Unix()),
		Member: string(raw),
	}).Err(); err != nil {
		return err
	}
	if reg != nil {
		reg.StatusRetryQueued.Add(1)
	}
	return nil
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
