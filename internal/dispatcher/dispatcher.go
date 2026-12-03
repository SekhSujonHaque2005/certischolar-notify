package dispatcher

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/providers"
	"github.com/redis/go-redis/v9"
)

// SendOutcome classifies a provider delivery attempt so the worker knows
// whether to fallback, retry, or halt to prevent duplicate emails.
type SendOutcome int

const (
	OutcomeAccepted SendOutcome = iota
	OutcomeDefiniteTransientFailure
	OutcomePermanentFailure
	OutcomeAmbiguousTimeout
)

func (o SendOutcome) String() string {
	switch o {
	case OutcomeAccepted:
		return "accepted"
	case OutcomeDefiniteTransientFailure:
		return "definite_transient_failure"
	case OutcomePermanentFailure:
		return "permanent_failure"
	case OutcomeAmbiguousTimeout:
		return "ambiguous_timeout"
	default:
		return "unknown"
	}
}

// Dispatcher attempts delivery across the configured 3-tier provider waterfall.
type Dispatcher struct {
	providers []providers.EmailProvider
	rdb       *redis.Client
	cfg       *config.Config
	logger    *slog.Logger
}

// New creates a waterfall Dispatcher.
func New(provs []providers.EmailProvider, rdb *redis.Client, cfg *config.Config, logger *slog.Logger) *Dispatcher {
	if logger == nil {
		logger = slog.Default()
	}
	return &Dispatcher{
		providers: provs,
		rdb:       rdb,
		cfg:       cfg,
		logger:    logger,
	}
}

// Providers returns active provider names in priority order.
func (d *Dispatcher) Providers() []string {
	names := make([]string, 0, len(d.providers))
	for _, p := range d.providers {
		names = append(names, p.Name())
	}
	return names
}

// Dispatch executes the waterfall: Brevo -> Mailjet -> Resend.
// It halts immediately on OutcomeAmbiguousTimeout to preserve zero-duplicate safety,
// and falls back across providers on definite HTTP rejections.
func (d *Dispatcher) Dispatch(ctx context.Context, outboxID, to, subject, htmlBody string) (SendOutcome, string, string, error) {
	if len(d.providers) == 0 {
		return OutcomePermanentFailure, "none", "", errors.New("no email providers configured")
	}

	var lastOutcome SendOutcome
	var lastProvider string
	var lastErr error
	sawTransient := false

	for i, p := range d.providers {
		quotaKey := d.cfg.QuotaKey(p.Name())
		if d.rdb != nil {
			if exhausted, err := d.rdb.Exists(ctx, quotaKey).Result(); err == nil && exhausted > 0 {
				d.logger.Info("skipping quota-depleted provider", "provider", p.Name(), "outbox_id", outboxID)
				continue
			}
		}

		msgID, err := p.Send(ctx, outboxID, to, subject, htmlBody)
		if err == nil {
			d.logger.Info("email accepted by provider", "provider", p.Name(), "outbox_id", outboxID, "provider_message_id", msgID)
			return OutcomeAccepted, p.Name(), msgID, nil
		}

		outcome := ClassifyError(err)
		lastOutcome, lastProvider, lastErr = outcome, p.Name(), err
		if outcome == OutcomeDefiniteTransientFailure {
			sawTransient = true
		}

		if d.rdb != nil && IsQuotaExhausted(err) {
			_ = d.rdb.Set(ctx, quotaKey, "1", 6*time.Hour).Err()
			d.logger.Warn("provider quota exhausted; short-circuiting for 6h", "provider", p.Name(), "outbox_id", outboxID)
		}

		if outcome == OutcomeAmbiguousTimeout {
			d.logger.Error("provider acceptance is uncertain; halting waterfall",
				"provider", p.Name(), "outbox_id", outboxID, "error", err)
			return OutcomeAmbiguousTimeout, p.Name(), "", err
		}

		if i < len(d.providers)-1 {
			d.logger.Warn("provider rejected message; trying fallback",
				"provider", p.Name(), "fallback", d.providers[i+1].Name(), "outbox_id", outboxID, "outcome", outcome.String(), "error", err)
		}
	}

	if lastErr == nil {
		return OutcomeDefiniteTransientFailure, "none", "", errors.New("all email providers exhausted or temporarily quota-depleted")
	}
	if sawTransient {
		lastOutcome = OutcomeDefiniteTransientFailure
	}
	d.logger.Warn("all email providers failed",
		"provider", lastProvider, "outbox_id", outboxID, "outcome", lastOutcome.String(), "error", lastErr)
	return lastOutcome, lastProvider, "", lastErr
}

// ClassifyError permits fallback only after a definite provider rejection.
func ClassifyError(err error) SendOutcome {
	if err == nil {
		return OutcomeAccepted
	}
	var response *providers.HTTPError
	if !errors.As(err, &response) {
		return OutcomeAmbiguousTimeout
	}
	switch response.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusPaymentRequired, http.StatusTooManyRequests:
		return OutcomeDefiniteTransientFailure
	case http.StatusBadRequest, http.StatusNotFound, http.StatusUnprocessableEntity:
		return OutcomePermanentFailure
	default:
		return OutcomeAmbiguousTimeout
	}
}

func IsQuotaExhausted(err error) bool {
	var response *providers.HTTPError
	return errors.As(err, &response) && response.QuotaExhausted
}
