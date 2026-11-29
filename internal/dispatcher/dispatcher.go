package dispatcher

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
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
// It halts immediately on OutcomeAmbiguousTimeout or OutcomePermanentFailure to preserve
// zero-duplicate safety and avoid spamming invalid addresses.
func (d *Dispatcher) Dispatch(ctx context.Context, outboxID, to, subject, htmlBody string) (SendOutcome, string, string, error) {
	if len(d.providers) == 0 {
		return OutcomePermanentFailure, "none", "", errors.New("no email providers configured")
	}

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

		if d.rdb != nil && IsQuotaExhausted(err) {
			_ = d.rdb.Set(ctx, quotaKey, "1", 6*time.Hour).Err()
			d.logger.Warn("provider quota exhausted; short-circuiting for 6h", "provider", p.Name(), "outbox_id", outboxID)
		}

		if outcome == OutcomeAmbiguousTimeout {
			d.logger.Error("ambiguous provider timeout; halting waterfall to prevent duplicate send",
				"provider", p.Name(), "outbox_id", outboxID, "error", err)
			return OutcomeAmbiguousTimeout, p.Name(), "", err
		}

		if outcome == OutcomePermanentFailure {
			d.logger.Error("permanent provider error; halting waterfall",
				"provider", p.Name(), "outbox_id", outboxID, "error", err)
			return OutcomePermanentFailure, p.Name(), "", err
		}

		if i < len(d.providers)-1 {
			d.logger.Warn("primary provider failed with transient error; trying fallback",
				"provider", p.Name(), "fallback", d.providers[i+1].Name(), "outbox_id", outboxID, "error", err)
		} else {
			d.logger.Warn("final fallback provider failed",
				"provider", p.Name(), "outbox_id", outboxID, "outcome", outcome.String(), "error", err)
			return outcome, p.Name(), "", err
		}
	}

	return OutcomeDefiniteTransientFailure, "none", "", errors.New("all email providers exhausted or temporarily quota-depleted")
}

// ClassifyError maps transport/HTTP errors into waterfall control outcomes.
func ClassifyError(err error) SendOutcome {
	if err == nil {
		return OutcomeAccepted
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return OutcomeAmbiguousTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return OutcomeAmbiguousTimeout
	}

	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline") || strings.Contains(msg, "client.timeout") {
		return OutcomeAmbiguousTimeout
	}
	if strings.Contains(msg, "http 401") || strings.Contains(msg, "http 403") ||
		strings.Contains(msg, "http 402") || strings.Contains(msg, "http 429") ||
		strings.Contains(msg, "quota") || strings.Contains(msg, "credit") ||
		strings.Contains(msg, "rate limit") || strings.Contains(msg, "limit reached") {
		return OutcomeDefiniteTransientFailure
	}
	if strings.Contains(msg, "http 400") || strings.Contains(msg, "http 404") || strings.Contains(msg, "http 422") {
		return OutcomePermanentFailure
	}
	return OutcomeDefiniteTransientFailure
}

// IsQuotaExhausted detects provider quota/billing depletion responses.
func IsQuotaExhausted(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "http 402") ||
		strings.Contains(msg, "quota") ||
		strings.Contains(msg, "credit") ||
		strings.Contains(msg, "limit reached") ||
		strings.Contains(msg, "daily limit")
}
