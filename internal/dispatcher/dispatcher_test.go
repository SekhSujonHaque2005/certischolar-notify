package dispatcher

import (
	"context"
	"net/http"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/certischolar/certischolar-notifications/internal/config"
	"github.com/certischolar/certischolar-notifications/providers"
	"github.com/redis/go-redis/v9"
)

type stubProvider struct {
	name string
	fn   func(ctx context.Context, outboxID, to, subject, htmlBody string) (string, error)
}

func (s *stubProvider) Name() string { return s.name }
func (s *stubProvider) Send(ctx context.Context, outboxID, to, subject, htmlBody string) (string, error) {
	return s.fn(ctx, outboxID, to, subject, htmlBody)
}

func TestWaterfallFallbackAndQuotaShortCircuit(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	cfg := &config.Config{KeyPrefix: "certischolar:notify"}

	brevoCalls := 0
	mailjetCalls := 0

	d := New([]providers.EmailProvider{
		&stubProvider{
			name: "brevo",
			fn: func(ctx context.Context, id, to, sub, body string) (string, error) {
				brevoCalls++
				return "", &providers.HTTPError{Provider: "brevo", StatusCode: http.StatusPaymentRequired, QuotaExhausted: true}
			},
		},
		&stubProvider{
			name: "mailjet",
			fn: func(ctx context.Context, id, to, sub, body string) (string, error) {
				mailjetCalls++
				return "mj-ok-1", nil
			},
		},
	}, rdb, cfg, nil)

	// First send: Brevo hits quota 402 -> marks exhausted in Redis -> Mailjet delivers.
	outcome, prov, msgID, err := d.Dispatch(context.Background(), "job-1", "a@lpu.in", "Sub", "<p>Hi</p>")
	if err != nil || outcome != OutcomeAccepted || prov != "mailjet" || msgID != "mj-ok-1" {
		t.Fatalf("unexpected first dispatch: outcome=%v prov=%s id=%s err=%v", outcome, prov, msgID, err)
	}
	if brevoCalls != 1 || mailjetCalls != 1 {
		t.Fatalf("expected brevo=1 mailjet=1, got brevo=%d mailjet=%d", brevoCalls, mailjetCalls)
	}

	// Second send: Brevo short-circuited in Redis without network call -> Mailjet immediately delivers.
	outcome, prov, _, err = d.Dispatch(context.Background(), "job-2", "b@lpu.in", "Sub", "<p>Hi</p>")
	if err != nil || outcome != OutcomeAccepted || prov != "mailjet" {
		t.Fatalf("unexpected second dispatch: outcome=%v prov=%s err=%v", outcome, prov, err)
	}
	if brevoCalls != 1 || mailjetCalls != 2 {
		t.Fatalf("expected brevo still 1 (short-circuited), mailjet=2; got brevo=%d mailjet=%d", brevoCalls, mailjetCalls)
	}
}

func TestAmbiguousTimeoutHaltsWaterfall(t *testing.T) {
	cfg := &config.Config{KeyPrefix: "certischolar:notify"}
	fallbackCalled := false

	d := New([]providers.EmailProvider{
		&stubProvider{
			name: "brevo",
			fn: func(ctx context.Context, id, to, sub, body string) (string, error) {
				return "", context.DeadlineExceeded
			},
		},
		&stubProvider{
			name: "mailjet",
			fn: func(ctx context.Context, id, to, sub, body string) (string, error) {
				fallbackCalled = true
				return "mj-should-not-run", nil
			},
		},
	}, nil, cfg, nil)

	outcome, prov, _, err := d.Dispatch(context.Background(), "job-timeout", "a@lpu.in", "Sub", "<p>Hi</p>")
	if err == nil || outcome != OutcomeAmbiguousTimeout || prov != "brevo" {
		t.Fatalf("expected OutcomeAmbiguousTimeout from brevo, got outcome=%v prov=%s err=%v", outcome, prov, err)
	}
	if fallbackCalled {
		t.Fatal("fallback provider must NOT be called on ambiguous timeout")
	}
}

func TestDefiniteHTTPRejectionFallsBackToNextProvider(t *testing.T) {
	cfg := &config.Config{KeyPrefix: "certischolar:notify"}
	d := New([]providers.EmailProvider{
		&stubProvider{
			name: "brevo",
			fn: func(ctx context.Context, id, to, sub, body string) (string, error) {
				return "", &providers.HTTPError{Provider: "brevo", StatusCode: http.StatusBadRequest, Message: "unverified sender"}
			},
		},
		&stubProvider{
			name: "mailjet",
			fn: func(ctx context.Context, id, to, sub, body string) (string, error) {
				return "mj-fallback-1", nil
			},
		},
	}, nil, cfg, nil)

	outcome, prov, msgID, err := d.Dispatch(context.Background(), "job-400", "a@lpu.in", "Sub", "<p>Hi</p>")
	if err != nil || outcome != OutcomeAccepted || prov != "mailjet" || msgID != "mj-fallback-1" {
		t.Fatalf("expected fallback acceptance via mailjet, got outcome=%v prov=%s id=%s err=%v", outcome, prov, msgID, err)
	}
}
