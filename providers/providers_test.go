package providers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAllEmailProviders(t *testing.T) {
	ctx := context.Background()

	brevoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/smtp/email" || r.Header.Get("api-key") != "brevo-key" {
			t.Fatalf("unexpected brevo request: %s %s", r.Method, r.URL.Path)
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["subject"] != "Welcome" {
			t.Fatalf("unexpected subject: %v", body["subject"])
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"messageId":"<brevo-123@certischolar.company>"}`))
	}))
	defer brevoSrv.Close()

	brevo := NewBrevoProvider("brevo-key", "noreply@certischolar.company", "CertiScholar", brevoSrv.URL, brevoSrv.Client())
	msgID, err := brevo.Send(ctx, "outbox-1", "student@lpu.in", "Welcome", "<p>Hi</p>")
	if err != nil || msgID != "<brevo-123@certischolar.company>" {
		t.Fatalf("brevo send failed: id=%q err=%v", msgID, err)
	}

	mailjetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "mj-key" || pass != "mj-secret" || r.URL.Path != "/send" {
			t.Fatalf("unexpected mailjet auth/path: ok=%v path=%s", ok, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Messages":[{"Status":"success","To":[{"MessageID":987654}]}]}`))
	}))
	defer mailjetSrv.Close()

	mj := NewMailjetProvider("mj-key", "mj-secret", "noreply@certischolar.company", "CertiScholar", mailjetSrv.URL, mailjetSrv.Client())
	msgID, err = mj.Send(ctx, "outbox-2", "student@lpu.in", "Alert", "<p>Hi</p>")
	if err != nil || msgID != "987654" {
		t.Fatalf("mailjet send failed: id=%q err=%v", msgID, err)
	}

	resendSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/emails" || r.Header.Get("Authorization") != "Bearer rs-key" || r.Header.Get("Idempotency-Key") != "outbox-3" {
			t.Fatalf("unexpected resend headers: auth=%s idem=%s", r.Header.Get("Authorization"), r.Header.Get("Idempotency-Key"))
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"re_abc123"}`))
	}))
	defer resendSrv.Close()

	rs := NewResendProvider("rs-key", "noreply@certischolar.company", "CertiScholar", resendSrv.URL, resendSrv.Client())
	msgID, err = rs.Send(ctx, "outbox-3", "student@lpu.in", "Passport", "<p>Hi</p>")
	if err != nil || msgID != "re_abc123" {
		t.Fatalf("resend send failed: id=%q err=%v", msgID, err)
	}
}

func TestProviderSuccessWithoutReceiptIsUncertain(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()

	for _, provider := range []EmailProvider{
		NewBrevoProvider("test", "sender@example.test", "", server.URL, server.Client()),
		NewMailjetProvider("test", "secret", "sender@example.test", "", server.URL, server.Client()),
		NewResendProvider("test", "sender@example.test", "", server.URL, server.Client()),
	} {
		id, err := provider.Send(context.Background(), "test-outbox", "student@example.test", "Hello", "<p>Hello</p>")
		if id != "" || !errors.Is(err, errMissingProviderReceipt) {
			t.Errorf("%s returned receipt %q and error %v", provider.Name(), id, err)
		}
	}
}
