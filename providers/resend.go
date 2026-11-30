package providers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// ResendProvider sends transactional emails through Resend's REST API with Idempotency-Key.
type ResendProvider struct {
	apiKey    string
	fromEmail string
	fromName  string
	baseURL   string
	client    *http.Client
}

// NewResendProvider constructs a Resend email provider.
func NewResendProvider(apiKey, fromEmail, fromName, baseURL string, client *http.Client) *ResendProvider {
	if baseURL == "" {
		baseURL = "https://api.resend.com"
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &ResendProvider{
		apiKey:    apiKey,
		fromEmail: fromEmail,
		fromName:  fromName,
		baseURL:   baseURL,
		client:    client,
	}
}

func (r *ResendProvider) Name() string {
	return "resend"
}

func (r *ResendProvider) Send(ctx context.Context, outboxID, to, subject, htmlBody string) (string, error) {
	from := r.fromEmail
	if r.fromName != "" {
		from = fmt.Sprintf("%s <%s>", r.fromName, r.fromEmail)
	}

	payload := map[string]any{
		"from":    from,
		"to":      []string{to},
		"subject": subject,
		"html":    htmlBody,
	}

	status, body, err := doJSONRequest(
		ctx,
		r.client,
		http.MethodPost,
		r.baseURL+"/emails",
		payload,
		map[string]string{
			"Authorization":   "Bearer " + r.apiKey,
			"Idempotency-Key": outboxID,
		},
		nil,
	)
	if err != nil {
		return "", err
	}
	if status < 200 || status >= 300 {
		return "", formatHTTPError("resend", status, body)
	}

	var parsed struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.ID == "" {
		return "", errMissingProviderReceipt
	}
	return parsed.ID, nil
}
