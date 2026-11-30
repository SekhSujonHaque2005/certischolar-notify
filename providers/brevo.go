package providers

import (
	"context"
	"encoding/json"
	"net/http"
)

// BrevoProvider sends transactional emails through Brevo v3 SMTP API.
type BrevoProvider struct {
	apiKey      string
	senderEmail string
	senderName  string
	baseURL     string
	client      *http.Client
}

// NewBrevoProvider constructs a Brevo email provider.
func NewBrevoProvider(apiKey, senderEmail, senderName, baseURL string, client *http.Client) *BrevoProvider {
	if baseURL == "" {
		baseURL = "https://api.brevo.com/v3"
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &BrevoProvider{
		apiKey:      apiKey,
		senderEmail: senderEmail,
		senderName:  senderName,
		baseURL:     baseURL,
		client:      client,
	}
}

func (b *BrevoProvider) Name() string {
	return "brevo"
}

func (b *BrevoProvider) Send(ctx context.Context, outboxID, to, subject, htmlBody string) (string, error) {
	payload := map[string]any{
		"sender": map[string]string{
			"name":  b.senderName,
			"email": b.senderEmail,
		},
		"to": []map[string]string{
			{"email": to},
		},
		"subject":     subject,
		"htmlContent": htmlBody,
		"headers": map[string]string{
			"X-CertiScholar-Outbox-ID": outboxID,
		},
	}

	status, body, err := doJSONRequest(
		ctx,
		b.client,
		http.MethodPost,
		b.baseURL+"/smtp/email",
		payload,
		map[string]string{"api-key": b.apiKey},
		nil,
	)
	if err != nil {
		return "", err
	}
	if status < 200 || status >= 300 {
		return "", formatHTTPError("brevo", status, body)
	}

	var parsed struct {
		MessageID string `json:"messageId"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil || parsed.MessageID == "" {
		return "", errMissingProviderReceipt
	}
	return parsed.MessageID, nil
}
