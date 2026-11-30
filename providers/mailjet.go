package providers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// MailjetProvider sends transactional emails through Mailjet v3.1 Send API.
type MailjetProvider struct {
	apiKey      string
	secretKey   string
	senderEmail string
	senderName  string
	baseURL     string
	client      *http.Client
}

// NewMailjetProvider constructs a Mailjet email provider.
func NewMailjetProvider(apiKey, secretKey, senderEmail, senderName, baseURL string, client *http.Client) *MailjetProvider {
	if baseURL == "" {
		baseURL = "https://api.mailjet.com/v3.1"
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &MailjetProvider{
		apiKey:      apiKey,
		secretKey:   secretKey,
		senderEmail: senderEmail,
		senderName:  senderName,
		baseURL:     baseURL,
		client:      client,
	}
}

func (m *MailjetProvider) Name() string {
	return "mailjet"
}

func (m *MailjetProvider) Send(ctx context.Context, outboxID, to, subject, htmlBody string) (string, error) {
	payload := map[string]any{
		"Messages": []map[string]any{
			{
				"From": map[string]string{
					"Email": m.senderEmail,
					"Name":  m.senderName,
				},
				"To": []map[string]string{
					{"Email": to},
				},
				"Subject":  subject,
				"HTMLPart": htmlBody,
				"CustomID": outboxID,
			},
		},
	}

	status, body, err := doJSONRequest(
		ctx,
		m.client,
		http.MethodPost,
		m.baseURL+"/send",
		payload,
		nil,
		func(req *http.Request) {
			req.SetBasicAuth(m.apiKey, m.secretKey)
		},
	)
	if err != nil {
		return "", err
	}
	if status < 200 || status >= 300 {
		return "", formatHTTPError("mailjet", status, body)
	}

	var parsed struct {
		Messages []struct {
			Status string `json:"Status"`
			To     []struct {
				MessageID int64 `json:"MessageID"`
			} `json:"To"`
		} `json:"Messages"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil || len(parsed.Messages) != 1 {
		return "", errMissingProviderReceipt
	}
	message := parsed.Messages[0]
	if message.Status == "error" {
		return "", &HTTPError{Provider: "mailjet", StatusCode: http.StatusUnprocessableEntity}
	}
	if message.Status != "success" || len(message.To) != 1 || message.To[0].MessageID <= 0 {
		return "", errMissingProviderReceipt
	}
	return fmt.Sprintf("%d", message.To[0].MessageID), nil
}
