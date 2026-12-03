package providers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

var errMissingProviderReceipt = errors.New("provider response does not confirm acceptance")

// EmailProvider defines a transactional email transport backend.
type EmailProvider interface {
	Name() string
	Send(ctx context.Context, outboxID, to, subject, htmlBody string) (providerMsgID string, err error)
}

func doJSONRequest(
	ctx context.Context,
	client *http.Client,
	method, url string,
	payload any,
	headers map[string]string,
	applyAuth func(*http.Request),
) (int, []byte, error) {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, fmt.Errorf("marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return 0, nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if applyAuth != nil {
		applyAuth(req)
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read response: %w", err)
	}
	return resp.StatusCode, respBody, nil
}

type HTTPError struct {
	Provider       string
	StatusCode     int
	QuotaExhausted bool
	Message        string
}

func (e *HTTPError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("%s API returned HTTP %d: %s", e.Provider, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("%s API returned HTTP %d", e.Provider, e.StatusCode)
}

func formatHTTPError(providerName string, statusCode int, body []byte) error {
	raw := strings.Join(strings.Fields(strings.TrimSpace(string(body))), " ")
	if len(raw) > 240 {
		raw = raw[:240]
	}
	message := strings.ToLower(raw)
	exhausted := statusCode == http.StatusPaymentRequired ||
		(statusCode == http.StatusForbidden || statusCode == http.StatusTooManyRequests) &&
			(strings.Contains(message, "quota") || strings.Contains(message, "daily limit"))
	return &HTTPError{Provider: providerName, StatusCode: statusCode, QuotaExhausted: exhausted, Message: raw}
}
