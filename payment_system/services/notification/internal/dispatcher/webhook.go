package dispatcher

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go.uber.org/zap"
)

// RetrySchedule defines the back-off delays between webhook delivery attempts.
// Index 0 = first retry (after initial failure), etc.
var RetrySchedule = []time.Duration{
	30 * time.Second,
	2 * time.Minute,
	10 * time.Minute,
	1 * time.Hour,
	4 * time.Hour,
	24 * time.Hour,
}

// WebhookPayload is the JSON body sent to the merchant's endpoint.
type WebhookPayload struct {
	EventID    string          `json:"event_id"`
	EventType  string          `json:"event_type"`
	PaymentID  string          `json:"payment_id"`
	Status     string          `json:"status"`
	Amount     string          `json:"amount"`
	Currency   string          `json:"currency"`
	CreatedAt  time.Time       `json:"created_at"`
	Data       json.RawMessage `json:"data,omitempty"`
}

// DeliveryResult captures the outcome of a single delivery attempt.
type DeliveryResult struct {
	Success    bool
	StatusCode int
	Latency    time.Duration
	Error      string
}

// WebhookDispatcher sends signed webhook POST requests to merchant endpoints.
type WebhookDispatcher struct {
	client     *http.Client
	signingKey []byte
	logger     *zap.Logger
}

func NewWebhookDispatcher(signingKey []byte, logger *zap.Logger) *WebhookDispatcher {
	return &WebhookDispatcher{
		client: &http.Client{
			Timeout: 5 * time.Second, // hard timeout per delivery attempt
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		signingKey: signingKey,
		logger:     logger,
	}
}

// Deliver sends a single webhook attempt to the target URL.
func (d *WebhookDispatcher) Deliver(ctx context.Context, targetURL string, payload *WebhookPayload) DeliveryResult {
	start := time.Now()

	body, err := json.Marshal(payload)
	if err != nil {
		return DeliveryResult{Success: false, Error: fmt.Sprintf("marshal payload: %v", err)}
	}

	// Generate HMAC-SHA256 signature so the merchant can verify authenticity
	sig := d.sign(body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return DeliveryResult{Success: false, Error: fmt.Sprintf("create request: %v", err)}
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Payments-Signature", "sha256="+sig)
	req.Header.Set("X-Payments-Event-ID", payload.EventID)
	req.Header.Set("X-Payments-Event-Type", payload.EventType)
	req.Header.Set("User-Agent", "PaymentsWebhook/1.0")

	resp, err := d.client.Do(req)
	latency := time.Since(start)

	if err != nil {
		d.logger.Warn("webhook delivery failed",
			zap.String("url", targetURL),
			zap.String("event_id", payload.EventID),
			zap.Error(err),
		)
		return DeliveryResult{Success: false, Latency: latency, Error: err.Error()}
	}
	defer resp.Body.Close()

	// Accept any 2xx as success; non-2xx triggers a retry
	success := resp.StatusCode >= 200 && resp.StatusCode < 300

	if !success {
		d.logger.Warn("webhook delivery rejected by merchant",
			zap.String("url", targetURL),
			zap.String("event_id", payload.EventID),
			zap.Int("status_code", resp.StatusCode),
		)
	}

	return DeliveryResult{
		Success:    success,
		StatusCode: resp.StatusCode,
		Latency:    latency,
	}
}

// sign produces a hex-encoded HMAC-SHA256 of the payload body.
// Merchants verify this using their shared signing key.
func (d *WebhookDispatcher) sign(body []byte) string {
	mac := hmac.New(sha256.New, d.signingKey)
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}
