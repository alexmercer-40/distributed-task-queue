package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"
)

type WebhookPayload struct {
	URL     string            `json:"url"`
	Method  string            `json:"method,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Body    json.RawMessage   `json:"body,omitempty"`
	Timeout int               `json:"timeout,omitempty"`
}

type WebhookResult struct {
	StatusCode   int             `json:"status_code"`
	ResponseBody json.RawMessage `json:"response_body,omitempty"`
	Duration     string          `json:"duration"`
}

type WebhookHandler struct{}

func (h *WebhookHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p WebhookPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid webhook payload: %w", err)
	}

	if p.Method == "" {
		p.Method = "POST"
	}
	if p.Timeout == 0 {
		p.Timeout = 30
	}
	if p.URL == "" {
		return nil, fmt.Errorf("webhook 'url' field is required")
	}

	log.Printf("Calling webhook: %s %s", p.Method, p.URL)

	client := &http.Client{Timeout: time.Duration(p.Timeout) * time.Second}

	var bodyReader io.Reader
	if p.Body != nil {
		bodyReader = bytes.NewReader(p.Body)
	}

	req, err := http.NewRequestWithContext(ctx, p.Method, p.URL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	for key, value := range p.Headers {
		req.Header.Set(key, value)
	}

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("webhook request failed: %w", err)
	}
	defer resp.Body.Close()

	duration := time.Since(start)

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("webhook returned error status %d: %s", resp.StatusCode, string(respBody))
	}

	result := WebhookResult{
		StatusCode:   resp.StatusCode,
		ResponseBody: respBody,
		Duration:     duration.String(),
	}

	log.Printf("Webhook completed: %d in %s", resp.StatusCode, duration)
	return json.Marshal(result)
}

func (h *WebhookHandler) Validate(payload json.RawMessage) error {
	var p WebhookPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("invalid webhook payload: %w", err)
	}
	if p.URL == "" {
		return fmt.Errorf("webhook 'url' field is required")
	}
	return nil
}
