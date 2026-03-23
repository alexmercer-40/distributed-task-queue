package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"
)

type EmailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

type EmailResult struct {
	MessageID string    `json:"message_id"`
	SentTo    string    `json:"sent_to"`
	SentAt    time.Time `json:"sent_at"`
}

type EmailHandler struct{}

func (h *EmailHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p EmailPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid email payload: %w", err)
	}

	if p.To == "" {
		return nil, fmt.Errorf("email 'to' field is required")
	}
	if p.Subject == "" {
		return nil, fmt.Errorf("email 'subject' field is required")
	}

	log.Printf("Sending email to: %s, Subject: %s", p.To, p.Subject)

	select {
	case <-time.After(500 * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	result := EmailResult{
		MessageID: fmt.Sprintf("msg_%d", time.Now().UnixNano()),
		SentTo:    p.To,
		SentAt:    time.Now(),
	}

	log.Printf("Email sent successfully to %s (ID: %s)", p.To, result.MessageID)
	return json.Marshal(result)
}

// Validate validates the email payload
func (h *EmailHandler) Validate(payload json.RawMessage) error {
	var p EmailPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("invalid email payload: %w", err)
	}
	if p.To == "" {
		return fmt.Errorf("email 'to' field is required")
	}
	if p.Subject == "" {
		return fmt.Errorf("email 'subject' field is required")
	}
	return nil
}
