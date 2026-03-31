package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type EmailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

type EmailResult struct {
	MessageID string `json:"message_id"`
	SentTo    string `json:"sent_to"`
	Subject   string `json:"subject"`
	FilePath  string `json:"file_path"`
	SizeBytes int    `json:"size_bytes"`
	SentAt    string `json:"sent_at"`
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

	log.Printf("Email: composing to=%s subject=%q", p.To, p.Subject)

	select {
	case <-time.After(200 * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	now := time.Now()
	msgID := fmt.Sprintf("msg_%d", now.UnixNano())

	emailContent := fmt.Sprintf(`From: taskqueue@demo.local
To: %s
Subject: %s
Date: %s
Message-ID: <%s@taskqueue.local>
MIME-Version: 1.0
Content-Type: text/plain; charset=utf-8

%s
`, p.To, p.Subject, now.Format(time.RFC1123Z), msgID, p.Body)

	outDir := filepath.Join("output", "emails")
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create email output dir: %w", err)
	}

	safeAddr := strings.ReplaceAll(p.To, "@", "_at_")
	filename := fmt.Sprintf("%s_%s_%s.eml", safeAddr, now.Format("20060102_150405"), msgID)
	filePath := filepath.Join(outDir, filename)

	if err := os.WriteFile(filePath, []byte(emailContent), 0644); err != nil {
		return nil, fmt.Errorf("failed to write email file: %w", err)
	}

	result := EmailResult{
		MessageID: msgID,
		SentTo:    p.To,
		Subject:   p.Subject,
		FilePath:  filePath,
		SizeBytes: len(emailContent),
		SentAt:    now.Format(time.RFC3339),
	}

	log.Printf("Email: sent to %s, written to %s (%d bytes)", p.To, filePath, len(emailContent))
	return json.Marshal(result)
}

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
