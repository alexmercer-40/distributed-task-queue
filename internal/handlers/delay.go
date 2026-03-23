package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"
)

type DelayPayload struct {
	Seconds int    `json:"seconds"`
	Message string `json:"message,omitempty"`
}

type DelayResult struct {
	Message   string    `json:"message"`
	Duration  string    `json:"duration"`
	Completed time.Time `json:"completed"`
}

type DelayHandler struct{}

func (h *DelayHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var p DelayPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return nil, fmt.Errorf("invalid delay payload: %w", err)
	}

	if p.Seconds == 0 {
		p.Seconds = 5
	}
	if p.Seconds > 60 {
		p.Seconds = 60
	}
	if p.Message == "" {
		p.Message = "Delay task completed"
	}

	log.Printf("Delay task: sleeping for %d seconds...", p.Seconds)

	select {
	case <-time.After(time.Duration(p.Seconds) * time.Second):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	result := DelayResult{
		Message:   p.Message,
		Duration:  fmt.Sprintf("%ds", p.Seconds),
		Completed: time.Now(),
	}

	log.Printf("Delay task completed after %d seconds", p.Seconds)
	return json.Marshal(result)
}

type FailTestPayload struct {
	FailCount int    `json:"fail_count"`
	Message   string `json:"message,omitempty"`
}

type FailTestHandler struct{}

func (h *FailTestHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	log.Printf("Fail test handler: intentionally failing")
	return nil, fmt.Errorf("intentional failure for testing retry logic")
}
