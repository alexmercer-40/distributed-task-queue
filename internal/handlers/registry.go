package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
)

// Handler interface that all task handlers must implement
type Handler interface {
	Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)
}

// Registry manages all registered task handlers
type Registry struct {
	handlers map[string]Handler
	mu       sync.RWMutex
}

// NewRegistry creates a new handler registry with default handlers
func NewRegistry() *Registry {
	r := &Registry{
		handlers: make(map[string]Handler),
	}

	r.Register("send_email", &EmailHandler{})
	r.Register("webhook", &WebhookHandler{})
	r.Register("web_scrape", &WebScrapeHandler{})
	r.Register("data_transform", &DataTransformHandler{})
	r.Register("text_analyze", &TextAnalyzeHandler{})
	r.Register("image_process", &ImageProcessHandler{})
	r.Register("report_generate", &ReportGenerateHandler{})
	r.Register("delay", &DelayHandler{})
	r.Register("fail_test", &FailTestHandler{})

	return r
}

// Register adds a new handler for a task type
func (r *Registry) Register(taskType string, handler Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[taskType] = handler
}

// Get returns the handler for a task type
func (r *Registry) Get(taskType string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.handlers[taskType]
	return h, ok
}

// IsValid checks if a task type has a registered handler
func (r *Registry) IsValid(taskType string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.handlers[taskType]
	return ok
}

// ListTypes returns all registered task types
func (r *Registry) ListTypes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	types := make([]string, 0, len(r.handlers))
	for t := range r.handlers {
		types = append(types, t)
	}
	return types
}

// ValidatePayload validates the payload for a task type
func (r *Registry) ValidatePayload(taskType string, payload json.RawMessage) error {
	handler, ok := r.Get(taskType)
	if !ok {
		return fmt.Errorf("unknown task type: %s", taskType)
	}

	// If handler implements Validator interface, validate payload
	if v, ok := handler.(Validator); ok {
		return v.Validate(payload)
	}

	return nil
}

// Validator interface for handlers that want to validate payloads
type Validator interface {
	Validate(payload json.RawMessage) error
}
