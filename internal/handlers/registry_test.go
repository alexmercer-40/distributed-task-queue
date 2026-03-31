package handlers

import (
	"context"
	"encoding/json"
	"testing"
)

func TestNewRegistryHasBuiltinHandlers(t *testing.T) {
	r := NewRegistry()
	expected := []string{
		"send_email", "webhook", "web_scrape", "data_transform",
		"text_analyze", "image_process", "report_generate", "delay", "fail_test",
	}
	for _, taskType := range expected {
		if !r.IsValid(taskType) {
			t.Errorf("expected handler %q to be registered", taskType)
		}
	}
}

func TestRegistryUnknownType(t *testing.T) {
	r := NewRegistry()
	if r.IsValid("nonexistent_type") {
		t.Error("expected nonexistent type to be invalid")
	}
	_, ok := r.Get("nonexistent_type")
	if ok {
		t.Error("expected Get to return false for nonexistent type")
	}
}

func TestRegistryCustomHandler(t *testing.T) {
	r := NewRegistry()
	custom := &DelayHandler{}
	r.Register("custom_task", custom)

	if !r.IsValid("custom_task") {
		t.Error("expected custom handler to be valid after registration")
	}
	h, ok := r.Get("custom_task")
	if !ok || h == nil {
		t.Error("expected to retrieve custom handler")
	}
}

func TestRegistryListTypes(t *testing.T) {
	r := NewRegistry()
	types := r.ListTypes()
	if len(types) != 9 {
		t.Errorf("expected 9 registered types, got %d", len(types))
	}
}

func TestValidatePayload_EmailValid(t *testing.T) {
	r := NewRegistry()
	payload := json.RawMessage(`{"to":"user@test.com","subject":"Hello"}`)
	if err := r.ValidatePayload("send_email", payload); err != nil {
		t.Errorf("expected valid email payload, got error: %v", err)
	}
}

func TestValidatePayload_EmailMissingTo(t *testing.T) {
	r := NewRegistry()
	payload := json.RawMessage(`{"subject":"Hello"}`)
	if err := r.ValidatePayload("send_email", payload); err == nil {
		t.Error("expected validation error for missing 'to' field")
	}
}

func TestValidatePayload_EmailMissingSubject(t *testing.T) {
	r := NewRegistry()
	payload := json.RawMessage(`{"to":"user@test.com"}`)
	if err := r.ValidatePayload("send_email", payload); err == nil {
		t.Error("expected validation error for missing 'subject' field")
	}
}

func TestValidatePayload_WebhookValid(t *testing.T) {
	r := NewRegistry()
	payload := json.RawMessage(`{"url":"https://example.com"}`)
	if err := r.ValidatePayload("webhook", payload); err != nil {
		t.Errorf("expected valid webhook payload, got error: %v", err)
	}
}

func TestValidatePayload_WebhookMissingURL(t *testing.T) {
	r := NewRegistry()
	payload := json.RawMessage(`{}`)
	if err := r.ValidatePayload("webhook", payload); err == nil {
		t.Error("expected validation error for missing 'url' field")
	}
}

func TestValidatePayload_UnknownType(t *testing.T) {
	r := NewRegistry()
	payload := json.RawMessage(`{}`)
	if err := r.ValidatePayload("unknown_type", payload); err == nil {
		t.Error("expected error for unknown task type")
	}
}

func TestFailTestHandlerAlwaysFails(t *testing.T) {
	h := &FailTestHandler{}
	_, err := h.Handle(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Error("expected fail_test handler to return an error")
	}
}
