package jobmiddleware

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/task-queue/internal/handlers"
)

type mockHandler struct {
	result json.RawMessage
	err    error
	delay  time.Duration
}

func (m *mockHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	if m.delay > 0 {
		time.Sleep(m.delay)
	}
	return m.result, m.err
}

type panicHandler struct{}

func (p *panicHandler) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	panic("test panic!")
}

func TestRecoveryMiddlewareCatchesPanic(t *testing.T) {
	wrapped := Recovery(&panicHandler{})

	result, err := wrapped.Handle(context.Background(), json.RawMessage(`{}`))
	// Should NOT panic — recovery middleware catches it
	if err != nil {
		t.Errorf("expected no error after recovery, got: %v", err)
	}
	_ = result
}

func TestRecoveryMiddlewarePassesThrough(t *testing.T) {
	inner := &mockHandler{result: json.RawMessage(`"ok"`)}
	wrapped := Recovery(inner)

	result, err := wrapped.Handle(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if string(result) != `"ok"` {
		t.Errorf("expected '\"ok\"', got %s", string(result))
	}
}

func TestLoggingMiddlewarePassesThrough(t *testing.T) {
	inner := &mockHandler{result: json.RawMessage(`"logged"`)}
	wrapped := Logging(inner)

	result, err := wrapped.Handle(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if string(result) != `"logged"` {
		t.Errorf("expected '\"logged\"', got %s", string(result))
	}
}

func TestLoggingMiddlewarePropagatesError(t *testing.T) {
	inner := &mockHandler{err: fmt.Errorf("handler failed")}
	wrapped := Logging(inner)

	_, err := wrapped.Handle(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Error("expected error to be propagated")
	}
	if err.Error() != "handler failed" {
		t.Errorf("expected 'handler failed', got %q", err.Error())
	}
}

func TestMetricsMiddlewareRecordsDuration(t *testing.T) {
	// Reset collector
	collector.mu.Lock()
	collector.durations = nil
	collector.mu.Unlock()

	inner := &mockHandler{result: json.RawMessage(`"done"`), delay: 50 * time.Millisecond}
	wrapped := Metrics(inner)

	_, err := wrapped.Handle(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	avg := GetAvgDuration()
	if avg < 50*time.Millisecond {
		t.Errorf("expected avg duration >= 50ms, got %v", avg)
	}
}

func TestMetricsAvgWithMultipleJobs(t *testing.T) {
	collector.mu.Lock()
	collector.durations = nil
	collector.mu.Unlock()

	wrapped := Metrics(&mockHandler{result: json.RawMessage(`"a"`), delay: 10 * time.Millisecond})
	for i := 0; i < 5; i++ {
		wrapped.Handle(context.Background(), json.RawMessage(`{}`))
	}

	avg := GetAvgDuration()
	if avg < 10*time.Millisecond {
		t.Errorf("expected avg >= 10ms, got %v", avg)
	}

	collector.mu.Lock()
	count := len(collector.durations)
	collector.mu.Unlock()
	if count != 5 {
		t.Errorf("expected 5 recorded durations, got %d", count)
	}
}

func TestGetAvgDurationEmpty(t *testing.T) {
	collector.mu.Lock()
	collector.durations = nil
	collector.mu.Unlock()

	avg := GetAvgDuration()
	if avg != 0 {
		t.Errorf("expected 0 for empty metrics, got %v", avg)
	}
}

func TestMiddlewareChainOrder(t *testing.T) {
	inner := &mockHandler{result: json.RawMessage(`"chained"`)}

	// Chain: Recovery → Logging → Metrics → Handler
	var chain handlers.Handler = inner
	chain = Metrics(chain)
	chain = Logging(chain)
	chain = Recovery(chain)

	result, err := chain.Handle(context.Background(), json.RawMessage(`{}`))
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if string(result) != `"chained"` {
		t.Errorf("expected '\"chained\"', got %s", string(result))
	}
}
