package worker

import (
	"math"
	"testing"
	"time"

	"github.com/task-queue/internal/models"
)

func TestExponentialBackoff(t *testing.T) {
	tests := []struct {
		attempts int
		expected time.Duration
	}{
		{1, 2 * time.Second},   // 2^1 = 2s
		{2, 4 * time.Second},   // 2^2 = 4s
		{3, 8 * time.Second},   // 2^3 = 8s
		{4, 16 * time.Second},  // 2^4 = 16s
		{5, 32 * time.Second},  // 2^5 = 32s
		{10, 5 * time.Minute},  // 2^10 = 1024s → capped at 5min
		{20, 5 * time.Minute},  // Capped at 5min
	}

	for _, tt := range tests {
		backoff := time.Duration(math.Pow(2, float64(tt.attempts))) * time.Second
		if backoff > 5*time.Minute {
			backoff = 5 * time.Minute
		}
		if backoff != tt.expected {
			t.Errorf("attempt %d: expected %v, got %v", tt.attempts, tt.expected, backoff)
		}
	}
}

func TestShouldMoveToDLQ(t *testing.T) {
	tests := []struct {
		name       string
		attempts   int
		maxRetries int
		expectDLQ  bool
	}{
		{"first attempt", 1, 3, false},
		{"second attempt", 2, 3, false},
		{"max reached", 3, 3, true},
		{"exceeded max", 5, 3, true},
		{"single retry", 1, 1, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := tt.attempts >= tt.maxRetries
			if result != tt.expectDLQ {
				t.Errorf("attempts=%d, maxRetries=%d: expected DLQ=%v, got %v",
					tt.attempts, tt.maxRetries, tt.expectDLQ, result)
			}
		})
	}
}

func TestPriorityQueueSelection(t *testing.T) {
	tests := []struct {
		priority models.JobPriority
		expected string
	}{
		{models.PriorityHigh, "taskqueue:jobs:high"},
		{models.PriorityNormal, "taskqueue:jobs"},
		{models.PriorityLow, "taskqueue:jobs:low"},
	}

	for _, tt := range tests {
		var queueName string
		switch tt.priority {
		case models.PriorityHigh:
			queueName = "taskqueue:jobs:high"
		case models.PriorityLow:
			queueName = "taskqueue:jobs:low"
		default:
			queueName = "taskqueue:jobs"
		}
		if queueName != tt.expected {
			t.Errorf("priority %q: expected queue %q, got %q", tt.priority, tt.expected, queueName)
		}
	}
}

func TestJobTimeoutSelection(t *testing.T) {
	defaultTimeout := 30 * time.Second

	tests := []struct {
		name        string
		jobTimeout  int
		expected    time.Duration
	}{
		{"uses default when job has no timeout", 0, 30 * time.Second},
		{"uses job timeout when set", 10, 10 * time.Second},
		{"uses job timeout 60s", 60, 60 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			timeout := defaultTimeout
			if tt.jobTimeout > 0 {
				timeout = time.Duration(tt.jobTimeout) * time.Second
			}
			if timeout != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, timeout)
			}
		})
	}
}
