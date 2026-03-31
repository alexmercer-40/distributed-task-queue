package queue

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/task-queue/internal/models"
)

func testRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	client := redis.NewClient(&redis.Options{Addr: addr, DB: 14}) // DB 14 for queue tests
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis not available at %s: %v", addr, err)
	}
	t.Cleanup(func() {
		client.FlushDB(context.Background())
		client.Close()
	})
	return client
}

func testQueue(t *testing.T) *RedisQueue {
	t.Helper()
	client := testRedisClient(t)
	return &RedisQueue{client: client}
}

func makeJob(id string, priority models.JobPriority) *models.Job {
	return &models.Job{
		ID:       id,
		Type:     "test",
		Status:   models.StatusQueued,
		Priority: priority,
		Payload:  json.RawMessage(`{"test":true}`),
	}
}

func TestPushAndPop(t *testing.T) {
	q := testQueue(t)
	ctx := context.Background()

	job := makeJob("job-1", models.PriorityNormal)
	if err := q.Push(ctx, job); err != nil {
		t.Fatalf("failed to push job: %v", err)
	}

	popped, err := q.Pop(ctx, 1*time.Second)
	if err != nil {
		t.Fatalf("failed to pop job: %v", err)
	}
	if popped == nil {
		t.Fatal("expected a job, got nil")
	}
	if popped.ID != "job-1" {
		t.Errorf("expected job ID 'job-1', got %q", popped.ID)
	}
}

func TestPriorityOrdering(t *testing.T) {
	q := testQueue(t)
	ctx := context.Background()

	// Push in reverse priority order
	q.Push(ctx, makeJob("low-1", models.PriorityLow))
	q.Push(ctx, makeJob("normal-1", models.PriorityNormal))
	q.Push(ctx, makeJob("high-1", models.PriorityHigh))

	// BRPOP checks high → normal → low
	first, _ := q.Pop(ctx, 1*time.Second)
	if first == nil || first.ID != "high-1" {
		t.Errorf("expected high-1 first, got %v", first)
	}

	second, _ := q.Pop(ctx, 1*time.Second)
	if second == nil || second.ID != "normal-1" {
		t.Errorf("expected normal-1 second, got %v", second)
	}

	third, _ := q.Pop(ctx, 1*time.Second)
	if third == nil || third.ID != "low-1" {
		t.Errorf("expected low-1 third, got %v", third)
	}
}

func TestPopEmptyQueueReturnsNil(t *testing.T) {
	q := testQueue(t)
	ctx := context.Background()

	popped, err := q.Pop(ctx, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if popped != nil {
		t.Errorf("expected nil from empty queue, got %v", popped)
	}
}

func TestQueueLength(t *testing.T) {
	q := testQueue(t)
	ctx := context.Background()

	q.Push(ctx, makeJob("a", models.PriorityHigh))
	q.Push(ctx, makeJob("b", models.PriorityNormal))
	q.Push(ctx, makeJob("c", models.PriorityLow))

	length, err := q.QueueLength(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if length != 3 {
		t.Errorf("expected queue length 3, got %d", length)
	}
}

func TestMarkCompleteRemovesFromProcessingSet(t *testing.T) {
	q := testQueue(t)
	ctx := context.Background()

	q.Push(ctx, makeJob("proc-1", models.PriorityNormal))
	popped, _ := q.Pop(ctx, 1*time.Second)
	if popped == nil {
		t.Fatal("expected a job")
	}

	count, _ := q.ProcessingCount(ctx)
	if count != 1 {
		t.Errorf("expected 1 in processing set, got %d", count)
	}

	q.MarkComplete(ctx, popped.ID)

	count, _ = q.ProcessingCount(ctx)
	if count != 0 {
		t.Errorf("expected 0 after MarkComplete, got %d", count)
	}
}

func TestPushDelayedAndPromote(t *testing.T) {
	q := testQueue(t)
	ctx := context.Background()

	job := makeJob("delayed-1", models.PriorityNormal)
	if err := q.PushDelayed(ctx, job, 1*time.Second); err != nil {
		t.Fatalf("failed to push delayed job: %v", err)
	}

	// Not promoted yet
	length, _ := q.QueueLength(ctx)
	if length != 0 {
		t.Errorf("expected 0 in main queue before delay, got %d", length)
	}

	// Wait for delay to pass
	time.Sleep(1200 * time.Millisecond)

	if err := q.ProcessDelayed(ctx); err != nil {
		t.Fatalf("failed to process delayed: %v", err)
	}

	length, _ = q.QueueLength(ctx)
	if length != 1 {
		t.Errorf("expected 1 in main queue after promotion, got %d", length)
	}
}

func TestDistributedLock(t *testing.T) {
	q := testQueue(t)
	ctx := context.Background()

	acquired := q.AcquireLock(ctx, "test-lock", 5*time.Second)
	if !acquired {
		t.Error("expected to acquire lock on first attempt")
	}

	// Second acquire should fail
	acquired2 := q.AcquireLock(ctx, "test-lock", 5*time.Second)
	if acquired2 {
		t.Error("expected second acquire to fail (lock already held)")
	}

	// Release and re-acquire
	q.ReleaseLock(ctx, "test-lock")
	acquired3 := q.AcquireLock(ctx, "test-lock", 5*time.Second)
	if !acquired3 {
		t.Error("expected to acquire lock after release")
	}
}

func TestGetQueueName(t *testing.T) {
	q := &RedisQueue{}
	tests := []struct {
		priority models.JobPriority
		expected string
	}{
		{models.PriorityHigh, HighQueue},
		{models.PriorityNormal, MainQueue},
		{models.PriorityLow, LowQueue},
		{"unknown", MainQueue},
	}
	for _, tt := range tests {
		got := q.getQueueName(tt.priority)
		if got != tt.expected {
			t.Errorf("getQueueName(%q) = %q, want %q", tt.priority, got, tt.expected)
		}
	}
}
