package ratelimit

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func redisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	client := redis.NewClient(&redis.Options{Addr: addr, DB: 15}) // DB 15 for tests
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

func TestSetAndGetLimit(t *testing.T) {
	client := redisClient(t)
	limiter := NewLimiter(client)

	limiter.SetLimit("test_task", 10)

	configs := limiter.GetConfigs()
	rate, ok := configs["test_task"]
	if !ok {
		t.Fatal("expected test_task config to exist")
	}
	if rate != 10 {
		t.Errorf("expected rate 10, got %d", rate)
	}
}

func TestAllowWithNoConfig(t *testing.T) {
	client := redisClient(t)
	limiter := NewLimiter(client)

	allowed, err := limiter.Allow(context.Background(), "unconfigured_task")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !allowed {
		t.Error("expected unconfigured task type to be allowed")
	}
}

func TestAllowConsumesTokens(t *testing.T) {
	client := redisClient(t)
	limiter := NewLimiter(client)

	limiter.SetLimit("limited_task", 2) // 2/sec → bucket max = 4

	ctx := context.Background()
	for i := 0; i < 4; i++ {
		allowed, err := limiter.Allow(ctx, "limited_task")
		if err != nil {
			t.Fatalf("unexpected error on attempt %d: %v", i, err)
		}
		if !allowed {
			t.Fatalf("expected request %d to be allowed (bucket max = 4)", i)
		}
	}

	// 5th request should be denied (bucket exhausted)
	allowed, err := limiter.Allow(ctx, "limited_task")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if allowed {
		t.Error("expected 5th request to be rate limited")
	}
}

func TestAllowRefillsOverTime(t *testing.T) {
	client := redisClient(t)
	limiter := NewLimiter(client)

	limiter.SetLimit("refill_task", 2) // 2/sec

	ctx := context.Background()
	// Exhaust all tokens
	for i := 0; i < 4; i++ {
		limiter.Allow(ctx, "refill_task")
	}

	// Should be denied
	allowed, _ := limiter.Allow(ctx, "refill_task")
	if allowed {
		t.Error("expected to be rate limited after exhausting tokens")
	}

	// Wait for refill
	time.Sleep(1100 * time.Millisecond)

	// Should be allowed again after refill
	allowed, err := limiter.Allow(ctx, "refill_task")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !allowed {
		t.Error("expected to be allowed after token refill")
	}
}

func TestMultipleTaskTypesIndependent(t *testing.T) {
	client := redisClient(t)
	limiter := NewLimiter(client)

	limiter.SetLimit("type_a", 1) // 1/sec → bucket max = 2
	limiter.SetLimit("type_b", 1) // 1/sec → bucket max = 2

	ctx := context.Background()
	// Exhaust type_a
	limiter.Allow(ctx, "type_a")
	limiter.Allow(ctx, "type_a")

	// type_b should still work
	allowed, _ := limiter.Allow(ctx, "type_b")
	if !allowed {
		t.Error("expected type_b to be allowed independently of type_a")
	}
}
