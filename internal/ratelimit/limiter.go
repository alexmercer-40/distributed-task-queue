package ratelimit

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

// Token bucket rate limiter backed by Redis for distributed consistency.
// Uses a Lua script for atomic token refill + consume in a single round-trip.
var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local max_tokens = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    tokens = max_tokens
    last_refill = now
end

local elapsed = now - last_refill
local new_tokens = elapsed * refill_rate
tokens = math.min(max_tokens, tokens + new_tokens)

if tokens >= 1 then
    tokens = tokens - 1
    redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
    redis.call('EXPIRE', key, 300)
    return 1
else
    redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
    redis.call('EXPIRE', key, 300)
    return 0
end
`)

const configKey = "taskqueue:ratelimit:configs"

type RateLimitConfig struct {
	MaxTokens  int     `json:"max_tokens"`
	RefillRate float64 `json:"refill_rate"`
}

type Limiter struct {
	client *redis.Client
}

func NewLimiter(client *redis.Client) *Limiter {
	return &Limiter{client: client}
}

// SetLimit stores the rate limit config in Redis so all instances share it.
func (l *Limiter) SetLimit(taskType string, maxPerSecond int) {
	ctx := context.Background()
	cfg := RateLimitConfig{
		MaxTokens:  maxPerSecond * 2,
		RefillRate: float64(maxPerSecond),
	}
	data, _ := json.Marshal(cfg)
	l.client.HSet(ctx, configKey, taskType, data)
	log.Printf("Rate limit set: %s = %d/sec (stored in Redis)", taskType, maxPerSecond)
}

// Allow checks whether a job of the given type is allowed under the rate limit.
// Config is read from Redis so all instances see the same limits.
func (l *Limiter) Allow(ctx context.Context, taskType string) (bool, error) {
	data, err := l.client.HGet(ctx, configKey, taskType).Bytes()
	if err == redis.Nil {
		return true, nil
	}
	if err != nil {
		return true, fmt.Errorf("rate limit config read failed: %w", err)
	}

	var cfg RateLimitConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return true, fmt.Errorf("rate limit config parse failed: %w", err)
	}

	key := fmt.Sprintf("taskqueue:ratelimit:%s", taskType)
	now := float64(time.Now().UnixMilli()) / 1000.0

	result, err := tokenBucketScript.Run(ctx, l.client, []string{key}, cfg.MaxTokens, cfg.RefillRate, now).Int()
	if err != nil {
		return true, fmt.Errorf("rate limit check failed: %w", err)
	}

	return result == 1, nil
}

// GetConfigs returns all configured rate limits (reads from Redis).
func (l *Limiter) GetConfigs() map[string]int {
	ctx := context.Background()
	all, err := l.client.HGetAll(ctx, configKey).Result()
	if err != nil {
		return nil
	}
	out := make(map[string]int, len(all))
	for k, v := range all {
		var cfg RateLimitConfig
		if json.Unmarshal([]byte(v), &cfg) == nil {
			out[k] = int(cfg.RefillRate)
		}
	}
	return out
}
