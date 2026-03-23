package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/task-queue/internal/models"
)

const (
	MainQueue     = "taskqueue:jobs"
	HighQueue     = "taskqueue:jobs:high"
	LowQueue      = "taskqueue:jobs:low"
	DelayedQueue  = "taskqueue:jobs:delayed"
	ProcessingSet = "taskqueue:processing"
	CronLockKey   = "taskqueue:cron-lock"
)

// promoteDelayedScript atomically moves due jobs from the delayed sorted set
// to the main queue. Prevents double-promotion when multiple instances run.
var promoteDelayedScript = redis.NewScript(`
local delayed_key = KEYS[1]
local queue_key   = KEYS[2]
local now         = tonumber(ARGV[1])
local batch       = tonumber(ARGV[2])

local jobs = redis.call('ZRANGEBYSCORE', delayed_key, '-inf', now, 'LIMIT', 0, batch)
local count = 0
for _, job in ipairs(jobs) do
    redis.call('ZREM', delayed_key, job)
    redis.call('LPUSH', queue_key, job)
    count = count + 1
end
return count
`)

// RedisQueue handles job queue operations using Redis
type RedisQueue struct {
	client *redis.Client
}

// NewRedisQueue creates a new Redis queue client
func NewRedisQueue(addr, password string, db int) (*RedisQueue, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}

	log.Println("✅ Connected to Redis")
	return &RedisQueue{client: client}, nil
}

// Push adds a job to the queue
func (q *RedisQueue) Push(ctx context.Context, job *models.Job) error {
	data, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("failed to marshal job: %w", err)
	}

	// Select queue based on priority
	queueName := q.getQueueName(job.Priority)

	// Use LPUSH for FIFO (workers use BRPOP from right)
	if err := q.client.LPush(ctx, queueName, data).Err(); err != nil {
		return fmt.Errorf("failed to push job to queue: %w", err)
	}

	log.Printf("Job %s pushed to queue %s", job.ID, queueName)
	return nil
}

// Pop removes and returns a job from the queue (blocking)
func (q *RedisQueue) Pop(ctx context.Context, timeout time.Duration) (*models.Job, error) {
	// BRPOP from multiple queues with priority (high first, then normal, then low)
	result, err := q.client.BRPop(ctx, timeout, HighQueue, MainQueue, LowQueue).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil // No job available
		}
		return nil, fmt.Errorf("failed to pop job from queue: %w", err)
	}

	// result[0] is queue name, result[1] is the value
	var job models.Job
	if err := json.Unmarshal([]byte(result[1]), &job); err != nil {
		return nil, fmt.Errorf("failed to unmarshal job: %w", err)
	}

	// Add to processing set
	q.client.SAdd(ctx, ProcessingSet, job.ID)

	return &job, nil
}

// PushDelayed adds a job to be processed after a delay
func (q *RedisQueue) PushDelayed(ctx context.Context, job *models.Job, delay time.Duration) error {
	data, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("failed to marshal job: %w", err)
	}

	// Use sorted set with score = timestamp when job should be processed
	score := float64(time.Now().Add(delay).Unix())

	if err := q.client.ZAdd(ctx, DelayedQueue, redis.Z{
		Score:  score,
		Member: data,
	}).Err(); err != nil {
		return fmt.Errorf("failed to add delayed job: %w", err)
	}

	log.Printf("Job %s scheduled for processing in %v", job.ID, delay)
	return nil
}

// ProcessDelayed atomically moves due delayed jobs to the main queue.
// Uses a Lua script so multiple instances won't double-promote the same job.
func (q *RedisQueue) ProcessDelayed(ctx context.Context) error {
	now := float64(time.Now().Unix())

	count, err := promoteDelayedScript.Run(ctx, q.client,
		[]string{DelayedQueue, MainQueue},
		now, 50,
	).Int()

	if err != nil && err != redis.Nil {
		return fmt.Errorf("failed to process delayed jobs: %w", err)
	}

	if count > 0 {
		log.Printf("Promoted %d delayed jobs to main queue", count)
	}
	return nil
}

// AcquireLock attempts to acquire a distributed lock via SETNX.
// Returns true if the lock was acquired. The lock auto-expires after ttl.
func (q *RedisQueue) AcquireLock(ctx context.Context, key string, ttl time.Duration) bool {
	ok, err := q.client.SetNX(ctx, key, time.Now().Unix(), ttl).Result()
	if err != nil {
		log.Printf("Failed to acquire lock %s: %v", key, err)
		return false
	}
	return ok
}

// ReleaseLock removes a distributed lock.
func (q *RedisQueue) ReleaseLock(ctx context.Context, key string) {
	q.client.Del(ctx, key)
}

// Publish sends a message to a Redis Pub/Sub channel.
func (q *RedisQueue) Publish(ctx context.Context, channel string, message interface{}) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}
	return q.client.Publish(ctx, channel, data).Err()
}

// Subscribe returns a Redis Pub/Sub subscription for the given channel.
func (q *RedisQueue) Subscribe(ctx context.Context, channel string) *redis.PubSub {
	return q.client.Subscribe(ctx, channel)
}

// MarkComplete removes a job from the processing set
func (q *RedisQueue) MarkComplete(ctx context.Context, jobID string) error {
	return q.client.SRem(ctx, ProcessingSet, jobID).Err()
}

// QueueLength returns the number of jobs in all queues
func (q *RedisQueue) QueueLength(ctx context.Context) (int64, error) {
	high, _ := q.client.LLen(ctx, HighQueue).Result()
	normal, _ := q.client.LLen(ctx, MainQueue).Result()
	low, _ := q.client.LLen(ctx, LowQueue).Result()
	return high + normal + low, nil
}

// ProcessingCount returns the number of jobs currently being processed
func (q *RedisQueue) ProcessingCount(ctx context.Context) (int64, error) {
	return q.client.SCard(ctx, ProcessingSet).Result()
}

// SetHeartbeat sets a heartbeat key with TTL for worker liveness
func (q *RedisQueue) SetHeartbeat(ctx context.Context, key string, ttl time.Duration) {
	q.client.Set(ctx, key, time.Now().Unix(), ttl)
}

// DeleteKey removes a key from Redis
func (q *RedisQueue) DeleteKey(ctx context.Context, key string) {
	q.client.Del(ctx, key)
}

// Client returns the underlying redis client for advanced operations
func (q *RedisQueue) Client() *redis.Client {
	return q.client
}

// Close closes the Redis connection
func (q *RedisQueue) Close() error {
	return q.client.Close()
}

func (q *RedisQueue) getQueueName(priority models.JobPriority) string {
	switch priority {
	case models.PriorityHigh:
		return HighQueue
	case models.PriorityLow:
		return LowQueue
	default:
		return MainQueue
	}
}
