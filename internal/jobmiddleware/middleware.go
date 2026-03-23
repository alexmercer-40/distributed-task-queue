package jobmiddleware

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/task-queue/internal/handlers"
)

type handlerFunc struct {
	fn func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)
}

func (h *handlerFunc) Handle(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	return h.fn(ctx, payload)
}

func Logging(next handlers.Handler) handlers.Handler {
	return &handlerFunc{
		fn: func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
			start := time.Now()
			log.Printf("[middleware:logging] job started")

			result, err := next.Handle(ctx, payload)

			duration := time.Since(start)
			if err != nil {
				log.Printf("[middleware:logging] job failed after %v: %v", duration, err)
			} else {
				log.Printf("[middleware:logging] job completed in %v", duration)
			}
			return result, err
		},
	}
}

func Recovery(next handlers.Handler) handlers.Handler {
	return &handlerFunc{
		fn: func(ctx context.Context, payload json.RawMessage) (result json.RawMessage, err error) {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[middleware:recovery] panic recovered: %v", r)
					err = json.Unmarshal([]byte(`"panic recovered"`), &result)
					if err != nil {
						result = nil
					}
					err = nil
				}
			}()
			return next.Handle(ctx, payload)
		},
	}
}

type metricsCollector struct {
	mu        sync.Mutex
	durations []time.Duration
}

var collector = &metricsCollector{}

func Metrics(next handlers.Handler) handlers.Handler {
	return &handlerFunc{
		fn: func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
			start := time.Now()
			result, err := next.Handle(ctx, payload)

			collector.mu.Lock()
			collector.durations = append(collector.durations, time.Since(start))
			collector.mu.Unlock()

			return result, err
		},
	}
}

func GetAvgDuration() time.Duration {
	collector.mu.Lock()
	defer collector.mu.Unlock()

	if len(collector.durations) == 0 {
		return 0
	}
	var total time.Duration
	for _, d := range collector.durations {
		total += d
	}
	return total / time.Duration(len(collector.durations))
}
