package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/task-queue/internal/handlers"
	"github.com/task-queue/internal/models"
	"github.com/task-queue/internal/queue"
	"github.com/task-queue/internal/store"
)

// RateLimiter is the interface the pool uses for rate limiting.
// Keeps the worker package decoupled from the ratelimit package.
type RateLimiter interface {
	Allow(ctx context.Context, taskType string) (bool, error)
}

// Broadcaster is the interface for pushing real-time events to clients.
type Broadcaster interface {
	Broadcast(data interface{})
}

type Pool struct {
	queue          *queue.RedisQueue
	store          *store.PostgresStore
	registry       *handlers.Registry
	numWorkers     int
	maxRetries     int
	defaultTimeout time.Duration
	activeWorkers  int32
	stopCh         chan struct{}
	wg             sync.WaitGroup
	middlewares    []Middleware
	rateLimiter    RateLimiter
	broadcaster    Broadcaster
}

type Middleware func(handlers.Handler) handlers.Handler

func NewPool(q *queue.RedisQueue, s *store.PostgresStore, registry *handlers.Registry, numWorkers, maxRetries int) *Pool {
	return &Pool{
		queue:          q,
		store:          s,
		registry:       registry,
		numWorkers:     numWorkers,
		maxRetries:     maxRetries,
		defaultTimeout: 30 * time.Second,
		stopCh:         make(chan struct{}),
	}
}

func (p *Pool) SetRateLimiter(rl RateLimiter) {
	p.rateLimiter = rl
}

func (p *Pool) SetBroadcaster(b Broadcaster) {
	p.broadcaster = b
}

func (p *Pool) Use(mw Middleware) {
	p.middlewares = append(p.middlewares, mw)
}

func (p *Pool) Start() {
	log.Printf("Starting worker pool with %d workers", p.numWorkers)

	for i := 0; i < p.numWorkers; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}

	p.wg.Add(1)
	go p.delayedJobProcessor()

	log.Printf("Worker pool started")
}

func (p *Pool) Stop() {
	log.Println("Stopping worker pool...")
	close(p.stopCh)
	p.wg.Wait()
	log.Println("Worker pool stopped")
}

func (p *Pool) ActiveWorkers() int {
	return int(atomic.LoadInt32(&p.activeWorkers))
}

func (p *Pool) worker(id int) {
	defer p.wg.Done()
	log.Printf("Worker %d started", id)

	for {
		select {
		case <-p.stopCh:
			log.Printf("Worker %d stopping", id)
			return
		default:
			job, err := p.queue.Pop(context.Background(), 5*time.Second)
			if err != nil {
				log.Printf("Worker %d: error popping job: %v", id, err)
				continue
			}
			if job == nil {
				continue
			}

			atomic.AddInt32(&p.activeWorkers, 1)
			p.processJob(id, job)
			atomic.AddInt32(&p.activeWorkers, -1)
		}
	}
}

func (p *Pool) processJob(workerID int, job *models.Job) {
	bgCtx := context.Background()
	log.Printf("Worker %d: processing job %s (type: %s, attempt: %d)", workerID, job.ID, job.Type, job.Attempts+1)

	// Rate limit check — if denied, re-queue with a short delay
	if p.rateLimiter != nil {
		allowed, err := p.rateLimiter.Allow(bgCtx, job.Type)
		if err != nil {
			log.Printf("Worker %d: rate limit error for %s: %v (allowing)", workerID, job.Type, err)
		} else if !allowed {
			log.Printf("Worker %d: rate limited for type %s, re-queuing job %s", workerID, job.Type, job.ID)
			p.queue.PushDelayed(bgCtx, job, 1*time.Second)
			p.queue.MarkComplete(bgCtx, job.ID)
			return
		}
	}

	if err := p.store.UpdateJobStarted(bgCtx, job.ID); err != nil {
		log.Printf("Worker %d: failed to update job started: %v", workerID, err)
	}

	// Heartbeat — lets external monitors detect stuck workers
	heartbeatKey := fmt.Sprintf("taskqueue:heartbeat:%s", job.ID)
	p.queue.SetHeartbeat(bgCtx, heartbeatKey, 60*time.Second)
	defer p.queue.DeleteKey(bgCtx, heartbeatKey)

	handler, ok := p.registry.Get(job.Type)
	if !ok {
		errMsg := "unknown job type: " + job.Type
		log.Printf("Worker %d: %s", workerID, errMsg)
		p.handleFailure(bgCtx, job, errMsg)
		return
	}

	// Apply middleware chain (outermost first)
	wrapped := handler
	for i := len(p.middlewares) - 1; i >= 0; i-- {
		wrapped = p.middlewares[i](wrapped)
	}

	// Per-job timeout (falls back to pool default)
	timeout := p.defaultTimeout
	if job.TimeoutSecs > 0 {
		timeout = time.Duration(job.TimeoutSecs) * time.Second
	}

	ctx, cancel := context.WithTimeout(bgCtx, timeout)
	defer cancel()

	type handlerResult struct {
		data json.RawMessage
		err  error
	}

	resultCh := make(chan handlerResult, 1)
	go func() {
		data, err := wrapped.Handle(ctx, job.Payload)
		resultCh <- handlerResult{data, err}
	}()

	select {
	case res := <-resultCh:
		if res.err != nil {
			log.Printf("Worker %d: job %s failed: %v", workerID, job.ID, res.err)
			p.handleFailure(bgCtx, job, res.err.Error())
			p.fireCallback(job, nil, res.err.Error())
			p.broadcast("job_failed", job.ID, job.Type, "failed")
			return
		}

		if err := p.store.UpdateJobCompleted(bgCtx, job.ID, res.data); err != nil {
			log.Printf("Worker %d: failed to update job completed: %v", workerID, err)
		}
		p.queue.MarkComplete(bgCtx, job.ID)
		p.fireCallback(job, res.data, "")
		p.broadcast("job_completed", job.ID, job.Type, "completed")

		if job.BatchID != "" {
			p.store.IncrementBatchCompleted(bgCtx, job.BatchID)
		}
		if job.WorkflowID != "" {
			p.triggerNextWorkflowStep(bgCtx, job)
		}

		log.Printf("Worker %d: job %s completed successfully", workerID, job.ID)

	case <-ctx.Done():
		errMsg := fmt.Sprintf("job timed out after %v", timeout)
		log.Printf("Worker %d: job %s timed out", workerID, job.ID)
		p.handleFailure(bgCtx, job, errMsg)
		p.fireCallback(job, nil, errMsg)
		p.broadcast("job_timeout", job.ID, job.Type, "failed")
	}
}

func (p *Pool) broadcast(event, jobID, jobType, status string) {
	if p.broadcaster == nil {
		return
	}
	p.broadcaster.Broadcast(map[string]string{
		"event":  event,
		"job_id": jobID,
		"type":   jobType,
		"status": status,
	})
}

func (p *Pool) fireCallback(job *models.Job, result json.RawMessage, errMsg string) {
	if job.CallbackURL == "" {
		return
	}

	go func() {
		payload := map[string]interface{}{
			"job_id": job.ID,
			"type":   job.Type,
			"status": "completed",
		}
		if errMsg != "" {
			payload["status"] = "failed"
			payload["error"] = errMsg
		}
		if result != nil {
			payload["result"] = json.RawMessage(result)
		}

		data, _ := json.Marshal(payload)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, "POST", job.CallbackURL, bytes.NewReader(data))
		if err != nil {
			log.Printf("Callback: failed to create request for job %s: %v", job.ID, err)
			return
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			log.Printf("Callback: failed to call %s for job %s: %v", job.CallbackURL, job.ID, err)
			return
		}
		resp.Body.Close()
		log.Printf("Callback: notified %s for job %s (status: %d)", job.CallbackURL, job.ID, resp.StatusCode)
	}()
}

func (p *Pool) triggerNextWorkflowStep(ctx context.Context, completedJob *models.Job) {
	err := p.store.ResolveWorkflowStep(ctx, completedJob.WorkflowID, completedJob.ID,
		func(wf *models.Workflow, readyIdx []int) error {
			for _, i := range readyIdx {
				step := wf.Steps[i]
				job := &models.Job{
					ID:         uuid.New().String(),
					Type:       step.Type,
					Status:     models.StatusQueued,
					Priority:   models.PriorityNormal,
					Payload:    step.Payload,
					MaxRetries: 3,
					WorkflowID: wf.ID,
					CreatedAt:  time.Now(),
					UpdatedAt:  time.Now(),
				}

				if err := p.store.CreateJob(ctx, job); err != nil {
					log.Printf("Workflow: failed to create job for step %d: %v", i, err)
					continue
				}
				if err := p.queue.Push(ctx, job); err != nil {
					log.Printf("Workflow: failed to queue job for step %d: %v", i, err)
					continue
				}

				wf.Steps[i].JobID = job.ID
				wf.Steps[i].Status = models.StatusProcessing
				log.Printf("Workflow: triggered step %d (job %s) of workflow %s", i, job.ID, wf.ID)
			}
			return nil
		},
	)
	if err != nil {
		log.Printf("Workflow: failed to resolve step for workflow %s: %v", completedJob.WorkflowID, err)
	}
}

func (p *Pool) handleFailure(ctx context.Context, job *models.Job, errMsg string) {
	attempts, err := p.store.IncrementAttempts(ctx, job.ID)
	if err != nil {
		log.Printf("Failed to increment attempts for job %s: %v", job.ID, err)
		attempts = job.Attempts + 1
	}

	p.store.UpdateJobFailed(ctx, job.ID, errMsg)

	maxRetries := job.MaxRetries
	if maxRetries == 0 {
		maxRetries = p.maxRetries
	}

	if attempts >= maxRetries {
		log.Printf("Job %s failed permanently after %d attempts, moving to DLQ", job.ID, attempts)
		if err := p.store.UpdateJobDead(ctx, job.ID, errMsg); err != nil {
			log.Printf("Failed to move job %s to DLQ: %v", job.ID, err)
		}
		p.queue.MarkComplete(ctx, job.ID)

		if job.BatchID != "" {
			p.store.IncrementBatchFailed(ctx, job.BatchID)
		}
		return
	}

	backoff := time.Duration(math.Pow(2, float64(attempts))) * time.Second
	if backoff > 5*time.Minute {
		backoff = 5 * time.Minute
	}

	log.Printf("Job %s failed (attempt %d/%d), retrying in %v", job.ID, attempts, maxRetries, backoff)

	job.Attempts = attempts
	job.Status = models.StatusQueued

	if err := p.queue.PushDelayed(ctx, job, backoff); err != nil {
		log.Printf("Failed to re-queue job %s: %v", job.ID, err)
	}

	p.store.UpdateStatus(ctx, job.ID, models.StatusQueued)
	p.queue.MarkComplete(ctx, job.ID)
}

func (p *Pool) delayedJobProcessor() {
	defer p.wg.Done()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			if err := p.queue.ProcessDelayed(context.Background()); err != nil {
				log.Printf("Error processing delayed jobs: %v", err)
			}
		}
	}
}
