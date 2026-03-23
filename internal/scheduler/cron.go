package scheduler

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"github.com/task-queue/internal/models"
	"github.com/task-queue/internal/queue"
	"github.com/task-queue/internal/store"
)

type Scheduler struct {
	store   *store.PostgresStore
	queue   *queue.RedisQueue
	parser  cron.Parser
	stopCh  chan struct{}
	wg      sync.WaitGroup
}

func New(s *store.PostgresStore, q *queue.RedisQueue) *Scheduler {
	return &Scheduler{
		store:  s,
		queue:  q,
		parser: cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow),
		stopCh: make(chan struct{}),
	}
}

func (s *Scheduler) Start() {
	s.wg.Add(1)
	go s.run()
	log.Println("Cron scheduler started")
}

func (s *Scheduler) Stop() {
	close(s.stopCh)
	s.wg.Wait()
	log.Println("Cron scheduler stopped")
}

func (s *Scheduler) run() {
	defer s.wg.Done()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	// Run immediately on start
	s.tick()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.tick()
		}
	}
}

func (s *Scheduler) tick() {
	ctx := context.Background()

	// Distributed lock: only one instance processes cron jobs at a time.
	// Lock TTL slightly less than ticker interval so it expires before the next tick.
	if !s.queue.AcquireLock(ctx, queue.CronLockKey, 25*time.Second) {
		return
	}
	defer s.queue.ReleaseLock(ctx, queue.CronLockKey)

	now := time.Now()

	cronJobs, err := s.store.ListCronJobs(ctx, true)
	if err != nil {
		log.Printf("Cron: failed to list cron jobs: %v", err)
		return
	}

	for _, cj := range cronJobs {
		if cj.NextRunAt != nil && now.Before(*cj.NextRunAt) {
			continue
		}

		job := &models.Job{
			ID:         uuid.New().String(),
			Type:       cj.JobType,
			Status:     models.StatusQueued,
			Priority:   models.PriorityNormal,
			Payload:    cj.Payload,
			MaxRetries: 3,
			CreatedAt:  now,
			UpdatedAt:  now,
		}

		if err := s.store.CreateJob(ctx, job); err != nil {
			log.Printf("Cron: failed to create job for cron %s: %v", cj.ID, err)
			continue
		}
		if err := s.queue.Push(ctx, job); err != nil {
			log.Printf("Cron: failed to queue job for cron %s: %v", cj.ID, err)
			continue
		}

		nextRun := s.computeNextRun(cj.Schedule, now)
		s.store.UpdateCronLastRun(ctx, cj.ID, now, nextRun)

		log.Printf("Cron: triggered %s (job %s), next run: %v", cj.Name, job.ID, nextRun)
	}
}

func (s *Scheduler) computeNextRun(schedule string, after time.Time) time.Time {
	sched, err := s.parser.Parse(schedule)
	if err != nil {
		log.Printf("Cron: invalid schedule %q: %v", schedule, err)
		return after.Add(1 * time.Hour) // fallback
	}
	return sched.Next(after)
}

// ValidateSchedule checks if a cron expression is valid
func (s *Scheduler) ValidateSchedule(schedule string) error {
	_, err := s.parser.Parse(schedule)
	return err
}
