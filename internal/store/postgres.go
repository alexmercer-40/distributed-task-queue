package store

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/task-queue/internal/models"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(databaseURL string) (*PostgresStore, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping PostgreSQL: %w", err)
	}

	log.Println("Connected to PostgreSQL")
	return &PostgresStore{pool: pool}, nil
}

// ---- Job CRUD ----

func (s *PostgresStore) CreateJob(ctx context.Context, job *models.Job) error {
	query := `
		INSERT INTO jobs (id, type, status, priority, payload, attempts, max_retries, timeout_secs, callback_url, batch_id, workflow_id, parent_job_id, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULLIF($10, '')::uuid, NULLIF($11, '')::uuid, NULLIF($12, '')::uuid, $13, $14)
	`
	_, err := s.pool.Exec(ctx, query,
		job.ID, job.Type, job.Status, job.Priority, job.Payload,
		job.Attempts, job.MaxRetries, job.TimeoutSecs, nullIfEmpty(job.CallbackURL),
		job.BatchID, job.WorkflowID, job.ParentJobID,
		job.CreatedAt, job.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to create job: %w", err)
	}
	return nil
}

func (s *PostgresStore) GetJob(ctx context.Context, id string) (*models.Job, error) {
	query := `
		SELECT id, type, status, priority, payload, result, error, attempts, max_retries,
		       timeout_secs, callback_url, batch_id, workflow_id, parent_job_id,
		       created_at, updated_at, started_at, completed_at
		FROM jobs WHERE id = $1
	`
	job := &models.Job{}
	var result, payload []byte
	var startedAt, completedAt *time.Time
	var errStr, callbackURL, batchID, workflowID, parentJobID *string

	err := s.pool.QueryRow(ctx, query, id).Scan(
		&job.ID, &job.Type, &job.Status, &job.Priority, &payload,
		&result, &errStr, &job.Attempts, &job.MaxRetries,
		&job.TimeoutSecs, &callbackURL, &batchID, &workflowID, &parentJobID,
		&job.CreatedAt, &job.UpdatedAt, &startedAt, &completedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get job: %w", err)
	}

	job.Payload = payload
	job.Result = result
	job.StartedAt = startedAt
	job.CompletedAt = completedAt
	if errStr != nil {
		job.Error = *errStr
	}
	if callbackURL != nil {
		job.CallbackURL = *callbackURL
	}
	if batchID != nil {
		job.BatchID = *batchID
	}
	if workflowID != nil {
		job.WorkflowID = *workflowID
	}
	if parentJobID != nil {
		job.ParentJobID = *parentJobID
	}
	return job, nil
}

func (s *PostgresStore) UpdateStatus(ctx context.Context, id string, status models.JobStatus) error {
	_, err := s.pool.Exec(ctx, `UPDATE jobs SET status = $1, updated_at = NOW() WHERE id = $2`, status, id)
	if err != nil {
		return fmt.Errorf("failed to update job status: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateJobStarted(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE jobs SET status = 'processing', started_at = NOW(), updated_at = NOW() WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("failed to update job started: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateJobCompleted(ctx context.Context, id string, result json.RawMessage) error {
	_, err := s.pool.Exec(ctx, `UPDATE jobs SET status = 'completed', result = $1, completed_at = NOW(), updated_at = NOW() WHERE id = $2`, result, id)
	if err != nil {
		return fmt.Errorf("failed to update job completed: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateJobFailed(ctx context.Context, id string, errMsg string) error {
	_, err := s.pool.Exec(ctx, `UPDATE jobs SET status = 'failed', error = $1, attempts = attempts + 1, updated_at = NOW() WHERE id = $2`, errMsg, id)
	if err != nil {
		return fmt.Errorf("failed to update job failed: %w", err)
	}
	return nil
}

func (s *PostgresStore) UpdateJobDead(ctx context.Context, id string, reason string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `UPDATE jobs SET status = 'dead', updated_at = NOW() WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("failed to update job to dead: %w", err)
	}

	_, err = tx.Exec(ctx, `INSERT INTO dead_letter_queue (id, job_id, reason) VALUES (gen_random_uuid(), $1, $2)`, id, reason)
	if err != nil {
		return fmt.Errorf("failed to insert into DLQ: %w", err)
	}

	return tx.Commit(ctx)
}

func (s *PostgresStore) IncrementAttempts(ctx context.Context, id string) (int, error) {
	var attempts int
	err := s.pool.QueryRow(ctx, `UPDATE jobs SET attempts = attempts + 1, updated_at = NOW() WHERE id = $1 RETURNING attempts`, id).Scan(&attempts)
	if err != nil {
		return 0, fmt.Errorf("failed to increment attempts: %w", err)
	}
	return attempts, nil
}

func (s *PostgresStore) GetStats(ctx context.Context) (*models.JobStats, error) {
	stats := &models.JobStats{Timestamp: time.Now()}
	query := `
		SELECT 
			COUNT(*) FILTER (WHERE status = 'queued') as queued,
			COUNT(*) FILTER (WHERE status = 'processing') as processing,
			COUNT(*) FILTER (WHERE status = 'completed' AND completed_at > NOW() - INTERVAL '24 hours') as completed_24h,
			COUNT(*) FILTER (WHERE status = 'failed' AND updated_at > NOW() - INTERVAL '24 hours') as failed_24h,
			COUNT(*) FILTER (WHERE status = 'dead') as dead
		FROM jobs
	`
	err := s.pool.QueryRow(ctx, query).Scan(
		&stats.Queued, &stats.Processing, &stats.Completed24h, &stats.Failed24h, &stats.DeadLetter,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to get stats: %w", err)
	}
	return stats, nil
}

func (s *PostgresStore) ListJobs(ctx context.Context, status string, limit int) ([]*models.Job, error) {
	query := `
		SELECT id, type, status, priority, payload, result, error, attempts, max_retries,
		       timeout_secs, callback_url, batch_id, workflow_id, parent_job_id,
		       created_at, updated_at, started_at, completed_at
		FROM jobs
		WHERE ($1 = '' OR status = $1)
		ORDER BY created_at DESC
		LIMIT $2
	`
	rows, err := s.pool.Query(ctx, query, status, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to list jobs: %w", err)
	}
	defer rows.Close()

	var jobs []*models.Job
	for rows.Next() {
		job := &models.Job{}
		var result, payload []byte
		var startedAt, completedAt *time.Time
		var errStr, callbackURL, batchID, workflowID, parentJobID *string

		err := rows.Scan(
			&job.ID, &job.Type, &job.Status, &job.Priority, &payload,
			&result, &errStr, &job.Attempts, &job.MaxRetries,
			&job.TimeoutSecs, &callbackURL, &batchID, &workflowID, &parentJobID,
			&job.CreatedAt, &job.UpdatedAt, &startedAt, &completedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan job: %w", err)
		}

		job.Payload = payload
		job.Result = result
		job.StartedAt = startedAt
		job.CompletedAt = completedAt
		if errStr != nil {
			job.Error = *errStr
		}
		if callbackURL != nil {
			job.CallbackURL = *callbackURL
		}
		if batchID != nil {
			job.BatchID = *batchID
		}
		if workflowID != nil {
			job.WorkflowID = *workflowID
		}
		if parentJobID != nil {
			job.ParentJobID = *parentJobID
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

// ---- Batch CRUD ----

func (s *PostgresStore) CreateBatch(ctx context.Context, batch *models.Batch) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO batches (id, total, status, created_at) VALUES ($1, $2, $3, $4)`,
		batch.ID, batch.Total, batch.Status, batch.CreatedAt,
	)
	return err
}

func (s *PostgresStore) GetBatch(ctx context.Context, id string) (*models.Batch, error) {
	b := &models.Batch{}
	err := s.pool.QueryRow(ctx,
		`SELECT id, total, completed, failed, status, created_at FROM batches WHERE id = $1`, id,
	).Scan(&b.ID, &b.Total, &b.Completed, &b.Failed, &b.Status, &b.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if b.Total > 0 {
		b.Progress = float64(b.Completed+b.Failed) / float64(b.Total) * 100
	}
	return b, nil
}

func (s *PostgresStore) IncrementBatchCompleted(ctx context.Context, batchID string) {
	s.pool.Exec(ctx, `UPDATE batches SET completed = completed + 1 WHERE id = $1`, batchID)
	s.finalizeBatchIfDone(ctx, batchID)
}

func (s *PostgresStore) IncrementBatchFailed(ctx context.Context, batchID string) {
	s.pool.Exec(ctx, `UPDATE batches SET failed = failed + 1 WHERE id = $1`, batchID)
	s.finalizeBatchIfDone(ctx, batchID)
}

func (s *PostgresStore) finalizeBatchIfDone(ctx context.Context, batchID string) {
	var total, completed, failed int
	err := s.pool.QueryRow(ctx, `SELECT total, completed, failed FROM batches WHERE id = $1`, batchID).Scan(&total, &completed, &failed)
	if err != nil {
		return
	}
	if completed+failed >= total {
		status := "completed"
		if failed > 0 {
			status = "completed_with_errors"
		}
		s.pool.Exec(ctx, `UPDATE batches SET status = $1 WHERE id = $2`, status, batchID)
	}
}

// ---- Workflow CRUD ----

func (s *PostgresStore) CreateWorkflow(ctx context.Context, wf *models.Workflow) error {
	stepsJSON, err := json.Marshal(wf.Steps)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx,
		`INSERT INTO workflows (id, name, status, steps, created_at, updated_at) VALUES ($1, $2, $3, $4, $5, $6)`,
		wf.ID, wf.Name, wf.Status, stepsJSON, wf.CreatedAt, wf.UpdatedAt,
	)
	return err
}

func (s *PostgresStore) GetWorkflow(ctx context.Context, id string) (*models.Workflow, error) {
	wf := &models.Workflow{}
	var stepsJSON []byte
	err := s.pool.QueryRow(ctx,
		`SELECT id, name, status, steps, created_at, updated_at FROM workflows WHERE id = $1`, id,
	).Scan(&wf.ID, &wf.Name, &wf.Status, &stepsJSON, &wf.CreatedAt, &wf.UpdatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if err := json.Unmarshal(stepsJSON, &wf.Steps); err != nil {
		return nil, err
	}
	return wf, nil
}

// ResolveWorkflowStep atomically reads the workflow (with a row lock), marks
// the completed step, triggers any newly-unblocked steps via triggerFn, and
// writes the updated state back — all inside a single transaction.
// This prevents lost updates when parallel steps complete simultaneously.
func (s *PostgresStore) ResolveWorkflowStep(ctx context.Context, workflowID string, completedJobID string, triggerFn func(wf *models.Workflow, readyIdx []int) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	wf := &models.Workflow{}
	var stepsJSON []byte
	err = tx.QueryRow(ctx,
		`SELECT id, name, status, steps, created_at, updated_at FROM workflows WHERE id = $1 FOR UPDATE`, workflowID,
	).Scan(&wf.ID, &wf.Name, &wf.Status, &stepsJSON, &wf.CreatedAt, &wf.UpdatedAt)
	if err != nil {
		return fmt.Errorf("lock workflow: %w", err)
	}
	if err := json.Unmarshal(stepsJSON, &wf.Steps); err != nil {
		return fmt.Errorf("unmarshal steps: %w", err)
	}

	for i, step := range wf.Steps {
		if step.JobID == completedJobID {
			wf.Steps[i].Status = models.StatusCompleted
			break
		}
	}

	var readyIdx []int
	for i, step := range wf.Steps {
		if step.Status != models.StatusQueued {
			continue
		}
		ready := true
		for _, dep := range step.DependsOn {
			if dep >= len(wf.Steps) || wf.Steps[dep].Status != models.StatusCompleted {
				ready = false
				break
			}
		}
		if ready {
			readyIdx = append(readyIdx, i)
		}
	}

	if len(readyIdx) > 0 {
		if err := triggerFn(wf, readyIdx); err != nil {
			return fmt.Errorf("trigger steps: %w", err)
		}
	}

	allDone := true
	anyFailed := false
	for _, step := range wf.Steps {
		if step.Status != models.StatusCompleted && step.Status != models.StatusDead {
			allDone = false
		}
		if step.Status == models.StatusDead || step.Status == models.StatusFailed {
			anyFailed = true
		}
	}

	wfStatus := wf.Status
	if allDone {
		wfStatus = models.StatusCompleted
		if anyFailed {
			wfStatus = models.StatusFailed
		}
	}

	updatedSteps, _ := json.Marshal(wf.Steps)
	_, err = tx.Exec(ctx, `UPDATE workflows SET status = $1, steps = $2, updated_at = NOW() WHERE id = $3`, wfStatus, updatedSteps, wf.ID)
	if err != nil {
		return fmt.Errorf("update workflow: %w", err)
	}

	return tx.Commit(ctx)
}

func (s *PostgresStore) UpdateWorkflowStatus(ctx context.Context, id string, status models.JobStatus, steps []models.WorkflowStep) error {
	stepsJSON, err := json.Marshal(steps)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `UPDATE workflows SET status = $1, steps = $2, updated_at = NOW() WHERE id = $3`, status, stepsJSON, id)
	return err
}

func (s *PostgresStore) ListWorkflows(ctx context.Context, limit int) ([]*models.Workflow, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, name, status, steps, created_at, updated_at FROM workflows ORDER BY created_at DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workflows []*models.Workflow
	for rows.Next() {
		wf := &models.Workflow{}
		var stepsJSON []byte
		if err := rows.Scan(&wf.ID, &wf.Name, &wf.Status, &stepsJSON, &wf.CreatedAt, &wf.UpdatedAt); err != nil {
			return nil, err
		}
		json.Unmarshal(stepsJSON, &wf.Steps)
		workflows = append(workflows, wf)
	}
	return workflows, nil
}

// ---- Cron CRUD ----

func (s *PostgresStore) CreateCronJob(ctx context.Context, cj *models.CronJob) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO cron_jobs (id, name, schedule, job_type, payload, enabled, next_run_at, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		cj.ID, cj.Name, cj.Schedule, cj.JobType, cj.Payload, cj.Enabled, cj.NextRunAt, cj.CreatedAt,
	)
	return err
}

func (s *PostgresStore) GetCronJob(ctx context.Context, id string) (*models.CronJob, error) {
	cj := &models.CronJob{}
	err := s.pool.QueryRow(ctx,
		`SELECT id, name, schedule, job_type, payload, enabled, last_run_at, next_run_at, created_at FROM cron_jobs WHERE id = $1`, id,
	).Scan(&cj.ID, &cj.Name, &cj.Schedule, &cj.JobType, &cj.Payload, &cj.Enabled, &cj.LastRunAt, &cj.NextRunAt, &cj.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return cj, nil
}

func (s *PostgresStore) ListCronJobs(ctx context.Context, enabledOnly bool) ([]*models.CronJob, error) {
	query := `SELECT id, name, schedule, job_type, payload, enabled, last_run_at, next_run_at, created_at FROM cron_jobs`
	if enabledOnly {
		query += ` WHERE enabled = true`
	}
	query += ` ORDER BY created_at DESC`

	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cronJobs []*models.CronJob
	for rows.Next() {
		cj := &models.CronJob{}
		if err := rows.Scan(&cj.ID, &cj.Name, &cj.Schedule, &cj.JobType, &cj.Payload, &cj.Enabled, &cj.LastRunAt, &cj.NextRunAt, &cj.CreatedAt); err != nil {
			return nil, err
		}
		cronJobs = append(cronJobs, cj)
	}
	return cronJobs, nil
}

func (s *PostgresStore) UpdateCronLastRun(ctx context.Context, id string, lastRun time.Time, nextRun time.Time) {
	s.pool.Exec(ctx, `UPDATE cron_jobs SET last_run_at = $1, next_run_at = $2 WHERE id = $3`, lastRun, nextRun, id)
}

func (s *PostgresStore) UpdateCronEnabled(ctx context.Context, id string, enabled bool) error {
	_, err := s.pool.Exec(ctx, `UPDATE cron_jobs SET enabled = $1 WHERE id = $2`, enabled, id)
	return err
}

func (s *PostgresStore) DeleteCronJob(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM cron_jobs WHERE id = $1`, id)
	return err
}

// ---- Helpers ----

func (s *PostgresStore) Close() {
	s.pool.Close()
}

func nullIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
