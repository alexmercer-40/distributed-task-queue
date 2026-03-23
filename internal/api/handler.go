package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/task-queue/internal/handlers"
	"github.com/task-queue/internal/models"
	"github.com/task-queue/internal/queue"
	"github.com/task-queue/internal/ratelimit"
	"github.com/task-queue/internal/scheduler"
	"github.com/task-queue/internal/store"
	"github.com/task-queue/internal/worker"
	"github.com/task-queue/internal/ws"
)

type Handler struct {
	queue      *queue.RedisQueue
	store      *store.PostgresStore
	registry   *handlers.Registry
	workerPool *worker.Pool
	rateLimiter *ratelimit.Limiter
	scheduler  *scheduler.Scheduler
	wsHub      *ws.Hub
	maxRetries int
}

func NewHandler(q *queue.RedisQueue, s *store.PostgresStore, registry *handlers.Registry, pool *worker.Pool, rl *ratelimit.Limiter, sched *scheduler.Scheduler, hub *ws.Hub, maxRetries int) *Handler {
	return &Handler{
		queue:       q,
		store:       s,
		registry:    registry,
		workerPool:  pool,
		rateLimiter: rl,
		scheduler:   sched,
		wsHub:       hub,
		maxRetries:  maxRetries,
	}
}

// ---- Jobs ----

func (h *Handler) CreateJob(w http.ResponseWriter, r *http.Request) {
	var req models.CreateJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if !h.registry.IsValid(req.Type) {
		h.writeError(w, http.StatusBadRequest, "unknown task type: "+req.Type)
		return
	}
	if err := h.registry.ValidatePayload(req.Type, req.Payload); err != nil {
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if req.Priority == "" {
		req.Priority = models.PriorityNormal
	}
	if req.MaxRetries == 0 {
		req.MaxRetries = h.maxRetries
	}
	if req.TimeoutSecs == 0 {
		req.TimeoutSecs = 30
	}

	job := &models.Job{
		ID:          uuid.New().String(),
		Type:        req.Type,
		Status:      models.StatusQueued,
		Priority:    req.Priority,
		Payload:     req.Payload,
		Attempts:    0,
		MaxRetries:  req.MaxRetries,
		TimeoutSecs: req.TimeoutSecs,
		CallbackURL: req.CallbackURL,
		CreatedAt:   time.Now(),
		UpdatedAt:   time.Now(),
	}

	ctx := r.Context()
	if err := h.store.CreateJob(ctx, job); err != nil {
		log.Printf("Failed to create job in database: %v", err)
		h.writeError(w, http.StatusInternalServerError, "failed to create job")
		return
	}
	if err := h.queue.Push(ctx, job); err != nil {
		log.Printf("Failed to push job to queue: %v", err)
		h.writeError(w, http.StatusInternalServerError, "failed to queue job")
		return
	}

	resp := models.CreateJobResponse{JobID: job.ID, Status: job.Status, CreatedAt: job.CreatedAt}
	log.Printf("Job created: %s (type: %s, priority: %s, timeout: %ds)", job.ID, job.Type, job.Priority, job.TimeoutSecs)
	h.wsHub.Broadcast(map[string]interface{}{"event": "job_created", "job": job})
	h.writeJSON(w, http.StatusCreated, resp)
}

func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if id == "" {
		h.writeError(w, http.StatusBadRequest, "job id is required")
		return
	}

	job, err := h.store.GetJob(r.Context(), id)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to get job")
		return
	}
	if job == nil {
		h.writeError(w, http.StatusNotFound, "job not found")
		return
	}
	h.writeJSON(w, http.StatusOK, job)
}

func (h *Handler) ListJobs(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	limit := 50
	if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && l > 0 {
		limit = l
	}
	if limit > 100 {
		limit = 100
	}

	jobs, err := h.store.ListJobs(r.Context(), status, limit)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to list jobs")
		return
	}
	h.writeJSON(w, http.StatusOK, jobs)
}

func (h *Handler) GetStats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	stats, err := h.store.GetStats(ctx)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to get stats")
		return
	}
	queueLen, _ := h.queue.QueueLength(ctx)
	processing, _ := h.queue.ProcessingCount(ctx)
	stats.Queued = queueLen
	stats.Processing = processing
	stats.WorkersActive = h.workerPool.ActiveWorkers()
	h.writeJSON(w, http.StatusOK, stats)
}

func (h *Handler) RetryJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	ctx := r.Context()

	job, err := h.store.GetJob(ctx, id)
	if err != nil || job == nil {
		h.writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if job.Status != models.StatusFailed && job.Status != models.StatusDead {
		h.writeError(w, http.StatusBadRequest, "can only retry failed or dead jobs")
		return
	}

	job.Status = models.StatusQueued
	job.Attempts = 0
	job.Error = ""
	job.Result = nil

	h.store.UpdateStatus(ctx, job.ID, models.StatusQueued)
	if err := h.queue.Push(ctx, job); err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to retry job")
		return
	}

	h.writeJSON(w, http.StatusOK, map[string]string{"message": "job queued for retry", "job_id": job.ID})
}

func (h *Handler) CancelJob(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	ctx := r.Context()

	job, err := h.store.GetJob(ctx, id)
	if err != nil || job == nil {
		h.writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if job.Status != models.StatusQueued {
		h.writeError(w, http.StatusBadRequest, "can only cancel queued jobs")
		return
	}
	if err := h.store.UpdateJobDead(ctx, job.ID, "cancelled by user"); err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to cancel job")
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"message": "job cancelled", "job_id": job.ID})
}

func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	redisOK := true
	if _, err := h.queue.QueueLength(ctx); err != nil {
		redisOK = false
	}
	postgresOK := true
	if _, err := h.store.GetStats(ctx); err != nil {
		postgresOK = false
	}

	status := "ok"
	httpStatus := http.StatusOK
	if !redisOK || !postgresOK {
		status = "degraded"
		httpStatus = http.StatusServiceUnavailable
	}
	h.writeJSON(w, httpStatus, map[string]interface{}{
		"status": status, "redis": redisOK, "postgres": postgresOK,
		"workers": h.workerPool.ActiveWorkers(), "timestamp": time.Now(),
	})
}

func (h *Handler) ListTaskTypes(w http.ResponseWriter, r *http.Request) {
	h.writeJSON(w, http.StatusOK, map[string]interface{}{"task_types": h.registry.ListTypes()})
}

// ---- Batch ----

func (h *Handler) CreateBatch(w http.ResponseWriter, r *http.Request) {
	var req models.CreateBatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if len(req.Jobs) == 0 {
		h.writeError(w, http.StatusBadRequest, "jobs array cannot be empty")
		return
	}

	ctx := r.Context()
	batchID := uuid.New().String()
	batch := &models.Batch{
		ID:        batchID,
		Total:     len(req.Jobs),
		Status:    "processing",
		CreatedAt: time.Now(),
	}

	if err := h.store.CreateBatch(ctx, batch); err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to create batch")
		return
	}

	jobIDs := make([]string, 0, len(req.Jobs))
	for _, jr := range req.Jobs {
		if jr.Priority == "" {
			jr.Priority = models.PriorityNormal
		}
		if jr.MaxRetries == 0 {
			jr.MaxRetries = h.maxRetries
		}
		if jr.TimeoutSecs == 0 {
			jr.TimeoutSecs = 30
		}

		job := &models.Job{
			ID:          uuid.New().String(),
			Type:        jr.Type,
			Status:      models.StatusQueued,
			Priority:    jr.Priority,
			Payload:     jr.Payload,
			MaxRetries:  jr.MaxRetries,
			TimeoutSecs: jr.TimeoutSecs,
			CallbackURL: jr.CallbackURL,
			BatchID:     batchID,
			CreatedAt:   time.Now(),
			UpdatedAt:   time.Now(),
		}

		if err := h.store.CreateJob(ctx, job); err != nil {
			log.Printf("Batch: failed to create job: %v", err)
			continue
		}
		if err := h.queue.Push(ctx, job); err != nil {
			log.Printf("Batch: failed to queue job: %v", err)
			continue
		}
		jobIDs = append(jobIDs, job.ID)
	}

	h.writeJSON(w, http.StatusCreated, map[string]interface{}{
		"batch_id": batchID, "total": len(req.Jobs), "queued": len(jobIDs), "status": "processing",
	})
}

func (h *Handler) GetBatch(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	batch, err := h.store.GetBatch(r.Context(), id)
	if err != nil || batch == nil {
		h.writeError(w, http.StatusNotFound, "batch not found")
		return
	}
	h.writeJSON(w, http.StatusOK, batch)
}

// ---- Workflows ----

func (h *Handler) CreateWorkflow(w http.ResponseWriter, r *http.Request) {
	var req models.CreateWorkflowRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if len(req.Steps) == 0 {
		h.writeError(w, http.StatusBadRequest, "steps cannot be empty")
		return
	}
	if req.Name == "" {
		h.writeError(w, http.StatusBadRequest, "workflow name is required")
		return
	}

	ctx := r.Context()
	wfID := uuid.New().String()
	now := time.Now()

	steps := make([]models.WorkflowStep, len(req.Steps))
	for i, s := range req.Steps {
		steps[i] = models.WorkflowStep{
			Index:     i,
			Type:      s.Type,
			Payload:   s.Payload,
			DependsOn: s.DependsOn,
			Status:    models.StatusQueued,
		}
	}

	wf := &models.Workflow{
		ID:        wfID,
		Name:      req.Name,
		Status:    models.StatusProcessing,
		Steps:     steps,
		CreatedAt: now,
		UpdatedAt: now,
	}

	if err := h.store.CreateWorkflow(ctx, wf); err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to create workflow")
		return
	}

	// Start steps that have no dependencies
	for i, step := range steps {
		if len(step.DependsOn) > 0 {
			continue
		}

		job := &models.Job{
			ID:         uuid.New().String(),
			Type:       step.Type,
			Status:     models.StatusQueued,
			Priority:   models.PriorityNormal,
			Payload:    step.Payload,
			MaxRetries: 3,
			WorkflowID: wfID,
			CreatedAt:  now,
			UpdatedAt:  now,
		}

		if err := h.store.CreateJob(ctx, job); err != nil {
			log.Printf("Workflow: failed to create initial job for step %d: %v", i, err)
			continue
		}
		if err := h.queue.Push(ctx, job); err != nil {
			log.Printf("Workflow: failed to queue initial job for step %d: %v", i, err)
			continue
		}

		wf.Steps[i].JobID = job.ID
		wf.Steps[i].Status = models.StatusProcessing
	}

	h.store.UpdateWorkflowStatus(ctx, wfID, models.StatusProcessing, wf.Steps)

	h.writeJSON(w, http.StatusCreated, wf)
}

func (h *Handler) GetWorkflow(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	wf, err := h.store.GetWorkflow(r.Context(), id)
	if err != nil || wf == nil {
		h.writeError(w, http.StatusNotFound, "workflow not found")
		return
	}
	h.writeJSON(w, http.StatusOK, wf)
}

func (h *Handler) ListWorkflows(w http.ResponseWriter, r *http.Request) {
	wfs, err := h.store.ListWorkflows(r.Context(), 50)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to list workflows")
		return
	}
	h.writeJSON(w, http.StatusOK, wfs)
}

// ---- Cron ----

func (h *Handler) CreateCron(w http.ResponseWriter, r *http.Request) {
	var req models.CreateCronRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.Name == "" || req.Schedule == "" || req.JobType == "" {
		h.writeError(w, http.StatusBadRequest, "name, schedule, and job_type are required")
		return
	}
	if err := h.scheduler.ValidateSchedule(req.Schedule); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid cron schedule: "+err.Error())
		return
	}
	if !h.registry.IsValid(req.JobType) {
		h.writeError(w, http.StatusBadRequest, "unknown task type: "+req.JobType)
		return
	}

	now := time.Now()
	nextRun := now.Add(1 * time.Minute) // will be recalculated by scheduler

	cj := &models.CronJob{
		ID:        uuid.New().String(),
		Name:      req.Name,
		Schedule:  req.Schedule,
		JobType:   req.JobType,
		Payload:   req.Payload,
		Enabled:   true,
		NextRunAt: &nextRun,
		CreatedAt: now,
	}

	if err := h.store.CreateCronJob(r.Context(), cj); err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to create cron job")
		return
	}

	h.writeJSON(w, http.StatusCreated, cj)
}

func (h *Handler) ListCrons(w http.ResponseWriter, r *http.Request) {
	crons, err := h.store.ListCronJobs(r.Context(), false)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to list cron jobs")
		return
	}
	h.writeJSON(w, http.StatusOK, crons)
}

func (h *Handler) GetCron(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	cj, err := h.store.GetCronJob(r.Context(), id)
	if err != nil || cj == nil {
		h.writeError(w, http.StatusNotFound, "cron job not found")
		return
	}
	h.writeJSON(w, http.StatusOK, cj)
}

func (h *Handler) ToggleCron(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	ctx := r.Context()

	cj, err := h.store.GetCronJob(ctx, id)
	if err != nil || cj == nil {
		h.writeError(w, http.StatusNotFound, "cron job not found")
		return
	}

	newEnabled := !cj.Enabled
	if err := h.store.UpdateCronEnabled(ctx, id, newEnabled); err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to toggle cron job")
		return
	}

	h.writeJSON(w, http.StatusOK, map[string]interface{}{"id": id, "enabled": newEnabled})
}

func (h *Handler) DeleteCron(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if err := h.store.DeleteCronJob(r.Context(), id); err != nil {
		h.writeError(w, http.StatusInternalServerError, "failed to delete cron job")
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"message": "cron job deleted"})
}

// ---- Rate Limits ----

func (h *Handler) SetRateLimit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TaskType      string `json:"task_type"`
		MaxPerSecond  int    `json:"max_per_second"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.TaskType == "" || req.MaxPerSecond <= 0 {
		h.writeError(w, http.StatusBadRequest, "task_type and max_per_second (>0) are required")
		return
	}

	h.rateLimiter.SetLimit(req.TaskType, req.MaxPerSecond)
	h.writeJSON(w, http.StatusOK, map[string]interface{}{
		"task_type": req.TaskType, "max_per_second": req.MaxPerSecond,
	})
}

func (h *Handler) GetRateLimits(w http.ResponseWriter, r *http.Request) {
	h.writeJSON(w, http.StatusOK, h.rateLimiter.GetConfigs())
}

// ---- WebSocket ----

func (h *Handler) HandleWS(w http.ResponseWriter, r *http.Request) {
	h.wsHub.HandleWS(w, r)
}

// ---- Helpers ----

func (h *Handler) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func (h *Handler) writeError(w http.ResponseWriter, status int, message string) {
	h.writeJSON(w, status, map[string]string{"error": message})
}
