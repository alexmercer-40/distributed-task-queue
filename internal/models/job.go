package models

import (
	"encoding/json"
	"time"
)

// JobStatus represents the current state of a job
type JobStatus string

const (
	StatusQueued     JobStatus = "queued"
	StatusProcessing JobStatus = "processing"
	StatusCompleted  JobStatus = "completed"
	StatusFailed     JobStatus = "failed"
	StatusDead       JobStatus = "dead"
)

// JobPriority represents job priority level
type JobPriority string

const (
	PriorityLow    JobPriority = "low"
	PriorityNormal JobPriority = "normal"
	PriorityHigh   JobPriority = "high"
)

// Job represents a task to be processed
type Job struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Status      JobStatus       `json:"status"`
	Priority    JobPriority     `json:"priority"`
	Payload     json.RawMessage `json:"payload"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
	Attempts    int             `json:"attempts"`
	MaxRetries  int             `json:"max_retries"`
	TimeoutSecs int             `json:"timeout_secs,omitempty"`
	CallbackURL string          `json:"callback_url,omitempty"`
	BatchID     string          `json:"batch_id,omitempty"`
	WorkflowID  string          `json:"workflow_id,omitempty"`
	ParentJobID string          `json:"parent_job_id,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
}

// CreateJobRequest represents the API request to create a new job
type CreateJobRequest struct {
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Priority    JobPriority     `json:"priority,omitempty"`
	MaxRetries  int             `json:"max_retries,omitempty"`
	TimeoutSecs int             `json:"timeout_secs,omitempty"`
	CallbackURL string          `json:"callback_url,omitempty"`
}

// CreateJobResponse represents the API response after creating a job
type CreateJobResponse struct {
	JobID     string    `json:"job_id"`
	Status    JobStatus `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

// JobStats represents queue statistics
type JobStats struct {
	Queued        int64     `json:"queued"`
	Processing    int64     `json:"processing"`
	Completed24h  int64     `json:"completed_24h"`
	Failed24h     int64     `json:"failed_24h"`
	DeadLetter    int64     `json:"dead_letter"`
	WorkersActive int       `json:"workers_active"`
	Timestamp     time.Time `json:"timestamp"`
}

// Workflow represents a multi-step job workflow (DAG)
type Workflow struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Status    JobStatus      `json:"status"`
	Steps     []WorkflowStep `json:"steps"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
}

// WorkflowStep represents a single step in a workflow
type WorkflowStep struct {
	Index     int             `json:"index"`
	JobID     string          `json:"job_id,omitempty"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	DependsOn []int           `json:"depends_on,omitempty"`
	Status    JobStatus       `json:"status"`
}

// CreateWorkflowRequest represents the API request to create a workflow
type CreateWorkflowRequest struct {
	Name  string                `json:"name"`
	Steps []WorkflowStepRequest `json:"steps"`
}

// WorkflowStepRequest represents a step in the workflow creation request
type WorkflowStepRequest struct {
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	DependsOn []int           `json:"depends_on,omitempty"`
}

// Batch represents a group of jobs submitted together
type Batch struct {
	ID        string    `json:"id"`
	Total     int       `json:"total"`
	Completed int       `json:"completed"`
	Failed    int       `json:"failed"`
	Status    string    `json:"status"`
	Progress  float64   `json:"progress"`
	CreatedAt time.Time `json:"created_at"`
}

// CreateBatchRequest represents the API request to create a batch
type CreateBatchRequest struct {
	Jobs []CreateJobRequest `json:"jobs"`
}

// CronJob represents a recurring job schedule
type CronJob struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Schedule  string          `json:"schedule"`
	JobType   string          `json:"job_type"`
	Payload   json.RawMessage `json:"payload"`
	Enabled   bool            `json:"enabled"`
	LastRunAt *time.Time      `json:"last_run_at,omitempty"`
	NextRunAt *time.Time      `json:"next_run_at,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// CreateCronRequest represents the API request to create a cron job
type CreateCronRequest struct {
	Name     string          `json:"name"`
	Schedule string          `json:"schedule"`
	JobType  string          `json:"job_type"`
	Payload  json.RawMessage `json:"payload"`
}
