-- Migration from v1 (basic jobs + DLQ) to v2 (full feature set)
-- Safe to run multiple times (IF NOT EXISTS / IF NOT NULL checks)

-- Add new columns to jobs table
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS timeout_secs INT NOT NULL DEFAULT 30;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS callback_url TEXT;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS batch_id UUID;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS workflow_id UUID;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS parent_job_id UUID;

CREATE INDEX IF NOT EXISTS idx_jobs_batch_id ON jobs(batch_id);
CREATE INDEX IF NOT EXISTS idx_jobs_workflow_id ON jobs(workflow_id);

-- Batches table
CREATE TABLE IF NOT EXISTS batches (
    id UUID PRIMARY KEY,
    total INT NOT NULL DEFAULT 0,
    completed INT NOT NULL DEFAULT 0,
    failed INT NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL DEFAULT 'processing',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

-- Workflows table
CREATE TABLE IF NOT EXISTS workflows (
    id UUID PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'queued',
    steps JSONB NOT NULL DEFAULT '[]',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

DROP TRIGGER IF EXISTS update_workflows_updated_at ON workflows;
CREATE TRIGGER update_workflows_updated_at
    BEFORE UPDATE ON workflows
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Cron jobs table
CREATE TABLE IF NOT EXISTS cron_jobs (
    id UUID PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    schedule VARCHAR(100) NOT NULL,
    job_type VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    enabled BOOLEAN NOT NULL DEFAULT true,
    last_run_at TIMESTAMP WITH TIME ZONE,
    next_run_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);
