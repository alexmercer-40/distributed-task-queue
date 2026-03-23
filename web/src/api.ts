const BASE = '/api'

async function request<T>(path: string, options?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${path}`, {
    headers: { 'Content-Type': 'application/json' },
    ...options,
  })
  if (!res.ok) {
    const err = await res.json().catch(() => ({ error: res.statusText }))
    throw new Error(err.error || res.statusText)
  }
  return res.json()
}

export const api = {
  getStats: () => request<Stats>('/stats'),
  getHealth: () => request<Health>('/health'),
  getJobs: (status?: string, limit = 50) =>
    request<Job[]>(`/jobs?status=${status || ''}&limit=${limit}`),
  getJob: (id: string) => request<Job>(`/jobs/${id}`),
  createJob: (data: CreateJobReq) =>
    request<{ job_id: string }>('/jobs', { method: 'POST', body: JSON.stringify(data) }),
  retryJob: (id: string) =>
    request(`/jobs/${id}/retry`, { method: 'POST' }),
  cancelJob: (id: string) =>
    request(`/jobs/${id}`, { method: 'DELETE' }),
  getTaskTypes: () => request<{ task_types: string[] }>('/task-types'),

  createBatch: (data: { jobs: CreateJobReq[] }) =>
    request<BatchResponse>('/batch', { method: 'POST', body: JSON.stringify(data) }),
  getBatch: (id: string) => request<Batch>(`/batch/${id}`),

  createWorkflow: (data: CreateWorkflowReq) =>
    request<Workflow>('/workflows', { method: 'POST', body: JSON.stringify(data) }),
  getWorkflows: () => request<Workflow[]>('/workflows'),
  getWorkflow: (id: string) => request<Workflow>(`/workflows/${id}`),

  getCrons: () => request<CronJob[]>('/cron'),
  createCron: (data: CreateCronReq) =>
    request<CronJob>('/cron', { method: 'POST', body: JSON.stringify(data) }),
  toggleCron: (id: string) =>
    request(`/cron/${id}/toggle`, { method: 'POST' }),
  deleteCron: (id: string) =>
    request(`/cron/${id}`, { method: 'DELETE' }),

  getRateLimits: () => request<Record<string, number>>('/rate-limits'),
  setRateLimit: (taskType: string, maxPerSecond: number) =>
    request('/rate-limits', {
      method: 'POST',
      body: JSON.stringify({ task_type: taskType, max_per_second: maxPerSecond }),
    }),
}

// Types
export interface Stats {
  queued: number
  processing: number
  completed_24h: number
  failed_24h: number
  dead_letter: number
  workers_active: number
  timestamp: string
}

export interface Health {
  status: string
  redis: boolean
  postgres: boolean
  workers: number
  timestamp: string
}

export interface Job {
  id: string
  type: string
  status: string
  priority: string
  payload: unknown
  result?: unknown
  error?: string
  attempts: number
  max_retries: number
  timeout_secs: number
  callback_url?: string
  batch_id?: string
  workflow_id?: string
  created_at: string
  updated_at: string
  started_at?: string
  completed_at?: string
}

export interface CreateJobReq {
  type: string
  payload: unknown
  priority?: string
  max_retries?: number
  timeout_secs?: number
  callback_url?: string
}

export interface Batch {
  id: string
  total: number
  completed: number
  failed: number
  status: string
  progress: number
  created_at: string
}

export interface BatchResponse {
  batch_id: string
  total: number
  queued: number
  status: string
}

export interface Workflow {
  id: string
  name: string
  status: string
  steps: WorkflowStep[]
  created_at: string
  updated_at: string
}

export interface WorkflowStep {
  index: number
  job_id?: string
  type: string
  payload: unknown
  depends_on?: number[]
  status: string
}

export interface CreateWorkflowReq {
  name: string
  steps: { type: string; payload: unknown; depends_on?: number[] }[]
}

export interface CronJob {
  id: string
  name: string
  schedule: string
  job_type: string
  payload: unknown
  enabled: boolean
  last_run_at?: string
  next_run_at?: string
  created_at: string
}

export interface CreateCronReq {
  name: string
  schedule: string
  job_type: string
  payload: unknown
}
