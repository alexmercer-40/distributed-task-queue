import { useEffect, useState } from 'react'
import { useParams, Link } from 'react-router-dom'
import { api, type Job } from '../api'
import StatusBadge from '../components/StatusBadge'

export default function JobDetail() {
  const { id } = useParams<{ id: string }>()
  const [job, setJob] = useState<Job | null>(null)
  const [error, setError] = useState('')

  useEffect(() => {
    if (!id) return
    const load = () => {
      api.getJob(id).then(setJob).catch((e) => setError(e.message))
    }
    load()
    const iv = setInterval(load, 3000)
    return () => clearInterval(iv)
  }, [id])

  if (error) return <p className="text-red-400">{error}</p>
  if (!job) return <p className="text-slate-400">Loading...</p>

  const timeline = [
    { label: 'Created', time: job.created_at },
    { label: 'Started', time: job.started_at },
    { label: 'Completed', time: job.completed_at },
  ].filter((t) => t.time)

  return (
    <div className="space-y-6">
      <div className="flex items-center gap-3">
        <Link to="/jobs" className="text-slate-400 hover:text-slate-200 text-sm">&larr; Back</Link>
        <h1 className="text-2xl font-bold text-slate-100">Job Detail</h1>
      </div>

      <div className="bg-slate-900 rounded-lg border border-slate-800 p-6 space-y-4">
        <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
          <div>
            <p className="text-xs text-slate-500">ID</p>
            <p className="font-mono text-sm text-slate-200 break-all">{job.id}</p>
          </div>
          <div>
            <p className="text-xs text-slate-500">Type</p>
            <p className="font-mono text-sm">{job.type}</p>
          </div>
          <div>
            <p className="text-xs text-slate-500">Status</p>
            <StatusBadge status={job.status} />
          </div>
          <div>
            <p className="text-xs text-slate-500">Priority</p>
            <p className="text-sm">{job.priority}</p>
          </div>
          <div>
            <p className="text-xs text-slate-500">Attempts</p>
            <p className="text-sm">{job.attempts} / {job.max_retries}</p>
          </div>
          <div>
            <p className="text-xs text-slate-500">Timeout</p>
            <p className="text-sm">{job.timeout_secs}s</p>
          </div>
          {job.callback_url && (
            <div>
              <p className="text-xs text-slate-500">Callback URL</p>
              <p className="text-sm text-sky-400 break-all">{job.callback_url}</p>
            </div>
          )}
          {job.batch_id && (
            <div>
              <p className="text-xs text-slate-500">Batch ID</p>
              <p className="text-sm font-mono">{job.batch_id.slice(0, 8)}...</p>
            </div>
          )}
          {job.workflow_id && (
            <div>
              <p className="text-xs text-slate-500">Workflow ID</p>
              <Link to={`/workflows`} className="text-sm text-sky-400 font-mono">{job.workflow_id.slice(0, 8)}...</Link>
            </div>
          )}
        </div>

        {job.error && (
          <div className="bg-red-500/10 border border-red-500/20 rounded p-3">
            <p className="text-xs text-red-400 font-medium mb-1">Error</p>
            <p className="text-sm text-red-300 font-mono">{job.error}</p>
          </div>
        )}

        <div>
          <p className="text-xs text-slate-500 mb-1">Payload</p>
          <pre className="bg-slate-950 rounded p-3 text-xs text-slate-300 overflow-x-auto">
            {JSON.stringify(job.payload, null, 2)}
          </pre>
        </div>

        {job.result && (
          <div>
            <p className="text-xs text-slate-500 mb-1">Result</p>
            <pre className="bg-slate-950 rounded p-3 text-xs text-emerald-300 overflow-x-auto">
              {JSON.stringify(job.result, null, 2)}
            </pre>
          </div>
        )}

        <div>
          <p className="text-xs text-slate-500 mb-2">Timeline</p>
          <div className="flex gap-6">
            {timeline.map((t) => (
              <div key={t.label} className="flex items-center gap-2">
                <span className="w-2 h-2 rounded-full bg-sky-400" />
                <span className="text-xs text-slate-400">{t.label}:</span>
                <span className="text-xs text-slate-300">{new Date(t.time!).toLocaleString()}</span>
              </div>
            ))}
          </div>
        </div>

        <div className="flex gap-2">
          {(job.status === 'failed' || job.status === 'dead') && (
            <button
              onClick={() => api.retryJob(job.id).then(() => api.getJob(job.id).then(setJob))}
              className="px-3 py-1.5 rounded text-sm bg-sky-500/20 text-sky-400 hover:bg-sky-500/30"
            >
              Retry
            </button>
          )}
          {job.status === 'queued' && (
            <button
              onClick={() => api.cancelJob(job.id).then(() => api.getJob(job.id).then(setJob))}
              className="px-3 py-1.5 rounded text-sm bg-red-500/20 text-red-400 hover:bg-red-500/30"
            >
              Cancel
            </button>
          )}
        </div>
      </div>
    </div>
  )
}
