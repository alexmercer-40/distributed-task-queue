import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { api, type Job } from '../api'
import StatusBadge from '../components/StatusBadge'

const STATUSES = ['', 'queued', 'processing', 'completed', 'failed', 'dead']

export default function Jobs() {
  const [jobs, setJobs] = useState<Job[]>([])
  const [filter, setFilter] = useState('')
  const [loading, setLoading] = useState(true)

  const load = async () => {
    try {
      const data = await api.getJobs(filter, 100)
      setJobs(data || [])
    } catch {
      /* ignore */
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    load()
    const iv = setInterval(load, 5000)
    return () => clearInterval(iv)
  }, [filter])

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <h1 className="text-2xl font-bold text-slate-100">Jobs</h1>
        <div className="flex gap-1">
          {STATUSES.map((s) => (
            <button
              key={s}
              onClick={() => setFilter(s)}
              className={`px-3 py-1 rounded text-xs transition-colors ${
                filter === s ? 'bg-sky-500/20 text-sky-400' : 'bg-slate-800 text-slate-400 hover:text-slate-200'
              }`}
            >
              {s || 'All'}
            </button>
          ))}
        </div>
      </div>

      <div className="bg-slate-900 rounded-lg border border-slate-800 overflow-x-auto">
        {loading ? (
          <p className="px-4 py-8 text-center text-slate-500">Loading...</p>
        ) : (
          <table className="w-full text-sm">
            <thead>
              <tr className="text-xs text-slate-500 border-b border-slate-800">
                <th className="px-4 py-2 text-left">ID</th>
                <th className="px-4 py-2 text-left">Type</th>
                <th className="px-4 py-2 text-left">Status</th>
                <th className="px-4 py-2 text-left">Priority</th>
                <th className="px-4 py-2 text-left">Attempts</th>
                <th className="px-4 py-2 text-left">Timeout</th>
                <th className="px-4 py-2 text-left">Created</th>
                <th className="px-4 py-2 text-left">Actions</th>
              </tr>
            </thead>
            <tbody>
              {jobs.map((j) => (
                <tr key={j.id} className="border-b border-slate-800/50 hover:bg-slate-800/30">
                  <td className="px-4 py-2">
                    <Link to={`/jobs/${j.id}`} className="text-sky-400 hover:underline font-mono text-xs">
                      {j.id.slice(0, 8)}...
                    </Link>
                  </td>
                  <td className="px-4 py-2 font-mono text-xs">{j.type}</td>
                  <td className="px-4 py-2"><StatusBadge status={j.status} /></td>
                  <td className="px-4 py-2 text-xs">{j.priority}</td>
                  <td className="px-4 py-2 text-xs">{j.attempts}/{j.max_retries}</td>
                  <td className="px-4 py-2 text-xs">{j.timeout_secs}s</td>
                  <td className="px-4 py-2 text-xs text-slate-500">{new Date(j.created_at).toLocaleString()}</td>
                  <td className="px-4 py-2 flex gap-1">
                    {(j.status === 'failed' || j.status === 'dead') && (
                      <button
                        onClick={() => api.retryJob(j.id).then(load)}
                        className="text-xs px-2 py-0.5 rounded bg-sky-500/20 text-sky-400 hover:bg-sky-500/30"
                      >
                        Retry
                      </button>
                    )}
                    {j.status === 'queued' && (
                      <button
                        onClick={() => api.cancelJob(j.id).then(load)}
                        className="text-xs px-2 py-0.5 rounded bg-red-500/20 text-red-400 hover:bg-red-500/30"
                      >
                        Cancel
                      </button>
                    )}
                  </td>
                </tr>
              ))}
              {jobs.length === 0 && (
                <tr><td colSpan={8} className="px-4 py-8 text-center text-slate-500">No jobs found</td></tr>
              )}
            </tbody>
          </table>
        )}
      </div>
    </div>
  )
}
