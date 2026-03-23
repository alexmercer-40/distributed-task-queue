import { useEffect, useState } from 'react'
import { api, type CronJob } from '../api'

export default function CronJobs() {
  const [crons, setCrons] = useState<CronJob[]>([])
  const [showCreate, setShowCreate] = useState(false)
  const [name, setName] = useState('')
  const [schedule, setSchedule] = useState('*/5 * * * *')
  const [jobType, setJobType] = useState('send_email')
  const [payload, setPayload] = useState(
    JSON.stringify({ to: 'admin@example.com', subject: 'Scheduled Report', body: 'Auto-generated report' }, null, 2),
  )
  const [taskTypes, setTaskTypes] = useState<string[]>([])
  const [error, setError] = useState('')

  const load = () => {
    api.getCrons().then((d) => setCrons(d || []))
  }

  useEffect(() => {
    load()
    api.getTaskTypes().then((d) => setTaskTypes(d.task_types))
    const iv = setInterval(load, 10000)
    return () => clearInterval(iv)
  }, [])

  const create = async () => {
    setError('')
    try {
      await api.createCron({ name, schedule, job_type: jobType, payload: JSON.parse(payload) })
      setShowCreate(false)
      setName('')
      load()
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed')
    }
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <h1 className="text-2xl font-bold text-slate-100">Cron Jobs</h1>
        <button
          onClick={() => setShowCreate(!showCreate)}
          className="px-3 py-1.5 rounded text-sm bg-sky-500 text-white hover:bg-sky-600 transition-colors"
        >
          {showCreate ? 'Cancel' : 'Create Cron Job'}
        </button>
      </div>

      {showCreate && (
        <div className="bg-slate-900 rounded-lg border border-slate-800 p-6 space-y-4">
          <div className="grid grid-cols-2 gap-4">
            <div>
              <label className="block text-xs text-slate-400 mb-1">Name</label>
              <input
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="e.g. daily_cleanup"
                className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
              />
            </div>
            <div>
              <label className="block text-xs text-slate-400 mb-1">Schedule (cron)</label>
              <input
                value={schedule}
                onChange={(e) => setSchedule(e.target.value)}
                placeholder="*/5 * * * *"
                className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200 font-mono"
              />
            </div>
          </div>
          <div>
            <label className="block text-xs text-slate-400 mb-1">Job Type</label>
            <select
              value={jobType}
              onChange={(e) => setJobType(e.target.value)}
              className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
            >
              {taskTypes.map((t) => <option key={t} value={t}>{t}</option>)}
            </select>
          </div>
          <div>
            <label className="block text-xs text-slate-400 mb-1">Payload (JSON)</label>
            <textarea
              value={payload}
              onChange={(e) => setPayload(e.target.value)}
              rows={4}
              className="w-full bg-slate-950 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200 font-mono"
            />
          </div>
          <p className="text-xs text-slate-500">Common schedules: <code className="text-sky-400">*/5 * * * *</code> (every 5 min), <code className="text-sky-400">0 * * * *</code> (hourly), <code className="text-sky-400">0 0 * * *</code> (daily)</p>
          {error && <p className="text-sm text-red-400">{error}</p>}
          <button onClick={create} className="px-4 py-2 bg-sky-500 hover:bg-sky-600 text-white rounded text-sm">
            Create
          </button>
        </div>
      )}

      <div className="bg-slate-900 rounded-lg border border-slate-800 overflow-x-auto">
        <table className="w-full text-sm">
          <thead>
            <tr className="text-xs text-slate-500 border-b border-slate-800">
              <th className="px-4 py-2 text-left">Name</th>
              <th className="px-4 py-2 text-left">Schedule</th>
              <th className="px-4 py-2 text-left">Job Type</th>
              <th className="px-4 py-2 text-left">Enabled</th>
              <th className="px-4 py-2 text-left">Last Run</th>
              <th className="px-4 py-2 text-left">Next Run</th>
              <th className="px-4 py-2 text-left">Actions</th>
            </tr>
          </thead>
          <tbody>
            {crons.map((c) => (
              <tr key={c.id} className="border-b border-slate-800/50 hover:bg-slate-800/30">
                <td className="px-4 py-2 font-medium">{c.name}</td>
                <td className="px-4 py-2 font-mono text-xs text-sky-400">{c.schedule}</td>
                <td className="px-4 py-2 font-mono text-xs">{c.job_type}</td>
                <td className="px-4 py-2">
                  <span className={`inline-block w-2 h-2 rounded-full ${c.enabled ? 'bg-emerald-400' : 'bg-slate-600'}`} />
                </td>
                <td className="px-4 py-2 text-xs text-slate-500">
                  {c.last_run_at ? new Date(c.last_run_at).toLocaleString() : 'Never'}
                </td>
                <td className="px-4 py-2 text-xs text-slate-500">
                  {c.next_run_at ? new Date(c.next_run_at).toLocaleString() : '-'}
                </td>
                <td className="px-4 py-2 flex gap-1">
                  <button
                    onClick={() => api.toggleCron(c.id).then(load)}
                    className={`text-xs px-2 py-0.5 rounded ${
                      c.enabled
                        ? 'bg-yellow-500/20 text-yellow-400 hover:bg-yellow-500/30'
                        : 'bg-emerald-500/20 text-emerald-400 hover:bg-emerald-500/30'
                    }`}
                  >
                    {c.enabled ? 'Disable' : 'Enable'}
                  </button>
                  <button
                    onClick={() => api.deleteCron(c.id).then(load)}
                    className="text-xs px-2 py-0.5 rounded bg-red-500/20 text-red-400 hover:bg-red-500/30"
                  >
                    Delete
                  </button>
                </td>
              </tr>
            ))}
            {crons.length === 0 && (
              <tr><td colSpan={7} className="px-4 py-8 text-center text-slate-500">No cron jobs yet</td></tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  )
}
