import { useEffect, useState } from 'react'
import { api, type Stats, type Job } from '../api'
import StatusBadge from '../components/StatusBadge'
import { Link } from 'react-router-dom'
import { BarChart, Bar, XAxis, YAxis, Tooltip, ResponsiveContainer, Cell } from 'recharts'

export default function Dashboard() {
  const [stats, setStats] = useState<Stats | null>(null)
  const [recent, setRecent] = useState<Job[]>([])
  const [error, setError] = useState('')

  const load = async () => {
    try {
      const [s, jobs] = await Promise.all([api.getStats(), api.getJobs('', 10)])
      setStats(s)
      setRecent(jobs)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed to load')
    }
  }

  useEffect(() => {
    load()
    const iv = setInterval(load, 5000)
    return () => clearInterval(iv)
  }, [])

  if (error) return <p className="text-red-400">{error}</p>
  if (!stats) return <p className="text-slate-400">Loading...</p>

  const statCards = [
    { label: 'Queued', value: stats.queued, color: 'text-yellow-400', bg: 'bg-yellow-500/10' },
    { label: 'Processing', value: stats.processing, color: 'text-blue-400', bg: 'bg-blue-500/10' },
    { label: 'Completed (24h)', value: stats.completed_24h, color: 'text-emerald-400', bg: 'bg-emerald-500/10' },
    { label: 'Failed (24h)', value: stats.failed_24h, color: 'text-red-400', bg: 'bg-red-500/10' },
    { label: 'Dead Letter', value: stats.dead_letter, color: 'text-slate-400', bg: 'bg-slate-500/10' },
    { label: 'Active Workers', value: stats.workers_active, color: 'text-purple-400', bg: 'bg-purple-500/10' },
  ]

  const chartData = [
    { name: 'Queued', value: stats.queued, fill: '#eab308' },
    { name: 'Processing', value: stats.processing, fill: '#3b82f6' },
    { name: 'Completed', value: stats.completed_24h, fill: '#10b981' },
    { name: 'Failed', value: stats.failed_24h, fill: '#ef4444' },
    { name: 'Dead', value: stats.dead_letter, fill: '#64748b' },
  ]

  return (
    <div className="space-y-6">
      <h1 className="text-2xl font-bold text-slate-100">Dashboard</h1>

      <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-6 gap-4">
        {statCards.map((c) => (
          <div key={c.label} className={`${c.bg} rounded-lg p-4 border border-slate-800`}>
            <p className="text-xs text-slate-400 mb-1">{c.label}</p>
            <p className={`text-2xl font-bold ${c.color}`}>{c.value}</p>
          </div>
        ))}
      </div>

      <div className="bg-slate-900 rounded-lg border border-slate-800 p-6">
        <h2 className="text-sm font-medium text-slate-400 mb-4">Job Distribution</h2>
        <ResponsiveContainer width="100%" height={200}>
          <BarChart data={chartData}>
            <XAxis dataKey="name" tick={{ fill: '#94a3b8', fontSize: 12 }} />
            <YAxis tick={{ fill: '#94a3b8', fontSize: 12 }} />
            <Tooltip
              contentStyle={{ background: '#1e293b', border: '1px solid #334155', borderRadius: 8 }}
              labelStyle={{ color: '#e2e8f0' }}
              itemStyle={{ color: '#e2e8f0' }}
            />
            <Bar dataKey="value" radius={[4, 4, 0, 0]}>
              {chartData.map((entry, i) => (
                <Cell key={i} fill={entry.fill} />
              ))}
            </Bar>
          </BarChart>
        </ResponsiveContainer>
      </div>

      <div className="bg-slate-900 rounded-lg border border-slate-800">
        <div className="px-4 py-3 border-b border-slate-800 flex justify-between items-center">
          <h2 className="text-sm font-medium text-slate-400">Recent Jobs</h2>
          <Link to="/jobs" className="text-xs text-sky-400 hover:underline">View all</Link>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-xs text-slate-500 border-b border-slate-800">
                <th className="px-4 py-2 text-left">ID</th>
                <th className="px-4 py-2 text-left">Type</th>
                <th className="px-4 py-2 text-left">Status</th>
                <th className="px-4 py-2 text-left">Priority</th>
                <th className="px-4 py-2 text-left">Attempts</th>
                <th className="px-4 py-2 text-left">Created</th>
              </tr>
            </thead>
            <tbody>
              {recent.map((j) => (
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
                  <td className="px-4 py-2 text-xs text-slate-500">{new Date(j.created_at).toLocaleString()}</td>
                </tr>
              ))}
              {recent.length === 0 && (
                <tr><td colSpan={6} className="px-4 py-8 text-center text-slate-500">No jobs yet</td></tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  )
}
