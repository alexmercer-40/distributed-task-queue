import { useState } from 'react'
import { api, type Batch } from '../api'
import StatusBadge from '../components/StatusBadge'

export default function Batches() {
  const [batchId, setBatchId] = useState('')
  const [batch, setBatch] = useState<Batch | null>(null)
  const [showCreate, setShowCreate] = useState(false)
  const [jobsJson, setJobsJson] = useState(
    JSON.stringify(
      [
        { type: 'send_email', payload: { to: 'user1@test.com', subject: 'Batch 1', body: 'Hello' } },
        { type: 'send_email', payload: { to: 'user2@test.com', subject: 'Batch 2', body: 'Hello' } },
        { type: 'send_email', payload: { to: 'user3@test.com', subject: 'Batch 3', body: 'Hello' } },
      ],
      null,
      2,
    ),
  )
  const [result, setResult] = useState<string | null>(null)
  const [error, setError] = useState('')

  const lookup = async () => {
    setError('')
    setBatch(null)
    try {
      const b = await api.getBatch(batchId)
      setBatch(b)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Not found')
    }
  }

  const create = async () => {
    setError('')
    setResult(null)
    try {
      const jobs = JSON.parse(jobsJson)
      const res = await api.createBatch({ jobs })
      setResult(`Batch created: ${res.batch_id} (${res.queued}/${res.total} queued)`)
      setBatchId(res.batch_id)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed')
    }
  }

  return (
    <div className="space-y-6 max-w-3xl">
      <h1 className="text-2xl font-bold text-slate-100">Batches</h1>

      <div className="bg-slate-900 rounded-lg border border-slate-800 p-6 space-y-4">
        <h2 className="text-sm font-medium text-slate-400">Lookup Batch</h2>
        <div className="flex gap-2">
          <input
            value={batchId}
            onChange={(e) => setBatchId(e.target.value)}
            placeholder="Batch ID"
            className="flex-1 bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200 font-mono"
          />
          <button
            onClick={lookup}
            className="px-4 py-2 bg-sky-500 hover:bg-sky-600 text-white rounded text-sm"
          >
            Lookup
          </button>
        </div>

        {batch && (
          <div className="bg-slate-950 rounded p-4 space-y-2">
            <div className="flex items-center gap-3">
              <span className="text-xs text-slate-500">Status:</span>
              <StatusBadge status={batch.status} />
            </div>
            <div className="grid grid-cols-4 gap-4 text-sm">
              <div>
                <p className="text-xs text-slate-500">Total</p>
                <p className="font-bold">{batch.total}</p>
              </div>
              <div>
                <p className="text-xs text-slate-500">Completed</p>
                <p className="font-bold text-emerald-400">{batch.completed}</p>
              </div>
              <div>
                <p className="text-xs text-slate-500">Failed</p>
                <p className="font-bold text-red-400">{batch.failed}</p>
              </div>
              <div>
                <p className="text-xs text-slate-500">Progress</p>
                <p className="font-bold text-sky-400">{batch.progress.toFixed(1)}%</p>
              </div>
            </div>
            <div className="w-full bg-slate-800 rounded-full h-2">
              <div
                className="bg-sky-500 h-2 rounded-full transition-all duration-500"
                style={{ width: `${batch.progress}%` }}
              />
            </div>
          </div>
        )}
      </div>

      <div className="bg-slate-900 rounded-lg border border-slate-800 p-6 space-y-4">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-medium text-slate-400">Submit Batch</h2>
          <button
            onClick={() => setShowCreate(!showCreate)}
            className="text-xs text-sky-400 hover:underline"
          >
            {showCreate ? 'Hide' : 'Show'}
          </button>
        </div>

        {showCreate && (
          <>
            <div>
              <label className="block text-xs text-slate-400 mb-1">Jobs (JSON array)</label>
              <textarea
                value={jobsJson}
                onChange={(e) => setJobsJson(e.target.value)}
                rows={10}
                className="w-full bg-slate-950 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200 font-mono"
              />
            </div>
            <button onClick={create} className="px-4 py-2 bg-sky-500 hover:bg-sky-600 text-white rounded text-sm">
              Submit Batch
            </button>
          </>
        )}

        {result && (
          <div className="bg-emerald-500/10 border border-emerald-500/20 rounded p-3 text-sm text-emerald-400">
            {result}
          </div>
        )}
        {error && (
          <div className="bg-red-500/10 border border-red-500/20 rounded p-3 text-sm text-red-400">
            {error}
          </div>
        )}
      </div>
    </div>
  )
}
