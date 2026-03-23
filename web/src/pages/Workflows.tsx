import { useEffect, useState } from 'react'
import { api, type Workflow } from '../api'
import StatusBadge from '../components/StatusBadge'

export default function Workflows() {
  const [workflows, setWorkflows] = useState<Workflow[]>([])
  const [showCreate, setShowCreate] = useState(false)
  const [expanded, setExpanded] = useState<string | null>(null)
  const [name, setName] = useState('')
  const [stepsJson, setStepsJson] = useState(
    JSON.stringify(
      [
        { type: 'send_email', payload: { to: 'a@test.com', subject: 'Step 1', body: 'First' } },
        { type: 'delay', payload: { seconds: 2, message: 'Step 2' }, depends_on: [0] },
        { type: 'send_email', payload: { to: 'b@test.com', subject: 'Step 3', body: 'Last' }, depends_on: [1] },
      ],
      null,
      2,
    ),
  )
  const [error, setError] = useState('')

  const load = () => {
    api.getWorkflows().then((d) => setWorkflows(d || []))
  }

  useEffect(() => {
    load()
    const iv = setInterval(load, 5000)
    return () => clearInterval(iv)
  }, [])

  const create = async () => {
    setError('')
    try {
      const steps = JSON.parse(stepsJson)
      await api.createWorkflow({ name, steps })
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
        <h1 className="text-2xl font-bold text-slate-100">Workflows</h1>
        <button
          onClick={() => setShowCreate(!showCreate)}
          className="px-3 py-1.5 rounded text-sm bg-sky-500 text-white hover:bg-sky-600 transition-colors"
        >
          {showCreate ? 'Cancel' : 'Create Workflow'}
        </button>
      </div>

      {showCreate && (
        <div className="bg-slate-900 rounded-lg border border-slate-800 p-6 space-y-4">
          <div>
            <label className="block text-xs text-slate-400 mb-1">Workflow Name</label>
            <input
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="e.g. process_order"
              className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
            />
          </div>
          <div>
            <label className="block text-xs text-slate-400 mb-1">Steps (JSON array)</label>
            <textarea
              value={stepsJson}
              onChange={(e) => setStepsJson(e.target.value)}
              rows={10}
              className="w-full bg-slate-950 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200 font-mono"
            />
          </div>
          {error && <p className="text-sm text-red-400">{error}</p>}
          <button onClick={create} className="px-4 py-2 bg-sky-500 hover:bg-sky-600 text-white rounded text-sm">
            Create
          </button>
        </div>
      )}

      <div className="space-y-3">
        {workflows.map((wf) => (
          <div key={wf.id} className="bg-slate-900 rounded-lg border border-slate-800">
            <div
              className="px-4 py-3 flex items-center justify-between cursor-pointer hover:bg-slate-800/30"
              onClick={() => setExpanded(expanded === wf.id ? null : wf.id)}
            >
              <div className="flex items-center gap-3">
                <span className="font-medium text-sm">{wf.name}</span>
                <StatusBadge status={wf.status} />
                <span className="text-xs text-slate-500">{wf.steps.length} steps</span>
              </div>
              <span className="text-xs text-slate-500">{new Date(wf.created_at).toLocaleString()}</span>
            </div>
            {expanded === wf.id && (
              <div className="px-4 pb-4 border-t border-slate-800">
                <div className="mt-3 space-y-2">
                  {wf.steps.map((step, i) => (
                    <div key={i} className="flex items-center gap-3 text-sm">
                      <span className="w-6 h-6 rounded-full bg-slate-800 flex items-center justify-center text-xs text-slate-400">
                        {i}
                      </span>
                      <span className="font-mono text-xs">{step.type}</span>
                      <StatusBadge status={step.status} />
                      {step.depends_on && step.depends_on.length > 0 && (
                        <span className="text-xs text-slate-500">depends on: [{step.depends_on.join(', ')}]</span>
                      )}
                      {step.job_id && (
                        <span className="text-xs text-slate-500 font-mono">job: {step.job_id.slice(0, 8)}...</span>
                      )}
                    </div>
                  ))}
                </div>
              </div>
            )}
          </div>
        ))}
        {workflows.length === 0 && (
          <p className="text-center text-slate-500 py-8">No workflows yet</p>
        )}
      </div>
    </div>
  )
}
