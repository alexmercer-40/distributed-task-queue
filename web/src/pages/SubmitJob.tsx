import { useEffect, useState } from 'react'
import { api } from '../api'

const SAMPLE_PAYLOADS: Record<string, string> = {
  send_email: JSON.stringify({ to: 'user@example.com', subject: 'Order Confirmed #1234', body: 'Your order has been confirmed and is being processed. Expected delivery: 3-5 business days.' }, null, 2),
  webhook: JSON.stringify({ url: 'https://httpbin.org/post', method: 'POST', body: { event: 'order.completed', order_id: 1234 } }, null, 2),
  web_scrape: JSON.stringify({ url: 'https://news.ycombinator.com' }, null, 2),
  data_transform: JSON.stringify({ data: [23, 45, 12, 67, 34, 89, 56, 78, 11, 90, 43, 65, 32, 87, 54], operation: 'stats' }, null, 2),
  text_analyze: JSON.stringify({ text: 'The quick brown fox jumps over the lazy dog. This is a sample text for analysis. Natural language processing enables computers to understand human language. The field has grown rapidly with advances in deep learning and transformer architectures. Modern NLP systems can translate, summarize, and generate text with remarkable accuracy.' }, null, 2),
  image_process: JSON.stringify({ url: 'https://picsum.photos/800/600', action: 'analyze' }, null, 2),
  report_generate: JSON.stringify({ title: 'Q4 Sales Report', type: 'sales' }, null, 2),
  delay: JSON.stringify({ seconds: 5, message: 'Simulating long-running task' }, null, 2),
  fail_test: JSON.stringify({ message: 'Testing retry with exponential backoff' }, null, 2),
}

export default function SubmitJob() {
  const [taskTypes, setTaskTypes] = useState<string[]>([])
  const [type, setType] = useState('')
  const [payload, setPayload] = useState('{}')
  const [priority, setPriority] = useState('normal')
  const [maxRetries, setMaxRetries] = useState(3)
  const [timeoutSecs, setTimeoutSecs] = useState(30)
  const [callbackUrl, setCallbackUrl] = useState('')
  const [result, setResult] = useState<string | null>(null)
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)

  useEffect(() => {
    api.getTaskTypes().then((d) => {
      setTaskTypes(d.task_types)
      if (d.task_types.length > 0) {
        setType(d.task_types[0])
        setPayload(SAMPLE_PAYLOADS[d.task_types[0]] || '{}')
      }
    })
  }, [])

  const submit = async () => {
    setError('')
    setResult(null)
    setSubmitting(true)
    try {
      JSON.parse(payload)
    } catch {
      setError('Invalid JSON payload')
      setSubmitting(false)
      return
    }
    try {
      const res = await api.createJob({
        type,
        payload: JSON.parse(payload),
        priority,
        max_retries: maxRetries,
        timeout_secs: timeoutSecs,
        callback_url: callbackUrl || undefined,
      })
      setResult(`Job created: ${res.job_id}`)
    } catch (e: unknown) {
      setError(e instanceof Error ? e.message : 'Failed')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="space-y-6 max-w-2xl">
      <h1 className="text-2xl font-bold text-slate-100">Submit Job</h1>

      <div className="bg-slate-900 rounded-lg border border-slate-800 p-6 space-y-4">
        <div>
          <label className="block text-xs text-slate-400 mb-1">Task Type</label>
          <select
            value={type}
            onChange={(e) => {
              setType(e.target.value)
              setPayload(SAMPLE_PAYLOADS[e.target.value] || '{}')
            }}
            className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
          >
            {taskTypes.map((t) => <option key={t} value={t}>{t}</option>)}
          </select>
        </div>

        <div className="grid grid-cols-3 gap-4">
          <div>
            <label className="block text-xs text-slate-400 mb-1">Priority</label>
            <select
              value={priority}
              onChange={(e) => setPriority(e.target.value)}
              className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
            >
              <option value="low">Low</option>
              <option value="normal">Normal</option>
              <option value="high">High</option>
            </select>
          </div>
          <div>
            <label className="block text-xs text-slate-400 mb-1">Max Retries</label>
            <input
              type="number"
              value={maxRetries}
              onChange={(e) => setMaxRetries(Number(e.target.value))}
              className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
            />
          </div>
          <div>
            <label className="block text-xs text-slate-400 mb-1">Timeout (s)</label>
            <input
              type="number"
              value={timeoutSecs}
              onChange={(e) => setTimeoutSecs(Number(e.target.value))}
              className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
            />
          </div>
        </div>

        <div>
          <label className="block text-xs text-slate-400 mb-1">Callback URL (optional)</label>
          <input
            type="url"
            value={callbackUrl}
            onChange={(e) => setCallbackUrl(e.target.value)}
            placeholder="https://..."
            className="w-full bg-slate-800 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200"
          />
        </div>

        <div>
          <label className="block text-xs text-slate-400 mb-1">Payload (JSON)</label>
          <textarea
            value={payload}
            onChange={(e) => setPayload(e.target.value)}
            rows={6}
            className="w-full bg-slate-950 border border-slate-700 rounded px-3 py-2 text-sm text-slate-200 font-mono"
          />
        </div>

        <button
          onClick={submit}
          disabled={submitting}
          className="px-4 py-2 bg-sky-500 hover:bg-sky-600 text-white rounded text-sm font-medium disabled:opacity-50 transition-colors"
        >
          {submitting ? 'Submitting...' : 'Submit Job'}
        </button>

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
