const colors: Record<string, string> = {
  queued: 'bg-yellow-500/20 text-yellow-400',
  processing: 'bg-blue-500/20 text-blue-400',
  completed: 'bg-emerald-500/20 text-emerald-400',
  failed: 'bg-red-500/20 text-red-400',
  dead: 'bg-slate-500/20 text-slate-400',
  completed_with_errors: 'bg-amber-500/20 text-amber-400',
}

export default function StatusBadge({ status }: { status: string }) {
  return (
    <span className={`px-2 py-0.5 rounded text-xs font-medium ${colors[status] || 'bg-slate-700 text-slate-300'}`}>
      {status}
    </span>
  )
}
