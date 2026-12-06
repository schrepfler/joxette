import { Link } from '@tanstack/react-router'

export function TraceLinkCell({ traceId, title }: { traceId: string | null; title?: string }) {
  if (!traceId) return <span title={title} style={{ color: 'var(--ink-tertiary)' }}>—</span>
  return (
    <Link to="/traces/$traceId" params={{ traceId }} style={{ fontFamily: 'var(--font-mono)', fontSize: 12 }}>
      {traceId.slice(0, 8)}…
    </Link>
  )
}
