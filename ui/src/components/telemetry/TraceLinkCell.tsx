import { Link } from '@tanstack/react-router'

export function TraceLinkCell({ traceId }: { traceId: string | null }) {
  if (!traceId) return <span style={{ color: 'var(--ink-tertiary)' }}>—</span>
  return (
    <Link to="/traces/$traceId" params={{ traceId }} style={{ fontFamily: 'var(--font-mono)', fontSize: 12 }}>
      {traceId.slice(0, 8)}…
    </Link>
  )
}
