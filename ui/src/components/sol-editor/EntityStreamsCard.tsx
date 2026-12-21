// The entity-type page's SOL view: start a replay stream for this type, or open one of its streams.
import { Link } from '@tanstack/react-router'
import { useQuery } from '@tanstack/react-query'
import { streamsApi } from '../../api/client'

const hint = { fontSize: 12, color: 'var(--ink-secondary)' } as const

export function EntityStreamsCard({ entityType }: { entityType: string }) {
  const streams = useQuery({ queryKey: ['streams', 'entity-type', entityType], queryFn: () => streamsApi.list(entityType) })
  const withSol = (streams.data ?? []).filter((s) => s.sol)
  return (
    <div style={{ display: 'grid', gap: 12 }} data-testid="entity-streams-card">
      <p style={{ ...hint, margin: 0 }}>
        Shape and replay {entityType} sequences in the stream editor: write SOL, see the sequences it matches, save it as a stream.
      </p>
      <div>
        <Link to="/streams/new" search={{ entityType }}
          style={{ display: 'inline-block', padding: '4px 12px', border: '1px solid var(--rule)', color: 'var(--ink-primary)', textDecoration: 'none', fontSize: 13 }}>
          New replay stream
        </Link>
      </div>
      {streams.isLoading && <span style={hint}>Loading streams…</span>}
      {streams.error && <span role="alert" style={{ ...hint, color: 'var(--signal-error-ink)' }}>{(streams.error as Error).message}</span>}
      {streams.data && withSol.length === 0 && <span style={hint}>{`No SOL streams for ${entityType} yet.`}</span>}
      {withSol.length > 0 && (
        <ul style={{ margin: 0, padding: 0, listStyle: 'none', display: 'grid', gap: 4 }}>
          {withSol.map((s) => (
            <li key={s.id}>
              <Link to="/streams/$streamId/edit" params={{ streamId: s.id }} style={{ color: 'var(--accent)' }}>{s.name}</Link>
              <code style={{ ...hint, marginLeft: 8, fontFamily: 'var(--font-mono)' }}>{s.id}</code>
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}
