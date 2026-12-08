import type { HealthStatus } from '../api/client'
import { cardStyle } from '../styles/shared'

/** This node's roles and whether a compaction node is available, from GET /health. */
export function NodeRolesCard({ health }: { health: Pick<HealthStatus, 'roles' | 'compactionNodeAvailable'> }) {
  // Older servers don't send these fields.
  if (health.roles === undefined && health.compactionNodeAvailable === undefined) return null
  return (
    <div style={{ ...cardStyle, marginBottom: 24 }}>
      <h3 style={{ margin: '0 0 12px', fontSize: 'var(--type-h4-size)', fontWeight: 600 }}>Node Roles</h3>
      <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
        {(health.roles ?? []).map(r => (
          <span key={r} className="jx-badge jx-badge-default">{r}</span>
        ))}
        {health.compactionNodeAvailable !== undefined && (
          health.compactionNodeAvailable ? (
            <span className="jx-badge jx-badge-success">compaction node available</span>
          ) : (
            <span
              className="jx-badge jx-badge-warn"
              title="No node with the 'compaction' role is available: scheduled compaction does not run and POST /compaction/trigger answers 503."
            >
              no compaction node
            </span>
          )
        )}
      </div>
    </div>
  )
}
