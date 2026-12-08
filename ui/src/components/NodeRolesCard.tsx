import type { HealthStatus } from '../api/client'
import { cardStyle } from '../styles/shared'

/**
 * This node's roles and whether some node in the cluster can run compaction, from GET /health.
 * The roles are local; the availability badge is cluster-level (a replay pod in a healthy tiered
 * release shows "replay" plus "compaction node available").
 */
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
            <span
              className="jx-badge jx-badge-success"
              title="Some node in the cluster has the 'compaction' role."
            >
              compaction node available
            </span>
          ) : (
            <span
              className="jx-badge jx-badge-warn"
              title="No node in the cluster has the 'compaction' role: scheduled compaction and retention do not run."
            >
              no compaction node
            </span>
          )
        )}
      </div>
    </div>
  )
}
