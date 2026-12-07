import { createFileRoute, Link } from '@tanstack/react-router'
import { useMemo } from 'react'
import type { StreamSource } from '../../../api/streamTimeline'
import { Layout } from '../../../components/Layout'
import { StreamTimeline } from '../../../components/stream/StreamTimeline'

// A static segment: TanStack Router ranks it above `$entityId`, so an entity whose id is literally
// `timeline` cannot be reached at /entities/<type>/timeline (a documented limit).
export const Route = createFileRoute('/entities/$entityType/timeline')({
  component: EntityTypeTimelinePage,
})

function EntityTypeTimelinePage() {
  const { entityType } = Route.useParams()
  const source = useMemo<StreamSource>(() => ({ kind: 'entityType', type: entityType }), [entityType])
  return (
    <Layout>
      <div style={{ display: 'flex', flexDirection: 'column', height: 'calc(100vh - 80px)', minHeight: 0 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10, padding: 'var(--space-3) 0', flexShrink: 0 }}>
          <Link to="/entities/$entityType" params={{ entityType }} style={{ fontSize: 13, color: 'var(--accent)', textDecoration: 'none' }}>
            ← {entityType}
          </Link>
          <span style={{ fontSize: 12, color: 'var(--ink-tertiary)' }}>/</span>
          <span style={{ fontSize: 14, fontWeight: 700, color: 'var(--ink-primary)' }}>Timeline · all {entityType}</span>
        </div>
        <div style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
          {/* No summary panel: there is none for a whole type. */}
          <StreamTimeline initialSource={source} defaultLanesBy={`entity:${entityType}`} lockSource />
        </div>
      </div>
    </Layout>
  )
}
