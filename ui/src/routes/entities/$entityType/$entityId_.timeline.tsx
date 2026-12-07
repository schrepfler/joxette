import { createFileRoute, Link } from '@tanstack/react-router'
import { Layout } from '../../../components/Layout'
import { EntityTimeline } from '../../../components/stream/DatasetTimelines'

export const Route = createFileRoute('/entities/$entityType/$entityId_/timeline')({
  component: EntityTimelinePage,
})

function EntityTimelinePage() {
  const { entityType, entityId } = Route.useParams()
  return (
    <Layout>
      <div style={{ display: 'flex', flexDirection: 'column', height: 'calc(100vh - 80px)', minHeight: 0 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10, padding: 'var(--space-3) 0', flexShrink: 0 }}>
          <Link to="/entities/$entityType/$entityId" params={{ entityType, entityId }}
            style={{ fontSize: 13, color: 'var(--accent)', textDecoration: 'none' }}>
            ← {entityType} / {entityId}
          </Link>
          <span style={{ fontSize: 12, color: 'var(--ink-tertiary)' }}>/</span>
          <span style={{ fontSize: 14, fontWeight: 700, color: 'var(--ink-primary)' }}>Timeline</span>
        </div>
        <div style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
          <EntityTimeline entityType={entityType} entityId={entityId} />
        </div>
      </div>
    </Layout>
  )
}
