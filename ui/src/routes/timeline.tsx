import { createFileRoute } from '@tanstack/react-router'
import { Layout } from '../components/Layout'
import { StreamTimeline } from '../components/stream/StreamTimeline'

export const Route = createFileRoute('/timeline')({
  component: StreamPage,
})

/** Many recorded topics on one timeline; the source, lanes, chips and selection live in the URL. */
function StreamPage() {
  return (
    <Layout>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 'var(--space-3)', height: 'calc(100vh - 96px)', minHeight: 0 }}>
        <h1 className="type-h2" style={{ margin: 0 }}>Timeline</h1>
        <div style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
          <StreamTimeline initialSource={null} defaultLanesBy="topic" />
        </div>
      </div>
    </Layout>
  )
}
