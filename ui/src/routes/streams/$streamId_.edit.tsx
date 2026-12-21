import { createFileRoute, Link } from '@tanstack/react-router'
import { useQuery } from '@tanstack/react-query'
import { streamsApi } from '../../api/client'
import { Layout } from '../../components/Layout'
import { LoadingSpinner } from '../../components/LoadingSpinner'
import { ErrorMessage } from '../../components/ErrorMessage'
import { StreamEditor } from '../../components/sol-editor/StreamEditor'

export const Route = createFileRoute('/streams/$streamId_/edit')({
  component: EditStreamPage,
})

function EditStreamPage() {
  const { streamId } = Route.useParams()
  // staleTime: a background refetch must not replace the editor's stream while it is open.
  const stream = useQuery({ queryKey: ['streams', streamId], queryFn: () => streamsApi.get(streamId), staleTime: Infinity })
  return (
    <Layout>
      <div style={{ display: 'flex', alignItems: 'center', gap: 10, padding: 'var(--space-3) 0' }}>
        <Link to="/streams/$streamId" params={{ streamId }} style={{ fontSize: 13, color: 'var(--accent)', textDecoration: 'none' }}>
          ← {streamId}
        </Link>
        <span style={{ fontSize: 12, color: 'var(--ink-tertiary)' }}>/</span>
        <span style={{ fontSize: 14, fontWeight: 700, color: 'var(--ink-primary)' }}>Edit</span>
      </div>
      {stream.isLoading && <LoadingSpinner />}
      {stream.error && <ErrorMessage message={(stream.error as Error).message} />}
      {stream.data && <StreamEditor key={stream.data.id} entityType={stream.data.entityType} stream={stream.data} />}
    </Layout>
  )
}
