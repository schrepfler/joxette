import { createFileRoute, Link, useNavigate } from '@tanstack/react-router'
import { useQuery } from '@tanstack/react-query'
import { entitiesApi } from '../../api/client'
import { Layout } from '../../components/Layout'
import { LoadingSpinner } from '../../components/LoadingSpinner'
import { ErrorMessage } from '../../components/ErrorMessage'
import { StreamEditor } from '../../components/sol-editor/StreamEditor'

export const Route = createFileRoute('/streams/new')({
  validateSearch: (search: Record<string, unknown>): { entityType?: string } =>
    typeof search.entityType === 'string' && search.entityType !== '' ? { entityType: search.entityType } : {},
  component: NewStreamPage,
})

function NewStreamPage() {
  const { entityType } = Route.useSearch()
  return (
    <Layout>
      <div style={{ display: 'flex', alignItems: 'center', gap: 10, padding: 'var(--space-3) 0' }}>
        <Link to="/streams" style={{ fontSize: 13, color: 'var(--accent)', textDecoration: 'none' }}>← Streams</Link>
        <span style={{ fontSize: 12, color: 'var(--ink-tertiary)' }}>/</span>
        <span style={{ fontSize: 14, fontWeight: 700, color: 'var(--ink-primary)' }}>New replay stream</span>
      </div>
      {entityType
        ? <StreamEditor key={entityType} entityType={entityType} stream={null} />
        : <EntityTypePicker />}
    </Layout>
  )
}

function EntityTypePicker() {
  const navigate = useNavigate()
  const types = useQuery({ queryKey: ['entities'], queryFn: () => entitiesApi.list() })
  if (types.isLoading) return <LoadingSpinner />
  if (types.error) return <ErrorMessage message={(types.error as Error).message} />
  const names = (types.data ?? []).map((t) => t.entityType)
  return (
    <label style={{ display: 'grid', gap: 4, maxWidth: 320 }}>
      <span>Entity type</span>
      <select aria-label="Entity type" defaultValue=""
        onChange={(e) => { if (e.target.value) void navigate({ to: '/streams/new', search: { entityType: e.target.value } }) }}>
        <option value="" disabled>{names.length ? 'Pick an entity type' : 'No entity types configured'}</option>
        {names.map((n) => <option key={n} value={n}>{n}</option>)}
      </select>
    </label>
  )
}
