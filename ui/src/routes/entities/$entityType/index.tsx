import { createFileRoute, useNavigate, Link } from '@tanstack/react-router'
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query'
import {
  useTable,
  tableFeatures,
  flexRender,
  createColumnHelper,
} from '@tanstack/react-table'
import { useForm } from '@tanstack/react-form'
import { useState, useMemo } from 'react'
import {
  entitiesApi,
  cassettesApi,
  compactionApi,
  type EntitySourceConfig,
  type MatcherConfig,
  type EntityInfo,
  type EntitySortBy,
  type AddSourceRequest,
  type AddEntityMatcherRequest,
  type ReplaceMatcherEntry,
} from '../../../api/client'
import { Layout } from '../../../components/Layout'
import { LoadingSpinner } from '../../../components/LoadingSpinner'
import { ErrorMessage } from '../../../components/ErrorMessage'
import { ConfirmDialog } from '../../../components/ConfirmDialog'
import { TruncateDialog } from '../../../components/TruncateDialog'
import { ModalDialog } from '../../../components/ModalDialog'
import { useToast } from '../../../components/Toast'
import { useDebounce } from '../../../hooks/useDebounce'
import { FieldCombobox } from '../../../components/transforms/PredicateBuilder'
import { ViewModeBar } from '../../../components/ViewModeBar'
import { SequenceBarcodeView, BarcodeLegend, NumericLegend, BarcodeXModeToggle, buildTagMap, buildNumericDomain, tagColor, extractNumeric, type BarcodeRow, type BarcodeXMode } from '../../../components/SequenceBarcodeView'
import { SunburstChart } from '../../../components/SunburstChart'
import { SunburstDistributionPanel } from '../../../components/SunburstDistributionPanel'
import { SolEditor } from '../../../components/SolEditor'
import { SolExplorerPanel } from '../../../components/SolExplorerPanel'
import { useQueries } from '@tanstack/react-query'
import { fromEntries, matcherLabel, moveMatcher } from '../../../lib/matchers'

export const Route = createFileRoute('/entities/$entityType/')({
  component: EntityTypeDetailPage,
})

const features = tableFeatures({})
const entityColHelper = createColumnHelper<typeof features, EntityInfo>()

// ---- AddSourceModal ----

function AddSourceModal({ entityType, onClose }: { entityType: string; onClose: () => void }) {
  const fieldCtx = { mode: 'entity' as const, entityType }
  const qc = useQueryClient()
  const { addToast } = useToast()
  const [topic, setTopic] = useState('')
  const [mode, setMode] = useState('entity_only')
  const [matchers, setMatchers] = useState<MatcherConfig[]>([{ messageType: '', idSource: 'value', idExpression: '' }])

  const mutation = useMutation({
    mutationFn: (d: AddSourceRequest) => entitiesApi.addSource(entityType, d),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['entities', entityType, 'sources'] })
      addToast('Source added', 'success')
      onClose()
    },
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  function updateMatcher(i: number, patch: Partial<MatcherConfig>) {
    setMatchers(prev => prev.map((m, idx) => idx === i ? { ...m, ...patch } : m))
  }

  function handleSubmit(e: React.FormEvent) {
    e.preventDefault()
    const payload = matchers
      .filter(m => m.idExpression.trim())
      .map(m => ({ ...m, messageType: m.messageType?.trim() || null }))
    mutation.mutate({ topic, mode, matchers: payload })
  }

  return (
    <ModalDialog title="Add Source" onClose={onClose} style={{ minWidth: 560 }}>
      <form onSubmit={handleSubmit}>
          <div style={fieldWrap}>
            <label style={labelStyle}>Topic *</label>
            <input style={inputStyleFull} value={topic} onChange={e => setTopic(e.target.value)} required />
          </div>
          <div style={fieldWrap}>
            <label style={labelStyle}>Mode</label>
            <select style={inputStyleFull} value={mode} onChange={e => setMode(e.target.value)}>
              <option value="entity_only">entity_only</option>
              <option value="both">both</option>
            </select>
          </div>
          <div style={{ marginBottom: '0.75rem' }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '0.4rem' }}>
              <label style={labelStyle}>Matchers</label>
              <button
                type="button"
                onClick={() => setMatchers(prev => [...prev, { messageType: '', idSource: 'value', idExpression: '' }])}
                style={{ ...secondaryBtnStyle, fontSize: 12, padding: '0.2rem 0.6rem' }}
              >+ Add Matcher</button>
            </div>
            <div style={{ display: 'grid', gridTemplateColumns: '140px 90px 1fr 28px', gap: '4px 6px', marginBottom: 4, paddingBottom: 4, borderBottom: '1px solid #e2e8f0' }}>
              <span style={{ fontSize: 11, color: '#718096', fontWeight: 600 }} title="Identifies the message shape this matcher handles. Also written as the entity row's message type.">Name</span>
              <span style={{ fontSize: 11, color: '#718096', fontWeight: 600 }}>Source</span>
              <span style={{ fontSize: 11, color: '#718096', fontWeight: 600 }}>Expression *</span>
              <span />
            </div>
            {matchers.map((m, i) => (
              <div key={i} style={{ display: 'grid', gridTemplateColumns: '140px 90px 1fr 28px', gap: '4px 6px', marginBottom: 6, alignItems: 'center' }}>
                <input
                  style={{ ...inputStyleFull, fontSize: 13 }}
                  placeholder="optional"
                  aria-label={`Matcher ${i + 1} name`}
                  value={m.messageType ?? ''}
                  onChange={e => updateMatcher(i, { messageType: e.target.value })}
                />
                <select style={{ ...inputStyleFull, fontSize: 13 }} value={m.idSource} onChange={e => updateMatcher(i, { idSource: e.target.value })}>
                  <option value="value">value</option>
                  <option value="key">key</option>
                  <option value="header">header</option>
                </select>
                <FieldCombobox
                  fieldValue={m.idExpression}
                  onChange={v => updateMatcher(i, { idExpression: v })}
                  fieldContext={fieldCtx}
                />
                <button
                  type="button"
                  onClick={() => setMatchers(prev => prev.filter((_, idx) => idx !== i))}
                  disabled={matchers.length === 1}
                  style={{ ...dangerBtnSmall, opacity: matchers.length === 1 ? 0.4 : 1, width: 24, padding: 0, textAlign: 'center' }}
                >✕</button>
              </div>
            ))}
          </div>
          <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end', marginTop: '0.5rem' }}>
            <button type="button" onClick={onClose} style={cancelBtnStyle}>Cancel</button>
            <button type="submit" disabled={mutation.isPending} style={primaryBtnStyle}>{mutation.isPending ? 'Adding…' : 'Add'}</button>
          </div>
        </form>
    </ModalDialog>
  )
}

// ---- SourceCard ----

function SourceCard({
  entityType,
  source,
  onDeleteSource,
}: {
  entityType: string
  source: EntitySourceConfig
  onDeleteSource: (topic: string) => void
}) {
  const fieldCtx = { mode: 'entity' as const, entityType }
  const qc = useQueryClient()
  const { addToast } = useToast()
  const [showAddMatcher, setShowAddMatcher] = useState(false)
  const [confirmDeleteMatcher, setConfirmDeleteMatcher] = useState<MatcherConfig | null>(null)
  const sourcesKey = ['entities', entityType, 'sources']
  const invalidate = () => void qc.invalidateQueries({ queryKey: sourcesKey })

  const addMatcherMutation = useMutation({
    mutationFn: (body: AddEntityMatcherRequest) => entitiesApi.addMatcher(entityType, source.topic, body),
    onSuccess: () => {
      invalidate()
      addToast('Matcher added', 'success')
      setShowAddMatcher(false)
      matcherForm.reset()
    },
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  const deleteMatcherMutation = useMutation({
    mutationFn: (id: number) => entitiesApi.deleteMatcher(entityType, source.topic, id),
    onSuccess: () => {
      invalidate()
      addToast('Matcher deleted', 'success')
    },
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  // Reorder sends the whole ordered id list (PUT …/matchers); the new order shows at once and rolls back on error.
  const reorderMutation = useMutation({
    mutationFn: (entries: ReplaceMatcherEntry[]) => entitiesApi.replaceMatchers(entityType, source.topic, entries),
    onMutate: async (entries) => {
      await qc.cancelQueries({ queryKey: sourcesKey })
      const previous = qc.getQueryData<EntitySourceConfig[]>(sourcesKey)
      qc.setQueryData<EntitySourceConfig[]>(sourcesKey, old =>
        old?.map(s => s.topic === source.topic ? { ...s, matchers: fromEntries(entries) } : s))
      return { previous }
    },
    onError: (e: Error, _entries, ctx) => {
      if (ctx?.previous) qc.setQueryData(sourcesKey, ctx.previous)
      addToast(e.message, 'error')
    },
    onSettled: invalidate,
  })

  // Buttons stay enabled while a reorder is in flight (disabling would drop keyboard focus); extra presses are ignored.
  function move(index: number, delta: -1 | 1) {
    if (reorderMutation.isPending) return
    const entries = moveMatcher(source.matchers, index, delta)
    if (entries) reorderMutation.mutate(entries)
  }

  const matcherForm = useForm({
    defaultValues: { messageType: '', idSource: 'value', idExpression: '' },
    onSubmit: async ({ value }) => {
      addMatcherMutation.mutate({
        messageType: value.messageType.trim() || undefined,
        idSource: value.idSource,
        idExpression: value.idExpression.trim(),
      })
    },
  })

  return (
    <div style={sourceCardStyle}>
      {/* Source header */}
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '0.6rem' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
          <span style={{ fontWeight: 600, fontSize: 14 }}>{source.topic}</span>
          <span style={modeBadgeStyle(source.mode)}>{source.mode}</span>
        </div>
        <button style={dangerBtnSmall} onClick={() => onDeleteSource(source.topic)}>Delete Source</button>
      </div>

      {/* Matchers */}
      <div>
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '0.35rem' }}>
          <span style={{ fontSize: 11, fontWeight: 700, color: '#718096', textTransform: 'uppercase', letterSpacing: 0.5 }}>Matchers</span>
          {!showAddMatcher && (
            <button style={secondaryBtnSmall} onClick={() => setShowAddMatcher(true)}>+ Add Matcher</button>
          )}
        </div>

        {source.matchers.length === 0 && !showAddMatcher && (
          <p style={{ fontSize: 12, color: '#a0aec0', margin: '0 0 0.4rem' }}>No matchers — entity IDs cannot be extracted from this source.</p>
        )}

        {source.matchers.length > 0 && (
          <table aria-label="Entity ID matchers for this source" style={{ ...tableStyle, marginBottom: '0.5rem' }}>
            <thead>
              <tr>
                <th style={{ ...thStyle, width: 32 }}>#</th>
                <th style={thStyle}>Name</th>
                <th style={thStyle}>ID Source</th>
                <th style={thStyle}>ID Expression</th>
                <th style={{ ...thStyle, width: 132 }}>Actions</th>
              </tr>
            </thead>
            <tbody>
              {source.matchers.map((m, i) => (
                <tr key={m.id ?? `${i}-${m.idSource}-${m.idExpression}`}>
                  <td style={tdStyle}>{i + 1}</td>
                  <td style={tdStyle}><code style={monoStyle}>{matcherLabel(m)}</code></td>
                  <td style={tdStyle}>{m.idSource}</td>
                  <td style={tdStyle}><code style={monoStyle}>{m.idExpression}</code></td>
                  <td style={{ ...tdStyle, display: 'flex', gap: 4 }}>
                    <button style={secondaryBtnSmall} aria-label={`Move matcher ${i + 1} up`} disabled={i === 0} aria-busy={reorderMutation.isPending} onClick={() => move(i, -1)}>↑</button>
                    <button style={secondaryBtnSmall} aria-label={`Move matcher ${i + 1} down`} disabled={i === source.matchers.length - 1} aria-busy={reorderMutation.isPending} onClick={() => move(i, 1)}>↓</button>
                    <button style={dangerBtnSmall} aria-label={`Delete matcher ${matcherLabel(m)}`} disabled={m.id == null} onClick={() => setConfirmDeleteMatcher(m)}>Delete</button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}

        {showAddMatcher && (
          <form
            onSubmit={e => { e.preventDefault(); void matcherForm.handleSubmit() }}
            style={addMatcherFormStyle}
          >
            <matcherForm.Field name="messageType">
              {(f) => (
                <div>
                  <label htmlFor={`matcher-name-${source.topic}`} style={{ ...labelStyle, marginBottom: 3 }}>Name</label>
                  <input
                    id={`matcher-name-${source.topic}`}
                    style={{ ...inputStyle, width: 190 }}
                    placeholder="optional, e.g. marketSet shape"
                    value={f.state.value}
                    onChange={e => f.handleChange(e.target.value)}
                    aria-describedby={`matcher-name-hint-${source.topic}`}
                  />
                  <div id={`matcher-name-hint-${source.topic}`} style={{ fontSize: 11, color: '#718096', marginTop: 3, maxWidth: 260 }}>
                    Identifies the message shape this matcher handles. Also written as the entity row's message type; unnamed matchers keep the general row's label.
                  </div>
                </div>
              )}
            </matcherForm.Field>
            <matcherForm.Field name="idSource">
              {(f) => (
                <div>
                  <label style={{ ...labelStyle, marginBottom: 3 }}>ID Source</label>
                  <select style={{ ...inputStyle, width: 100 }} value={f.state.value} onChange={e => f.handleChange(e.target.value)}>
                    <option value="value">value</option>
                    <option value="key">key</option>
                    <option value="header">header</option>
                  </select>
                </div>
              )}
            </matcherForm.Field>
            <matcherForm.Field name="idExpression">
              {(f) => (
                <div>
                  <label style={{ ...labelStyle, marginBottom: 3 }}>ID Expression *</label>
                  <FieldCombobox
                    fieldValue={f.state.value}
                    onChange={v => f.handleChange(v)}
                    fieldContext={fieldCtx}
                  />
                </div>
              )}
            </matcherForm.Field>
            <div style={{ display: 'flex', gap: 6, alignSelf: 'flex-end' }}>
              <button type="submit" disabled={addMatcherMutation.isPending} style={{ ...primaryBtnStyle, padding: '0.4rem 0.8rem' }}>
                {addMatcherMutation.isPending ? 'Adding…' : 'Add'}
              </button>
              <button type="button" style={{ ...cancelBtnStyle, padding: '0.4rem 0.8rem' }} onClick={() => { setShowAddMatcher(false); matcherForm.reset() }}>
                Cancel
              </button>
            </div>
          </form>
        )}
      </div>

      {confirmDeleteMatcher && (
        <ConfirmDialog
          message={`Delete matcher ${matcherLabel(confirmDeleteMatcher)} from ${source.topic}?`}
          onConfirm={() => { if (confirmDeleteMatcher.id != null) deleteMatcherMutation.mutate(confirmDeleteMatcher.id); setConfirmDeleteMatcher(null) }}
          onCancel={() => setConfirmDeleteMatcher(null)}
        />
      )}
    </div>
  )
}

// ---- Main page ----

function EntityTypeDetailPage() {
  const { entityType } = Route.useParams()
  const navigate = useNavigate()
  const qc = useQueryClient()
  const { addToast } = useToast()
  const [showAddSource, setShowAddSource] = useState(false)
  const [confirmDeleteSource, setConfirmDeleteSource] = useState<string | null>(null)
  const [showTruncateDialog, setShowTruncateDialog] = useState(false)
  const [knownEntitiesView, setKnownEntitiesView] = useState<'list' | 'barcode' | 'sunburst' | 'sol'>('list')
  const [searchRaw, setSearchRaw] = useState('')
  const search = useDebounce(searchRaw, 300)
  const [sortBy, setSortBy] = useState<EntitySortBy>('id')
  const [cursor, setCursor] = useState<string | undefined>()
  const [cursors, setCursors] = useState<string[]>([])

  const entityQuery = useQuery({ queryKey: ['entities', entityType], queryFn: () => entitiesApi.get(entityType) })
  const sourcesQuery = useQuery({ queryKey: ['entities', entityType, 'sources'], queryFn: () => entitiesApi.getSources(entityType) })

  const entitiesQuery = useQuery({
    queryKey: ['cassettes', 'entities', entityType, 'list', search, cursor, sortBy],
    queryFn: () =>
      search
        ? cassettesApi.searchEntities(entityType, { q: search, limit: 50, cursor, sortBy })
        : cassettesApi.listEntities(entityType, { limit: 50, cursor, sortBy }),
  })

  const updateMutation = useMutation({
    mutationFn: (buckets: number) => entitiesApi.update(entityType, { buckets }),
    onSuccess: () => { void qc.invalidateQueries({ queryKey: ['entities', entityType] }); addToast('Entity type updated', 'success') },
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  const retentionMutation = useMutation({
    mutationFn: (days: number) => entitiesApi.updateRetention(entityType, days),
    onSuccess: () => { void qc.invalidateQueries({ queryKey: ['entities', entityType] }); addToast('Retention updated', 'success') },
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  const deleteSourceMutation = useMutation({
    mutationFn: (topic: string) => entitiesApi.deleteSource(entityType, topic),
    onSuccess: () => { void qc.invalidateQueries({ queryKey: ['entities', entityType, 'sources'] }); addToast('Source deleted', 'success') },
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  const truncateMutation = useMutation({
    mutationFn: (before: string) => cassettesApi.truncateEntityType(entityType, before),
    onSuccess: (d) => { void qc.invalidateQueries({ queryKey: ['cassettes', 'entities', entityType] }); addToast(`Deleted ${d.deleted} records`, 'success') },
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  const compactMutation = useMutation({
    // Bare entity type name, no "entity:" prefix -- that prefix is only the
    // internal compaction-lock naming convention, not part of the /compaction
    // /trigger targets contract (see CompactionRun.targets()'s own schema
    // example). Sending it prefixed here previously crashed the whole
    // compaction run for every other entity type too.
    mutationFn: () => compactionApi.trigger({ targets: [entityType] }),
    onSuccess: () => addToast(`Compaction triggered for entity type "${entityType}"`, 'success'),
    onError: (e: Error) => addToast(e.message, 'error'),
  })

  const form = useForm({
    defaultValues: { buckets: String(entityQuery.data?.buckets ?? '') },
    onSubmit: async ({ value }) => updateMutation.mutate(Number(value.buckets)),
  })

  const retentionForm = useForm({
    defaultValues: { retentionDays: entityQuery.data?.retentionDays ?? 0 },
    onSubmit: async ({ value }) => retentionMutation.mutate(value.retentionDays),
  })

  const entityColumns = entityColHelper.columns([
    entityColHelper.accessor('entityId', { header: 'Entity ID' }),
    entityColHelper.accessor('messageCount', {
      header: 'Messages',
      cell: i => <span style={{ fontVariantNumeric: 'tabular-nums', fontFamily: 'var(--font-mono)', fontSize: 'var(--type-caption-size)' }}>{(i.getValue() ?? 0).toLocaleString()}</span>,
    }),
    entityColHelper.accessor('lastMessageType', {
      header: 'Last Type',
      cell: i => i.getValue()
        ? <span style={{ background: '#ebf8ff', border: '1px solid #bee3f8', borderRadius: 4, padding: '1px 6px', fontSize: 12, whiteSpace: 'nowrap', fontFamily: 'var(--font-mono)' }}>{i.getValue()}</span>
        : <span style={{ color: '#a0aec0' }}>—</span>,
    }),
    entityColHelper.accessor('lastSeen', {
      header: 'Last Active',
      cell: i => {
        const d = new Date(i.getValue())
        const diffMs = Date.now() - d.getTime()
        const diffH = diffMs / 3_600_000
        const label = diffH < 1 ? 'just now' : diffH < 24 ? `${Math.floor(diffH)}h ago` : diffH < 168 ? `${Math.floor(diffH / 24)}d ago` : d.toLocaleDateString()
        const color = diffH < 24 ? '#276749' : diffH < 168 ? '#744210' : '#718096'
        return <span style={{ fontSize: 12, color }}>{label}</span>
      },
    }),
    entityColHelper.accessor('sourceTopics', {
      header: 'Sources',
      cell: i => {
        const topics = i.getValue() ?? []
        return topics.length === 0
          ? <span style={{ color: '#a0aec0' }}>—</span>
          : <span style={{ fontSize: 11, color: '#4a5568' }}>{topics.join(', ')}</span>
      },
    }),
    entityColHelper.accessor('firstSeen', { header: 'First Seen', cell: i => <span style={{ fontSize: 12, color: '#718096' }}>{i.getValue().slice(0, 10)}</span> }),
  ])

  const entityTable = useTable({ features, data: entitiesQuery.data?.data ?? [], columns: entityColumns })

  function nextPage() {
    if (entitiesQuery.data?.nextCursor) {
      setCursors(prev => [...prev, cursor ?? ''])
      setCursor(entitiesQuery.data!.nextCursor)
    }
  }
  function prevPage() {
    const prev = cursors[cursors.length - 1]
    setCursors(c => c.slice(0, -1))
    setCursor(prev || undefined)
  }

  return (
    <Layout>
      {entityQuery.isLoading && <LoadingSpinner />}
      {entityQuery.error && <ErrorMessage message={(entityQuery.error as Error).message} />}
      {entityQuery.data && (
        <>
          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '1.5rem' }}>
            <h1 style={{ margin: 0, fontSize: 22, fontWeight: 700 }}>{entityType}</h1>
            <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
              <Link
                to="/entities/$entityType/timeline"
                params={{ entityType }}
                data-testid="btn-open-type-timeline"
                style={{ padding: '0.45rem 1rem', background: '#3182ce', color: '#fff', borderRadius: 4, fontSize: 14, textDecoration: 'none', fontWeight: 500 }}
              >
                <span aria-hidden="true">⏱</span> Timeline of all {entityType} entities
              </Link>
              <button
                data-testid="btn-compact-entity-type"
                aria-label={`Compact all "${entityType}" entities`}
                title={`Merges small Parquet files across the entire "${entityType}" entity type`}
                disabled={compactMutation.isPending}
                style={{ padding: '0.45rem 1rem', background: '#edf2f7', color: '#2d3748', border: '1px solid #cbd5e0', borderRadius: 4, cursor: compactMutation.isPending ? 'default' : 'pointer', fontSize: 14 }}
                onClick={() => compactMutation.mutate()}
              >
                {compactMutation.isPending ? 'Compacting…' : 'Compact Entities'}
              </button>
              <button style={{ ...primaryBtnStyle, background: '#e53e3e' }} onClick={() => setShowTruncateDialog(true)}>
                Truncate
              </button>
            </div>
          </div>

          {/* Edit form */}
          <div style={cardStyle}>
            <h3 style={cardTitle}>Edit Entity Type</h3>
            <form onSubmit={e => { e.preventDefault(); void form.handleSubmit() }} style={{ display: 'flex', gap: 12, alignItems: 'flex-end' }}>
              <form.Field name="buckets">
                {(f) => (
                  <div>
                    <label style={labelStyle}>Buckets</label>
                    <input type="number" style={{ ...inputStyle, width: 120 }} value={f.state.value} onChange={e => f.handleChange(e.target.value)} />
                  </div>
                )}
              </form.Field>
              <button type="submit" disabled={updateMutation.isPending} style={primaryBtnStyle}>Save</button>
            </form>
            <div style={{ borderTop: '1px solid #e2e8f0', marginTop: '0.75rem', paddingTop: '0.75rem' }}>
              <p style={{ margin: '0 0 0.5rem', fontSize: 13, color: '#718096' }}>
                {entityQuery.data.retentionDays
                  ? `Data retained for ${entityQuery.data.retentionDays} days`
                  : 'No retention limit (unlimited)'}
              </p>
              <form onSubmit={e => { e.preventDefault(); void retentionForm.handleSubmit() }} style={{ display: 'flex', gap: 12, alignItems: 'flex-end' }}>
                <retentionForm.Field name="retentionDays">
                  {(f) => (
                    <div>
                      <label style={labelStyle}>Retention (days, 0 = unlimited)</label>
                      <input
                        type="number" min="0"
                        style={{ ...inputStyle, width: 120 }}
                        value={f.state.value}
                        onChange={e => f.handleChange(Number(e.target.value))}
                      />
                    </div>
                  )}
                </retentionForm.Field>
                <button type="submit" disabled={retentionMutation.isPending} style={primaryBtnStyle}>
                  {retentionMutation.isPending ? 'Saving…' : 'Save'}
                </button>
              </form>
            </div>
          </div>

          {/* Sources */}
          <div style={{ ...cardStyle, marginTop: '1.5rem' }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '0.75rem' }}>
              <h3 style={{ margin: 0, fontSize: 15 }}>Sources</h3>
              <button style={primaryBtnStyle} onClick={() => setShowAddSource(true)}>+ Add Source</button>
            </div>
            {sourcesQuery.isLoading && <LoadingSpinner />}
            {!sourcesQuery.isLoading && (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                {(sourcesQuery.data ?? []).map(src => (
                  <SourceCard
                    key={src.topic}
                    entityType={entityType}
                    source={src}
                    onDeleteSource={setConfirmDeleteSource}
                  />
                ))}
                {(sourcesQuery.data ?? []).length === 0 && (
                  <p style={{ fontSize: 13, color: '#a0aec0', margin: 0 }}>No sources configured.</p>
                )}
              </div>
            )}
          </div>

          {/* Known entities */}
          <div style={{ ...cardStyle, marginTop: '1.5rem' }}>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: '0.75rem', flexWrap: 'wrap', gap: 8 }}>
              <h3 style={{ ...cardTitle, margin: 0 }}>Known Entities</h3>
              <ViewModeBar
                modes={[
                  { id: 'list',     label: 'List',     icon: '☰' },
                  { id: 'barcode',  label: 'Barcode',  icon: '▦' },
                  { id: 'sunburst', label: 'Sunburst', icon: '◎' },
                  { id: 'sol',      label: 'SOL',      icon: '⌥' },
                ]}
                active={knownEntitiesView}
                onChange={setKnownEntitiesView}
              />
            </div>
            {/* Sort controls — only shown in list view */}
            {knownEntitiesView === 'list' && (
              <div style={{ display: 'flex', alignItems: 'center', gap: 6, marginBottom: '0.5rem', flexWrap: 'wrap' }}>
                <span style={{ fontSize: 12, color: 'var(--ink-tertiary)', marginRight: 2 }}>Sort:</span>
                {([['id', 'A–Z'], ['lastActive', 'Last Active'], ['mostMessages', 'Most Messages']] as [EntitySortBy, string][]).map(([val, label]) => (
                  <button
                    key={val}
                    style={{
                      padding: '3px 10px',
                      fontSize: 12,
                      border: '1px solid var(--rule)',
                      borderRadius: 'var(--radius-sm)',
                      cursor: 'pointer',
                      background: sortBy === val ? 'var(--accent)' : 'transparent',
                      color: sortBy === val ? 'var(--accent-ink)' : 'var(--ink-secondary)',
                      fontFamily: 'var(--font-body)',
                    }}
                    onClick={() => { setSortBy(val); setCursor(undefined); setCursors([]) }}
                  >
                    {label}
                  </button>
                ))}
              </div>
            )}
            {knownEntitiesView !== 'sol' && (
              <input
                style={{ ...inputStyle, width: 280, marginBottom: '0.75rem' }}
                placeholder="Search entity ID…"
                value={searchRaw}
                onChange={e => { setSearchRaw(e.target.value); setCursor(undefined); setCursors([]) }}
              />
            )}
            {knownEntitiesView !== 'sol' && entitiesQuery.isLoading && <LoadingSpinner />}
            {knownEntitiesView !== 'sol' && entitiesQuery.error && <ErrorMessage message={(entitiesQuery.error as Error).message} />}
            {!entitiesQuery.isLoading && knownEntitiesView === 'list' && (
              <>
                <table aria-label="Known entities" style={tableStyle}>
                  <thead>
                    {entityTable.getHeaderGroups().map(hg => (
                      <tr key={hg.id}>{hg.headers.map(h => <th key={h.id} style={thStyle}>{flexRender(h.column.columnDef.header, h.getContext())}</th>)}</tr>
                    ))}
                  </thead>
                  <tbody>
                    {entityTable.getRowModel().rows.map(row => (
                      <tr
                        key={row.id}
                        style={{ cursor: 'pointer' }}
                        onClick={() => void navigate({ to: '/entities/$entityType/$entityId', params: { entityType, entityId: row.original.entityId } })}
                        onMouseEnter={e => (e.currentTarget.style.background = '#ebf8ff')}
                        onMouseLeave={e => (e.currentTarget.style.background = '')}
                      >
                        {row.getAllCells().map(cell => <td key={cell.id} style={tdStyle}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</td>)}
                      </tr>
                    ))}
                  </tbody>
                </table>
                <div style={{ display: 'flex', gap: 8, marginTop: '0.75rem', alignItems: 'center' }}>
                  <button style={secondaryBtnStyle} disabled={cursors.length === 0} onClick={prevPage}>← Prev</button>
                  <button style={secondaryBtnStyle} disabled={!entitiesQuery.data?.hasMore} onClick={nextPage}>Next →</button>
                  <span style={{ fontSize: 13, color: '#718096' }}>{entitiesQuery.data?.data.length ?? 0} results</span>
                </div>
              </>
            )}
            {!entitiesQuery.isLoading && knownEntitiesView === 'barcode' && (
              <MultiEntityBarcodePanel
                entityType={entityType}
                entityIds={(entitiesQuery.data?.data ?? []).map(e => e.entityId)}
              />
            )}
            {knownEntitiesView === 'sunburst' && (
              <SunburstPanel entityType={entityType} />
            )}
            {knownEntitiesView === 'sol' && (
              <SolExplorerPanel entityType={entityType} />
            )}
          </div>
        </>
      )}
      {showAddSource && <AddSourceModal entityType={entityType} onClose={() => setShowAddSource(false)} />}
      {confirmDeleteSource && (
        <ConfirmDialog
          message={`Delete source topic "${confirmDeleteSource}"?`}
          onConfirm={() => { deleteSourceMutation.mutate(confirmDeleteSource); setConfirmDeleteSource(null) }}
          onCancel={() => setConfirmDeleteSource(null)}
        />
      )}
      {showTruncateDialog && (
        <TruncateDialog
          label={`entity type "${entityType}"`}
          onConfirm={(before) => { truncateMutation.mutate(before); setShowTruncateDialog(false) }}
          onCancel={() => setShowTruncateDialog(false)}
        />
      )}
    </Layout>
  )
}

// ---- Styles ----

// ── Sunburst panel ────────────────────────────────────────────────────────────

function SunburstPanel({ entityType }: { entityType: string }) {
  const [maxSteps, setMaxSteps] = useState(7)
  const [maxEntities, setMaxEntities] = useState(200)
  const [solQueryRaw, setSolQueryRaw] = useState('')
  const [activeSolQuery, setActiveSolQuery] = useState('')
  const [distribution, setDistribution] = useState<{ nodeName: string; seqIds: string[] } | null>(null)

  const fieldsQuery = useQuery({
    queryKey: ['fields', 'entity', entityType],
    queryFn: () => cassettesApi.getEntityFields(entityType),
    staleTime: 300_000,
  })
  const eventNames = fieldsQuery.data ?? []

  const query = useQuery({
    queryKey: ['cassettes', 'entities', entityType, 'sunburst', { maxSteps, maxEntities, activeSolQuery }],
    queryFn: () => cassettesApi.buildSunburst(entityType, {
      maxSteps,
      maxEntities,
      solQuery: activeSolQuery || undefined,
    }),
    staleTime: 120_000,
  })

  function runQuery() {
    setActiveSolQuery(solQueryRaw.trim())
  }

  return (
    <div style={{ marginTop: 8 }}>
      {/* Controls row */}
      <div style={{ display: 'flex', gap: 16, alignItems: 'center', marginBottom: 8, flexWrap: 'wrap' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
          <label style={{ fontSize: 12, color: '#718096' }}>Max depth</label>
          <select
            value={maxSteps}
            onChange={e => setMaxSteps(Number(e.target.value))}
            style={{ fontSize: 13, padding: '2px 6px', border: '1px solid var(--rule)', borderRadius: 4 }}
          >
            {[4, 5, 6, 7, 8, 10].map(n => <option key={n} value={n}>{n}</option>)}
          </select>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
          <label style={{ fontSize: 12, color: '#718096' }}>Max entities</label>
          <select
            value={maxEntities}
            onChange={e => setMaxEntities(Number(e.target.value))}
            style={{ fontSize: 13, padding: '2px 6px', border: '1px solid var(--rule)', borderRadius: 4 }}
          >
            {[50, 100, 200, 500].map(n => <option key={n} value={n}>{n}</option>)}
          </select>
        </div>
        {query.isFetching && (
          <span style={{ fontSize: 12, color: 'var(--ink-tertiary)' }}>Building…</span>
        )}
      </div>

      {/* SOL pre-filter */}
      <div style={{
        display: 'flex', alignItems: 'center', gap: 8, marginBottom: 12,
        padding: '7px 10px',
        border: '1px solid var(--rule)',
        borderRadius: 'var(--radius-sm)',
        background: activeSolQuery ? 'color-mix(in oklab, var(--accent) 8%, transparent)' : 'var(--surface-raised)',
      }}>
        <span style={{ fontSize: 'var(--type-body-sm-size)', fontWeight: 600, color: 'var(--ink-secondary)', flexShrink: 0 }}>
          SOL filter
        </span>
        <div style={{ flex: 1 }}>
          <SolEditor
            value={solQueryRaw}
            onChange={setSolQueryRaw}
            onRun={runQuery}
            eventNames={eventNames}
            compact
            minHeight={28}
          />
        </div>
        <button
          style={{
            padding: '4px 10px',
            background: activeSolQuery ? 'var(--accent)' : 'transparent',
            color: activeSolQuery ? 'var(--accent-ink)' : 'var(--ink-secondary)',
            border: '1px solid var(--rule)',
            borderRadius: 'var(--radius-sm)', cursor: 'pointer',
            fontFamily: 'var(--font-body)', fontSize: 'var(--type-body-sm-size)',
            flexShrink: 0,
          }}
          onClick={runQuery}
          disabled={query.isFetching}
        >
          {query.isFetching ? '…' : 'Apply'}
        </button>
        {activeSolQuery && (
          <button
            style={{
              padding: '4px 8px',
              background: 'transparent', color: 'var(--ink-secondary)',
              border: '1px solid var(--rule)',
              borderRadius: 'var(--radius-sm)', cursor: 'pointer',
              fontFamily: 'var(--font-body)', fontSize: 'var(--type-body-sm-size)',
              flexShrink: 0,
            }}
            onClick={() => { setSolQueryRaw(''); setActiveSolQuery('') }}
          >
            ✕
          </button>
        )}
      </div>

      {activeSolQuery && query.data && (
        <div style={{ fontSize: 12, color: 'var(--ink-tertiary)', marginBottom: 8 }}>
          {query.data.totalSequences} sequence{query.data.totalSequences !== 1 ? 's' : ''} matched filter
        </div>
      )}

      {query.isLoading && <LoadingSpinner />}
      {query.error && <ErrorMessage message={(query.error as Error).message} />}
      {query.data && query.data.totalSequences === 0 && (
        <p style={{ fontSize: 13, color: '#a0aec0', margin: 0 }}>
          {activeSolQuery ? 'No sequences matched the SOL filter.' : 'No entity sequences available.'}
        </p>
      )}
      {query.data && query.data.totalSequences > 0 && (
        <SunburstChart
          data={query.data}
          diameter={520}
          maxSteps={maxSteps}
          onArcRightClick={(node, seqIds) => setDistribution({ nodeName: node.name, seqIds })}
        />
      )}

      {distribution && (
        <SunburstDistributionPanel
          entityType={entityType}
          nodeName={distribution.nodeName}
          seqIds={distribution.seqIds}
          onClose={() => setDistribution(null)}
        />
      )}
    </div>
  )
}

// ── Multi-entity barcode panel ────────────────────────────────────────────────

const IMPLICIT_TAGS = ['SEQ', 'PREFIX', 'MATCHED', 'SUFFIX']

function MultiEntityBarcodePanel({ entityType, entityIds }: { entityType: string; entityIds: string[] }) {
  const [solQuery, setSolQuery] = useState('')
  const [activeQuery, setActiveQuery] = useState('')
  const [colorMode, setColorMode] = useState<'type' | 'tag' | 'numeric'>('type')
  const [numericFieldRaw, setNumericFieldRaw] = useState('')
  const [xMode, setXMode] = useState<BarcodeXMode>('time')
  const [activeNumericField, setActiveNumericField] = useState('')

  const fieldsQuery = useQuery({
    queryKey: ['fields', 'entity', entityType],
    queryFn: () => cassettesApi.getEntityFields(entityType),
    staleTime: 300_000,
  })
  const eventNames = fieldsQuery.data ?? []

  const ids = entityIds.slice(0, 20)

  const recordResults = useQueries({
    queries: ids.map(id => ({
      queryKey: ['cassettes', 'entities', entityType, id, 'records', { limit: 200 }],
      queryFn: () => cassettesApi.getEntityRecords(entityType, id, { limit: 200, order: 'asc' as const }),
      staleTime: 60_000,
    })),
  })

  const solResults = useQueries({
    queries: ids.map(id => ({
      queryKey: ['sol', 'entity', entityType, id, activeQuery],
      queryFn: () => activeQuery ? cassettesApi.solMatchEntity(entityType, id, activeQuery) : Promise.resolve(null),
      staleTime: 120_000,
      enabled: !!activeQuery,
    })),
  })

  const loadingRecords = recordResults.some(r => r.isLoading)
  const loadingSol     = solResults.some(r => r.isLoading)
  const solErrorCount  = solResults.filter(r => r.isError).length
  // Collect the first distinct SOL error message to show to the user
  const firstSolError  = solResults.find(r => r.isError)?.error as Error | undefined

  const baseRows: BarcodeRow[] = recordResults
    .map((r, i) => ({ entityId: ids[i], records: r.data?.data ?? [] }))
    .filter(row => row.records.length > 0)

  // Attach tag maps when a SOL query has run (stable reference via index alignment)
  const rowsWithTags: BarcodeRow[] = useMemo(() => baseRows.map((row, i) => {
    const sol = solResults[i]?.data
    if (!sol || !sol.tags || Object.keys(sol.tags).length === 0) return row
    return { ...row, tagMap: buildTagMap(sol.tags) }
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }), [solResults, baseRows.length, activeQuery])

  // Attach numeric values when a field path is active
  const rows: BarcodeRow[] = useMemo(() => activeNumericField
    ? rowsWithTags.map(row => ({
        ...row,
        numericValues: new Map(
          row.records
            .map((rec, idx) => [idx, extractNumeric(rec.value ?? null, activeNumericField)] as [number, number | null])
            .filter((entry): entry is [number, number] => entry[1] != null)
        ),
      }))
    : rowsWithTags,
  // eslint-disable-next-line react-hooks/exhaustive-deps
  [rowsWithTags, activeNumericField])

  const allTypes = [...new Set(rows.flatMap(r => r.records.map(ev => ev.messageType).filter(Boolean) as string[]))]

  const [numMin, numMax] = useMemo(
    () => activeNumericField ? buildNumericDomain(rows) : [0, 0] as [number, number],
    [rows, activeNumericField],
  )

  // Collect active tag names for legend
  const activeTags = activeQuery
    ? [...new Set(rows.flatMap(r => r.tagMap ? [...r.tagMap.values()] : []))]
        .sort((a, b) => {
          const ai = IMPLICIT_TAGS.indexOf(a), bi = IMPLICIT_TAGS.indexOf(b)
          if (ai >= 0 && bi >= 0) return ai - bi
          if (ai >= 0) return -1
          if (bi >= 0) return 1
          return a.localeCompare(b)
        })
    : []

  if (loadingRecords) return <LoadingSpinner />
  if (rows.length === 0) return <p style={{ fontSize: 13, color: '#a0aec0', margin: 0 }}>No event data available.</p>

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 0, border: '1px solid var(--rule)', borderRadius: 'var(--radius-sm)', overflow: 'hidden', marginTop: 8 }}>

      {/* SOL query strip */}
      <div style={{ padding: '8px 12px', borderBottom: '1px solid var(--rule)', background: 'var(--surface-raised)', display: 'flex', flexDirection: 'column', gap: 6 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
          <span style={{ fontSize: 'var(--type-body-sm-size)', fontWeight: 600, color: 'var(--ink-secondary)', flexShrink: 0 }}>SOL overlay</span>
          <div style={{ flex: 1 }}>
            <SolEditor
              value={solQuery}
              onChange={setSolQuery}
              onRun={() => { setActiveQuery(solQuery.trim()); if (solQuery.trim()) setColorMode('tag') }}
              eventNames={eventNames}
              compact
              minHeight={28}
            />
          </div>
          <button
            style={{
              padding: '5px 12px',
              background: 'var(--accent)', color: 'var(--accent-ink)',
              border: '1px solid var(--accent)',
              borderRadius: 'var(--radius-sm)', cursor: 'pointer',
              fontFamily: 'var(--font-body)', fontSize: 'var(--type-body-sm-size)', fontWeight: 500,
              flexShrink: 0,
            }}
            disabled={loadingSol}
            onClick={() => { setActiveQuery(solQuery.trim()); if (solQuery.trim()) setColorMode('tag') }}
          >
            {loadingSol ? 'Running…' : '▶ Run'}
          </button>
          {activeQuery && (
            <button
              style={{
                padding: '5px 10px',
                background: 'transparent', color: 'var(--ink-secondary)',
                border: '1px solid var(--rule)',
                borderRadius: 'var(--radius-sm)', cursor: 'pointer',
                fontFamily: 'var(--font-body)', fontSize: 'var(--type-body-sm-size)',
                flexShrink: 0,
              }}
              onClick={() => { setActiveQuery(''); setSolQuery(''); setColorMode('type') }}
            >
              ✕ Clear
            </button>
          )}
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
          <span style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)' }}>
            {activeQuery
              ? `Overlay active — ${rows.filter(r => r.tagMap && r.tagMap.size > 0).length}/${rows.length} entities matched`
              : 'Ctrl+Space for autocomplete · ⌘↵ to run · segments coloured by SOL tag'}
          </span>
          {solErrorCount > 0 && (
            <span
              style={{ fontSize: 'var(--type-caption-size)', color: 'var(--signal-error)', cursor: 'help' }}
              title={firstSolError?.message ?? 'SOL match failed'}
            >
              ⚠ {solErrorCount} entr{solErrorCount === 1 ? 'y' : 'ies'} failed — hover for details
            </span>
          )}
        </div>
      </div>

      {/* Numeric field strip */}
      <div style={{ padding: '8px 12px', borderBottom: '1px solid var(--rule)', background: 'var(--surface-raised)', display: 'flex', alignItems: 'center', gap: 8 }}>
        <span style={{ fontSize: 'var(--type-body-sm-size)', fontWeight: 600, color: 'var(--ink-secondary)', flexShrink: 0 }}>Colour by field</span>
        <input
          value={numericFieldRaw}
          onChange={e => setNumericFieldRaw(e.target.value)}
          placeholder="e.g. amount or order.total"
          autoComplete="off"
          autoCorrect="off"
          autoCapitalize="off"
          spellCheck={false}
          style={{
            flex: 1,
            padding: '4px 8px',
            border: '1px solid var(--rule)',
            borderRadius: 'var(--radius-xs)',
            fontFamily: 'var(--font-mono)',
            fontSize: 'var(--type-caption-size)',
            color: 'var(--ink-primary)',
            background: 'var(--surface-paper)',
          }}
          onKeyDown={e => {
            if (e.key === 'Enter') {
              const f = numericFieldRaw.trim()
              setActiveNumericField(f)
              if (f) setColorMode('numeric')
              else setColorMode(activeQuery ? 'tag' : 'type')
            }
          }}
        />
        <button
          style={{
            padding: '5px 12px',
            background: colorMode === 'numeric' ? 'var(--accent)' : 'transparent',
            color: colorMode === 'numeric' ? 'var(--accent-ink)' : 'var(--ink-secondary)',
            border: '1px solid var(--rule)',
            borderRadius: 'var(--radius-sm)', cursor: 'pointer',
            fontFamily: 'var(--font-body)', fontSize: 'var(--type-body-sm-size)',
            flexShrink: 0,
          }}
          onClick={() => {
            const f = numericFieldRaw.trim()
            setActiveNumericField(f)
            if (f) setColorMode('numeric')
            else setColorMode(activeQuery ? 'tag' : 'type')
          }}
        >
          Apply
        </button>
        {activeNumericField && (
          <button
            style={{
              padding: '5px 10px',
              background: 'transparent', color: 'var(--ink-secondary)',
              border: '1px solid var(--rule)',
              borderRadius: 'var(--radius-sm)', cursor: 'pointer',
              fontFamily: 'var(--font-body)', fontSize: 'var(--type-body-sm-size)',
              flexShrink: 0,
            }}
            onClick={() => { setActiveNumericField(''); setNumericFieldRaw(''); setColorMode(activeQuery ? 'tag' : 'type') }}
          >
            ✕
          </button>
        )}
      </div>

      {/* Legend + xMode toggle */}
      <div style={{ padding: '6px 12px', borderBottom: '1px solid var(--rule)', display: 'flex', alignItems: 'center', gap: 12 }}>
        <div style={{ flex: 1 }}>
        {colorMode === 'numeric' && activeNumericField ? (
          <NumericLegend min={numMin} max={numMax} field={activeNumericField} />
        ) : colorMode === 'tag' && activeTags.length > 0 ? (
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: '6px 12px', padding: '4px 0' }}>
            {activeTags.map(name => (
              <div key={name} style={{ display: 'flex', alignItems: 'center', gap: 5 }}>
                <div style={{ width: 12, height: 12, borderRadius: 2, background: tagColor(name), flexShrink: 0 }} />
                <span style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)', fontFamily: 'var(--font-mono)' }}>{name}</span>
              </div>
            ))}
            <div style={{ display: 'flex', alignItems: 'center', gap: 5 }}>
              <div style={{ width: 12, height: 12, borderRadius: 2, background: 'hsl(0,0%,88%)', flexShrink: 0 }} />
              <span style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)', fontFamily: 'var(--font-mono)' }}>untagged</span>
            </div>
          </div>
        ) : (
          <BarcodeLegend messageTypes={allTypes} />
        )}
        </div>
        <BarcodeXModeToggle value={xMode} onChange={setXMode} />
      </div>

      <SequenceBarcodeView rows={rows} xMode={xMode} colorMode={colorMode} cellHeight={16} />
    </div>
  )
}

// ── Styles ────────────────────────────────────────────────────────────────────

function modeBadgeStyle(mode: string): React.CSSProperties {
  return {
    fontSize: 11,
    padding: '0.15rem 0.45rem',
    borderRadius: 10,
    fontWeight: 600,
    background: mode === 'both' ? '#ebf8ff' : '#f0fff4',
    color: mode === 'both' ? '#2b6cb0' : '#276749',
    border: `1px solid ${mode === 'both' ? '#bee3f8' : '#c6f6d5'}`,
  }
}

const cardStyle: React.CSSProperties = { background: '#fff', border: '1px solid #e2e8f0', borderRadius: 8, padding: '1rem 1.25rem' }
const cardTitle: React.CSSProperties = { margin: '0 0 0.75rem', fontSize: 15 }
const sourceCardStyle: React.CSSProperties = { border: '1px solid #e2e8f0', borderRadius: 6, padding: '0.75rem 1rem', background: '#fafafa' }
const addMatcherFormStyle: React.CSSProperties = { display: 'flex', gap: 8, alignItems: 'flex-end', flexWrap: 'wrap', padding: '0.5rem 0.75rem', background: '#fff', borderRadius: 4, border: '1px solid #e2e8f0', marginTop: '0.35rem' }
const fieldWrap: React.CSSProperties = { marginBottom: '0.75rem' }
const labelStyle: React.CSSProperties = { display: 'block', marginBottom: 4, fontSize: 13, fontWeight: 600, color: '#4a5568' }
const inputStyle: React.CSSProperties = { padding: '0.4rem 0.6rem', border: '1px solid #cbd5e0', borderRadius: 4, fontSize: 14 }
const inputStyleFull: React.CSSProperties = { width: '100%', padding: '0.4rem 0.6rem', border: '1px solid #cbd5e0', borderRadius: 4, fontSize: 14, boxSizing: 'border-box' }
const primaryBtnStyle: React.CSSProperties = { padding: '0.45rem 1rem', background: '#3182ce', color: '#fff', border: 'none', borderRadius: 4, cursor: 'pointer', fontSize: 14 }
const cancelBtnStyle: React.CSSProperties = { padding: '0.45rem 1rem', background: '#fff', color: '#4a5568', border: '1px solid #cbd5e0', borderRadius: 4, cursor: 'pointer', fontSize: 14 }
const secondaryBtnStyle: React.CSSProperties = { padding: '0.35rem 0.8rem', background: '#fff', color: '#4a5568', border: '1px solid #cbd5e0', borderRadius: 4, cursor: 'pointer', fontSize: 13 }
const secondaryBtnSmall: React.CSSProperties = { padding: '0.2rem 0.55rem', background: '#fff', color: '#4a5568', border: '1px solid #cbd5e0', borderRadius: 3, cursor: 'pointer', fontSize: 12 }
const dangerBtnSmall: React.CSSProperties = { padding: '0.2rem 0.6rem', background: '#e53e3e', color: '#fff', border: 'none', borderRadius: 3, cursor: 'pointer', fontSize: 12 }
const tableStyle: React.CSSProperties = { width: '100%', borderCollapse: 'collapse', background: '#fff', fontSize: 13 }
const thStyle: React.CSSProperties = { textAlign: 'left', padding: '0.5rem 0.6rem', background: '#edf2f7', fontWeight: 600, color: '#4a5568', borderBottom: '1px solid #e2e8f0' }
const tdStyle: React.CSSProperties = { padding: '0.45rem 0.6rem', borderBottom: '1px solid #e2e8f0' }
const monoStyle: React.CSSProperties = { fontFamily: 'monospace', fontSize: 12, background: '#edf2f7', padding: '0.1rem 0.3rem', borderRadius: 3 }
