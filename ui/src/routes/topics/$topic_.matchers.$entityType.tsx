import { createFileRoute, Link, useBlocker } from '@tanstack/react-router'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { topicsApi } from '../../api/client'
import { ruleEditorApi, type EntityMatcherEntry, type PreviewResponseBody } from '../../api/ruleEditor'
import { streamTimelineApi, type StreamSource } from '../../api/streamTimeline'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { EntityPreview, entityRuleStats, entityVerdict } from '../../components/rules/EntityPreview'
import { useEditorSearch } from '../../components/rules/editorSearch'
import { fieldPathsQuery } from '../../components/rules/editorSources'
import { useEditorWindow } from '../../components/rules/editorWindow'
import { SuppliedMessageNotes } from '../../components/rules/SuppliedMessageNotes'
import { useSuppliedMessage } from '../../components/rules/useSuppliedMessage'
import { RuleEditor, type StoredList } from '../../components/rules/RuleEditor'
import { saveSummary } from '../../lib/previewModel'
import { draftStorageKey, isRenameOnly, renames } from '../../lib/ruleDraft'
import { entityMatcherKind } from '../../lib/ruleKinds'
import { normaliseFieldSuggestions } from '../../lib/rulePaths'

export const Route = createFileRoute('/topics/$topic_/matchers/$entityType')({
  component: EntityMatcherEditorPage,
})

const DAY_MS = 24 * 60 * 60 * 1000
const GENERAL_MODE = 'This topic records in general mode: matchers run once its mode is both or entity_only.'

/** Spec 8: the entity matcher editor for one (entity type, topic) pair. */
function EntityMatcherEditorPage() {
  const { topic, entityType } = Route.useParams()
  const qc = useQueryClient()
  const kind = useMemo(() => entityMatcherKind(entityType), [entityType])
  const listKey = ['rule-list', 'entity', entityType, topic]
  const fetchStored = async (): Promise<StoredList> => {
    const r = await ruleEditorApi.getEntityMatchers(entityType, topic)
    return { version: r.version, rules: kind.fromStored(r.items) }
  }
  const storedQ = useQuery({ queryKey: listKey, queryFn: fetchStored })
  const topicQ = useQuery({ queryKey: ['topics', topic], queryFn: () => topicsApi.get(topic) })
  const entityOnly = topicQ.data?.mode === 'entity_only'
  const recordSource: StreamSource = entityOnly ? { kind: 'entityType', type: entityType } : { kind: 'topics', topics: [topic] }
  const fieldsQ = useQuery({ ...fieldPathsQuery(entityOnly ? { entityType } : { topic }), enabled: topicQ.isFetched })
  const [search, setSearch] = useEditorSearch()
  const handed = useSuppliedMessage()
  const [windowRefresh, setWindowRefresh] = useState(0)
  // the record source follows the topic's mode: the window waits for it, so it isn't resolved (and sampled) twice
  const win = useEditorWindow(recordSource, search.data === 'window' && topicQ.isFetched, windowRefresh)
  const [dirty, setDirty] = useState(false)
  // Only leaving the page asks: the editor's own search writes (selection, window) replace the URL in place.
  useBlocker({
    shouldBlockFn: ({ current, next }) => current.pathname !== next.pathname
      && !window.confirm('Leave the matcher editor? Your unsaved draft stays in this tab until you discard it.'),
    enableBeforeUnload: () => dirty,
    disabled: !dirty,
  })
  const headerKeys = async (q: string, signal: AbortSignal) => (await streamTimelineApi.headerKeys(recordSource, Date.now() - DAY_MS,
    Date.now(), { q: q || undefined, limit: 20 }, signal)).keys.map(k => k.key)

  const banners = (resp: PreviewResponseBody | null) => (
    <>
      <SuppliedMessageNotes data={search.data} handed={handed} />
      {resp?.warnings.some(w => w.field === 'entities') && <div className="re-banner warn">{GENERAL_MODE}</div>}
      {resp && !resp.indexEnabled && (
        <div className="re-banner">The metadata index is off: matchers still route entity rows; indexed fields are not written.</div>
      )}
      {resp && !resp.currentPlanUsable && (
        <div className="re-banner warn">This node records the topic without metadata: its index plan failed to build or register. Routing is unaffected.</div>
      )}
    </>
  )

  return (
    <Layout>
      <RuleEditor
        kind={kind} topic={topic} scope={entityType} storageKey={draftStorageKey('entity', topic, entityType)}
        title={(
          <>
            <nav aria-label="Breadcrumb">
              <Link to="/entities">Entities</Link> / <Link to="/entities/$entityType" params={{ entityType }}>{entityType}</Link>
              {' / Sources / '}<Link to="/topics/$topic" params={{ topic }}>{topic}</Link>
            </nav>
            <h1>Matchers for {entityType} from {topic}</h1>
            <p>Matchers run in order; the first one that extracts an id decides the message's <b>{entityType}</b> id.</p>
          </>
        )}
        stored={storedQ.data} storedError={storedQ.error}
        save={async (rules, ifMatch) => {
          const r = await ruleEditorApi.putEntityMatchers(entityType, topic, kind.toEntries(rules) as EntityMatcherEntry[], ifMatch)
          return { version: r.version, rules: kind.fromStored(r.items) }
        }}
        // a fresh read that throws on failure (a refetch would hand back the old cached list)
        reload={() => qc.fetchQuery({ queryKey: listKey, queryFn: fetchStored, staleTime: 0 })}
        suggest={{ type: entityType }}
        pick={{ mode: 'jayway', noun: 'matcher' }}
        recordSource={recordSource}
        valuePaths={normaliseFieldSuggestions(fieldsQ.data ?? [], 'jayway')}
        headerKeys={headerKeys}
        views={['hits', 'entity']}
        search={search} onSearch={setSearch} supplied={handed.message} window={win} onRefreshWindow={() => setWindowRefresh(n => n + 1)}
        windowBar={<TimeWindowBar compact />}
        banners={banners}
        emptyText={`No matchers: ${entityType} ids can't be extracted from this topic. Pick a field in a message or accept a suggestion.`}
        summary={({ draft, preview, labels }) => {
          const base = saveSummary({ type: entityType, resp: preview, labels, count: draft.rules.length,
            renameOnly: isRenameOnly(draft), renames: renames(draft) })
          if (draft.rules.length === 0 && draft.base.length > 0) base.lines.unshift(`The topic will stop producing ${entityType} ids.`)
          if (preview?.warnings.some(w => w.field === 'entities')) base.lines.unshift(GENERAL_MODE)
          return base
        }}
        stats={(resp, draft) => entityRuleStats(resp, draft, entityType, kind)}
        verdict={(view, _resp, labels) => (view ? entityVerdict(view, entityType, labels) : [])}
        ruleFromSuggestion={s => ({ name: null, source: s.source, expression: s.expression })}
        renderPreview={ctx => <EntityPreview ctx={ctx} topic={topic} type={entityType} />}
        onSaved={result => {
          qc.setQueryData(listKey, result)
          void qc.invalidateQueries({ queryKey: ['entities', entityType, 'sources'] })
          void qc.invalidateQueries({ queryKey: ['topics', topic, 'index'] })
          void qc.invalidateQueries({ queryKey: listKey })
        }}
        onDirtyChange={setDirty}
      />
    </Layout>
  )
}
