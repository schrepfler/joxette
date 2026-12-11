import { createFileRoute, Link, useBlocker } from '@tanstack/react-router'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { configApi } from '../../api/client'
import { ruleEditorApi, type IndexedFieldConfig, type PreviewFieldEntry, type PreviewResponseBody } from '../../api/ruleEditor'
import { streamTimelineApi } from '../../api/streamTimeline'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { useEditorSearch } from '../../components/rules/editorSearch'
import { EntityOnlyNote, useTopicRuleSources } from '../../components/rules/editorSources'
import { useEditorWindow } from '../../components/rules/editorWindow'
import { FieldsCounter, FieldsPreview, fieldBlocking, fieldStats, fieldVerdict } from '../../components/rules/FieldsPreview'
import { RuleEditor, type StoredList } from '../../components/rules/RuleEditor'
import { fetchIndexPlan, indexPlanKey, storedFieldList, type VersionedIndexPlan } from '../../lib/indexFieldsList'
import { draftStorageKey, type Draft } from '../../lib/ruleDraft'
import { indexedFieldKind } from '../../lib/ruleKinds'
import { normaliseFieldSuggestions } from '../../lib/rulePaths'

export const Route = createFileRoute('/topics/$topic_/index-fields')({
  component: IndexedFieldsEditorPage,
})

const DAY_MS = 24 * 60 * 60 * 1000
/** `joxette.index.max-fields-per-topic`'s default, for a `/config/runtime` without the index block. */
const DEFAULT_MAX_FIELDS = 16

/** Spec 10: the topic's indexed fields editor. */
function IndexedFieldsEditorPage() {
  const { topic } = Route.useParams()
  const qc = useQueryClient()
  // one retry: a failing runtime must not hold the editor on "Loading…" for the default 3 retries' backoff
  const runtime = useQuery({ queryKey: ['config', 'runtime'], queryFn: configApi.getRuntime, retry: 1 })
  const indexCfg = runtime.data?.deployment.index
  const planKey = indexPlanKey(topic)
  const planQ = useQuery({ queryKey: planKey, queryFn: () => fetchIndexPlan(topic) })
  const maxFields = indexCfg?.maxFieldsPerTopic ?? DEFAULT_MAX_FIELDS
  // without the runtime's max-members the backend's 400 is the only member check
  const maxMembers = indexCfg?.maxMembers ?? null
  // the entity types this node's plan routes for the topic: IndexValidation's member count (none unless its mode writes entity rows)
  const entityTypes = planQ.data?.entities.length ?? 0
  const kind = useMemo(() => indexedFieldKind(maxFields, maxMembers == null ? undefined : { maxMembers, entityTypes }),
    [maxFields, maxMembers, entityTypes])
  // the caps come from the runtime: the editor opens once it has answered (or failed: then the defaults and the backend apply)
  const stored: StoredList | undefined = planQ.data && runtime.isFetched ? storedFieldList(planQ.data) : undefined
  const sources = useTopicRuleSources(topic)
  const source = sources.recordSource
  const [search, setSearch] = useEditorSearch()
  const [windowRefresh, setWindowRefresh] = useState(0)
  // the record source follows the topic's mode: the window waits for it, so it isn't resolved (and sampled) twice
  const win = useEditorWindow(source, search.data === 'window' && sources.ready, windowRefresh)
  const [dirty, setDirty] = useState(false)
  // Only leaving the page asks: the editor's own search writes (selection, window) replace the URL in place.
  useBlocker({
    shouldBlockFn: ({ current, next }) => current.pathname !== next.pathname
      && !window.confirm('Leave the indexed fields editor? Your unsaved draft stays in this tab until you discard it.'),
    enableBeforeUnload: () => dirty,
    disabled: !dirty,
  })
  const headerKeys = async (q: string, signal: AbortSignal) => (await streamTimelineApi.headerKeys(source, Date.now() - DAY_MS,
    Date.now(), { q: q || undefined, limit: 20 }, signal)).keys.map(k => k.key)
  // spec 10 reads the switch from /config/runtime; an older runtime without it falls back to the preview's
  const indexOff = (resp: PreviewResponseBody | null) => (indexCfg ? !indexCfg.enabled : resp != null && !resp.indexEnabled)

  const banners = (resp: PreviewResponseBody | null, draft: Draft) => (
    <>
      <EntityOnlyNote sources={sources} />
      {indexOff(resp) && (
        <div className="re-banner">Indexed fields are stored in the config but nothing is written until the metadata index is enabled.</div>
      )}
      {resp && !resp.currentPlanUsable && (
        <div className="re-banner warn">This node records the topic without metadata: its index plan failed to build or register. Routing is unaffected.</div>
      )}
      <FieldsCounter fields={draft.rules.length} maxFields={maxFields} maxMembers={maxMembers} entityTypes={entityTypes} />
    </>
  )

  return (
    <Layout>
      <RuleEditor
        kind={kind} topic={topic} scope="" storageKey={draftStorageKey('fields', topic)}
        title={(
          <>
            <nav aria-label="Breadcrumb">
              <Link to="/topics">Topics</Link> / <Link to="/topics/$topic" params={{ topic }}>{topic}</Link> / Indexed fields
            </nav>
            <h1>Indexed fields of {topic}</h1>
            <p>Typed values copied into each row's metadata. A stored field's type can't change; add a new name instead.</p>
          </>
        )}
        stored={stored} storedError={planQ.error}
        save={async (rules, ifMatch) => {
          const r = await ruleEditorApi.putIndexFields(topic, kind.toEntries(rules) as PreviewFieldEntry[], ifMatch)
          return { version: r.version, rules: kind.fromStored(r.items) }
        }}
        // a fresh read that throws on failure (a refetch would hand back the old cached plan)
        reload={async () => storedFieldList(await qc.fetchQuery({ queryKey: planKey, queryFn: () => fetchIndexPlan(topic), staleTime: 0 }))}
        pick={{ mode: 'field', noun: 'field' }}
        recordSource={source}
        valuePaths={normaliseFieldSuggestions(sources.fieldPaths, 'field')}
        headerKeys={headerKeys}
        views={['hits']}
        search={search} onSearch={setSearch} supplied={null} window={win} onRefreshWindow={() => setWindowRefresh(n => n + 1)}
        windowBar={<TimeWindowBar compact />}
        banners={banners}
        emptyText="No indexed fields. Pick a value in a message to add one."
        summary={() => null}
        stats={fieldStats}
        blocking={fieldBlocking}
        verdict={view => (view ? fieldVerdict(view.result) : [])}
        ruleFromSuggestion={s => ({ name: null, source: s.source, expression: s.expression, type: 'string' })}
        renderPreview={ctx => <FieldsPreview ctx={ctx} />}
        onSaved={(result: StoredList) => {
          qc.setQueryData<VersionedIndexPlan>(planKey, old => (old
            ? { ...old, fieldsVersion: result.version, storedFields: kind.toEntries(result.rules) as IndexedFieldConfig[] }
            : old))
          void qc.invalidateQueries({ queryKey: planKey })
        }}
        onDirtyChange={setDirty}
      />
    </Layout>
  )
}
