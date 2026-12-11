import { createFileRoute, Link, useBlocker } from '@tanstack/react-router'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useMemo, useState } from 'react'
import { ruleEditorApi, type TaggingRuleEntry } from '../../api/ruleEditor'
import { streamTimelineApi } from '../../api/streamTimeline'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { useEditorSearch } from '../../components/rules/editorSearch'
import { EntityOnlyNote, useTopicRuleSources } from '../../components/rules/editorSources'
import { useEditorWindow } from '../../components/rules/editorWindow'
import { SuppliedMessageNotes } from '../../components/rules/SuppliedMessageNotes'
import { useSuppliedMessage } from '../../components/rules/useSuppliedMessage'
import { RuleEditor, type StoredList } from '../../components/rules/RuleEditor'
import {
  TaggingPreview, taggingPick, taggingRuleFromSuggestion, taggingSaveSummary, taggingStats, taggingVerdict, taggingViews,
} from '../../components/rules/TaggingPreview'
import { draftStorageKey } from '../../lib/ruleDraft'
import { taggingKind } from '../../lib/ruleKinds'
import { fetchTaggingList, taggingListKey } from '../../lib/taggingList'
import { normaliseFieldSuggestions } from '../../lib/rulePaths'

export const Route = createFileRoute('/topics/$topic_/tagging')({
  component: TaggingEditorPage,
})

const DAY_MS = 24 * 60 * 60 * 1000

/** Spec 9.2: the topic's message tagging rules editor. */
function TaggingEditorPage() {
  const { topic } = Route.useParams()
  const qc = useQueryClient()
  const kind = useMemo(() => taggingKind(), [])
  const listKey = taggingListKey(topic)
  const storedQ = useQuery({ queryKey: listKey, queryFn: () => fetchTaggingList(topic) })
  const sources = useTopicRuleSources(topic)
  const source = sources.recordSource
  const [search, setSearch] = useEditorSearch()
  const handed = useSuppliedMessage()
  const [windowRefresh, setWindowRefresh] = useState(0)
  // the record source follows the topic's mode: the window waits for it, so it isn't resolved (and sampled) twice
  const win = useEditorWindow(source, search.data === 'window' && sources.ready, windowRefresh)
  const [dirty, setDirty] = useState(false)
  // Only leaving the page asks: the editor's own search writes (selection, window) replace the URL in place.
  useBlocker({
    shouldBlockFn: ({ current, next }) => current.pathname !== next.pathname
      && !window.confirm('Leave the tagging editor? Your unsaved draft stays in this tab until you discard it.'),
    enableBeforeUnload: () => dirty,
    disabled: !dirty,
  })
  const headerKeys = async (q: string, signal: AbortSignal) => (await streamTimelineApi.headerKeys(source, Date.now() - DAY_MS,
    Date.now(), { q: q || undefined, limit: 20 }, signal)).keys.map(k => k.key)

  return (
    <Layout>
      <RuleEditor
        kind={kind} topic={topic} scope="" storageKey={draftStorageKey('tagging', topic)}
        title={(
          <>
            <nav aria-label="Breadcrumb">
              <Link to="/topics">Topics</Link> / <Link to="/topics/$topic" params={{ topic }}>{topic}</Link> / Tagging rules
            </nav>
            <h1>Message tagging rules for {topic}</h1>
            <p>Rules run in order; the first one that yields a label sets the message's <b>message type</b>.</p>
          </>
        )}
        stored={storedQ.data} storedError={storedQ.error}
        save={async (rules, ifMatch) => {
          const r = await ruleEditorApi.putTaggingRules(topic, kind.toEntries(rules) as TaggingRuleEntry[], ifMatch)
          return { version: r.version, rules: kind.fromStored(r.items) }
        }}
        // a fresh read that throws on failure (a refetch would hand back the old cached list)
        reload={() => qc.fetchQuery({ queryKey: listKey, queryFn: () => fetchTaggingList(topic), staleTime: 0 })}
        suggest={{ kind: 'messageType' }}
        pick={{ mode: 'jayway', noun: 'rule' }}
        adaptPick={taggingPick}
        recordSource={source}
        valuePaths={normaliseFieldSuggestions(sources.fieldPaths, 'jayway')}
        headerKeys={headerKeys}
        views={['hits']}
        search={search} onSearch={setSearch} supplied={handed.message} window={win} onRefreshWindow={() => setWindowRefresh(n => n + 1)}
        windowBar={<TimeWindowBar compact />}
        banners={() => (
          <>
            <SuppliedMessageNotes data={search.data} handed={handed} />
            <EntityOnlyNote sources={sources} />
          </>
        )}
        emptyText="No tagging rules: messages get no message type. Pick a field in a message or accept a suggestion."
        summary={({ draft, preview }) => taggingSaveSummary({ topic, resp: preview, count: draft.rules.length })}
        stats={(resp, draft) => taggingStats(resp, draft)}
        verdict={(view, resp) => (view && resp ? taggingVerdict(taggingViews(resp).find(v => v.key === view.key) ?? null) : [])}
        ruleFromSuggestion={taggingRuleFromSuggestion}
        renderPreview={ctx => <TaggingPreview ctx={ctx} topic={topic} />}
        onSaved={(result: StoredList) => {
          qc.setQueryData(listKey, result)
          void qc.invalidateQueries({ queryKey: listKey })
        }}
        onDirtyChange={setDirty}
      />
    </Layout>
  )
}
