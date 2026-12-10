import { useQueries, useQuery } from '@tanstack/react-query'
import { cassettesApi, entitiesApi, topicsApi } from '../../api/client'
import type { StreamSource } from '../../api/streamTimeline'

export interface TopicRuleSources {
  entityOnly: boolean
  types: string[]
  recordSource: StreamSource
  fieldPaths: string[]
  /** The topic's mode (and, for entity_only, the types it feeds) is known: `recordSource` won't change any more. */
  ready: boolean
}

/**
 * The autocomplete paths of one table: a topic's general table, or an entity type's table (whatever topic edits it). One
 * key per table, shared by every editor, so a path list is fetched once.
 */
export function fieldPathsQuery(table: { topic: string } | { entityType: string }): { queryKey: string[]; queryFn: () => Promise<string[]> } {
  return 'entityType' in table
    ? { queryKey: ['rule-editor', 'fields', 'entity', table.entityType], queryFn: () => cassettesApi.getEntityFields(table.entityType) }
    : { queryKey: ['rule-editor', 'fields', 'topic', table.topic], queryFn: () => cassettesApi.getTopicFields(table.topic) }
}

/** Unique paths in first-seen order. */
export function mergeFieldPaths(lists: (string[] | undefined)[]): string[] {
  const out: string[] = []
  for (const list of lists) for (const p of list ?? []) if (!out.includes(p)) out.push(p)
  return out
}

/**
 * Where a topic-level editor reads samples, records and autocomplete from. An entity_only topic has no general table:
 * records come from an entity type it feeds and field paths from every such type's table (spec 6.3: they include
 * paths of other topics feeding the type).
 */
export function useTopicRuleSources(topic: string): TopicRuleSources {
  const topicQ = useQuery({ queryKey: ['topics', topic], queryFn: () => topicsApi.get(topic) })
  const entityOnly = topicQ.data?.mode === 'entity_only'
  const typesQ = useQuery({ queryKey: ['entities'], queryFn: () => entitiesApi.list(), enabled: entityOnly })
  const sources = useQueries({
    queries: (entityOnly ? typesQ.data ?? [] : []).map(t => ({
      queryKey: ['entities', t.entityType, 'sources'], queryFn: () => entitiesApi.getSources(t.entityType),
    })),
  })
  const types = entityOnly ? (typesQ.data ?? []).filter((_, i) => sources[i]?.data?.some(s => s.topic === topic)).map(t => t.entityType) : []
  // a failed lookup settles too: the editor falls back to the topic's own records rather than waiting forever
  const ready = topicQ.isFetched && (!entityOnly || (typesQ.isFetched && sources.every(s => s.isFetched)))
  const fields = useQueries({
    queries: !ready ? []
      : entityOnly
        ? types.map(t => fieldPathsQuery({ entityType: t }))
        : [fieldPathsQuery({ topic })],
  })
  return {
    entityOnly,
    types,
    recordSource: entityOnly && types.length > 0 ? { kind: 'entityType', type: types[0] } : { kind: 'topics', topics: [topic] },
    fieldPaths: mergeFieldPaths(fields.map(f => f.data)),
    ready,
  }
}

export function EntityOnlyNote({ sources }: { sources: TopicRuleSources }) {
  if (!sources.entityOnly) return null
  if (sources.ready && sources.types.length === 0) {
    return (
      <div className="re-banner warn">
        This topic records entity_only but feeds no entity type, so nothing is recorded: there are no messages to preview.
      </div>
    )
  }
  return (
    <div className="re-banner">
      This topic records entity_only: samples and field suggestions come from the {sources.types.join(', ') || 'entity'} table(s),
      so suggested paths include other topics feeding those types, and only messages that matched an entity were stored.
    </div>
  )
}
