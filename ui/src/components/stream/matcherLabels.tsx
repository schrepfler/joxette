import { createContext, useContext, useMemo, type ReactNode } from 'react'
import { configApi } from '../../api/client'
import { useQueries, useQuery } from '@tanstack/react-query'
import { matcherTypeOf, NONE_LANE, streamTimelineApi, type MatcherLabel, type StreamSource } from '../../api/streamTimeline'

/** A matcher id the source's stamps do not list (yet): the server cannot name it, so the id shows. */
export const unknownMatcher = (id: string) => `#?${id}`

/** Per entity type, matcher id (decimal text) to label. */
export type MatcherLabelMap = ReadonlyMap<string, ReadonlyMap<string, string>>

/**
 * What to show for `value` of `dimension`: a `matcher:<type>` value's label (`#?<id>` when unknown); `(none)` and every
 * other dimension's values as they are. Values stay ids everywhere else (URLs, chips, requests).
 */
export function matcherDisplay(labels: MatcherLabelMap, dimension: string, value: string): string {
  const type = matcherTypeOf(dimension)
  if (type === null || value === NONE_LANE) return value
  return labels.get(type)?.get(value) ?? unknownMatcher(value)
}

export type DisplayValue = (dimension: string, value: string) => string
const identity: DisplayValue = (_dimension, value) => value
const DisplayValueContext = createContext<DisplayValue>(identity)

/** The panel's value display (matcher labels); an identity without a provider. */
export const useDisplayValue = (): DisplayValue => useContext(DisplayValueContext)

export function DisplayValueProvider({ display, children }: { display: DisplayValue; children: ReactNode }) {
  return <DisplayValueContext.Provider value={display}>{children}</DisplayValueContext.Provider>
}

export const MATCHER_LABELS_STALE_MS = 60_000

/**
 * The labels of every `matcher:<type>` dimension in `dimensions` (lanes, colour, chip keys), one query per type, cached
 * per source and type and refreshed with the timeline's other suggestion queries (stale after a minute, on remount and
 * on window focus). Topics sources only: any other source, or no type, asks nothing.
 */
export function useMatcherLabels(source: StreamSource | null, dimensions: readonly (string | null)[]): DisplayValue {
  const topics = source?.kind === 'topics' ? source.topics : null
  const types = [...new Set(dimensions.flatMap(d => { const t = d ? matcherTypeOf(d) : null; return t === null ? [] : [t] }))].sort()
  const sourceKey = topics ? [...topics].sort().join(',') : ''
  const results = useQueries({
    queries: topics === null ? [] : types.map(type => ({
      queryKey: ['stream', 'matchers', sourceKey, type],
      queryFn: ({ signal }: { signal: AbortSignal }) => streamTimelineApi.matchers(topics, type, signal),
      staleTime: MATCHER_LABELS_STALE_MS,
      retry: false,
    })),
  })
  // Until a type's query has answered (or failed) its ids show as they are: "#?12" would flash for every lane.
  const settledKey = results.map((r, i) => `${types[i]}:${r.dataUpdatedAt}:${r.isSuccess || r.isError}`).join(',')
  return useMemo<DisplayValue>(() => {
    const labels = new Map<string, Map<string, string>>()
    const settled = new Set<string>()
    results.forEach((r, i) => {
      if (r.isSuccess || r.isError) settled.add(types[i])
      if (r.data) labels.set(r.data.type, new Map(r.data.matchers.map((x: MatcherLabel) => [String(x.id), x.label])))
    })
    if (types.length === 0) return identity
    return (d, v) => {
      const type = matcherTypeOf(d)
      return type !== null && !settled.has(type) ? v : matcherDisplay(labels, d, v)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [settledKey])
}

/**
 * Whether the server answers `matcher:<type>` from the index: `joxette.index.enabled` and `read-enabled` both on
 * (`/config/runtime`). False while unknown, or on a server that does not report the switches.
 */
export function useIndexReads(): boolean {
  const runtime = useQuery({ queryKey: ['config', 'runtime'], queryFn: configApi.getRuntime, retry: 1, staleTime: 60_000 })
  const index = runtime.data?.deployment.index
  return index?.enabled === true && index.readEnabled === true
}
