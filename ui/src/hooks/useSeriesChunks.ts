import { useEffect, useMemo, useRef } from 'react'
import { useQueries, type QueryClient } from '@tanstack/react-query'
import { seriesId, telemetryApi, type MetricKind, type MetricSeries, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import {
  chunkEndFor, chunkRequestStart, chunkSpanSeconds, chunkStartFor, mergeBuckets, seriesChunkKey,
} from '../lib/telemetryStep'

export interface SeriesChunksResult {
  buckets: SeriesBucket[]
  kind: MetricKind | null
  unit: string | null
  loading: boolean
  error: Error | null
}

/** A cached chunk: the response plus when it was fetched, which says how far it reaches. */
export interface ChunkData {
  series: MetricSeries
  fetchedAtSec: number
}

/** End (exclusive) of the time the newest cached chunk of this series covers, or null if none is cached. */
export function loadedUpToSec(qc: QueryClient, spec: SeriesSpec, step: number): number | null {
  let best: { start: number; data: ChunkData } | null = null
  for (const [key, data] of qc.getQueriesData<ChunkData>({ queryKey: ['telemetry', 'series', seriesId(spec), step] })) {
    const start = key[4] as number
    if (data && (!best || start > best.start)) best = { start, data }
  }
  return best ? chunkEndFor(best.start, step, best.data.fetchedAtSec) : null
}

/**
 * One cached query per (series, step, chunkStart); panning back to a loaded chunk is instant.
 *
 * `nowSec` must advance while the window is live (e.g. tick once per step): a frozen value
 * keeps the newest chunk looking current, so a chunk fetched while it was the newest and
 * therefore truncated would never be refetched once time moves past it.
 */
export function useSeriesChunks(spec: SeriesSpec, step: number, chunkStarts: number[], nowSec: number): SeriesChunksResult {
  const newest = chunkStartFor(nowSec, step)
  const span = chunkSpanSeconds(step)
  const results = useQueries({
    queries: chunkStarts.map(start => ({
      queryKey: seriesChunkKey(spec, step, start),
      queryFn: async (): Promise<ChunkData> => {
        const fetchedAtSec = Math.floor(Date.now() / 1000)
        const series = await telemetryApi.series(spec, chunkRequestStart(start, nowSec) * 1000,
          chunkEndFor(start, step, fetchedAtSec) * 1000, step)
        return { series, fetchedAtSec }
      },
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
    })),
  })

  // A chunk fetched while it was the newest ends before its full width. Once now has passed
  // its end it is complete only if it was fetched at or after that end; otherwise refetch it once.
  const resultsRef = useRef(results)
  resultsRef.current = results
  const attempted = useRef(new Map<string, number>())
  const truncated = chunkStarts
    .map((start, i) => ({ start, i, r: results[i] }))
    .filter(({ start, r }) => r.data && !r.isFetching && start + span <= nowSec && r.data.fetchedAtSec < start + span)
    .map(({ start, i, r }) => `${i}:${start}:${r.dataUpdatedAt}`)
    .join(',')
  useEffect(() => {
    if (!truncated) return
    for (const token of truncated.split(',')) {
      const [i, start, updatedAt] = token.split(':').map(Number)
      const id = `${seriesId(spec)}|${step}|${start}`
      if (attempted.current.get(id) === updatedAt) continue   // already retried this very data
      attempted.current.set(id, updatedAt)
      void resultsRef.current[i]?.refetch()
    }
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [truncated, step])

  const stamp = results.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}:${r.isLoading}`).join(',')
  return useMemo(() => {
    const series = results.map(r => r.data?.series).filter((d): d is MetricSeries => d != null)
    const failed = results.find(r => r.error)
    return {
      buckets: mergeBuckets(series.map(s => s.buckets)),
      kind: series.find(s => s.kind !== null)?.kind ?? null,
      unit: series.find(s => s.unit !== null)?.unit ?? null,
      loading: results.some(r => r.isLoading),
      error: (failed?.error as Error | undefined) ?? null,
    }
  // `results` is a new array each render; `stamp` captures everything the result depends on.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [stamp])
}
