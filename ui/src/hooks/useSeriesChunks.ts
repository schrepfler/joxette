import { useMemo } from 'react'
import { useQueries } from '@tanstack/react-query'
import { telemetryApi, type MetricKind, type MetricSeries, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import { chunkEndFor, chunkStartFor, mergeBuckets, seriesChunkKey } from '../lib/telemetryStep'

export interface SeriesChunksResult {
  buckets: SeriesBucket[]
  kind: MetricKind | null
  unit: string | null
  loading: boolean
  error: Error | null
}

/** One cached query per (series, step, chunkStart); panning back to a loaded chunk is instant. */
export function useSeriesChunks(spec: SeriesSpec, step: number, chunkStarts: number[], nowSec: number): SeriesChunksResult {
  const newest = chunkStartFor(nowSec, step)
  const results = useQueries({
    queries: chunkStarts.map(start => ({
      queryKey: seriesChunkKey(spec, step, start),
      queryFn: () => telemetryApi.series(spec, start * 1000,
        chunkEndFor(start, step, Math.floor(Date.now() / 1000)) * 1000, step),
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
    })),
  })
  const stamp = results.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}:${r.isLoading}`).join(',')
  return useMemo(() => {
    const series = results.map(r => r.data).filter((d): d is MetricSeries => d != null)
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
