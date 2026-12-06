import { useCallback, useEffect, useRef } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { encodeSeriesKey, telemetryApi, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import { toSeconds } from '../lib/telemetryStep'
import { loadedUpToSec } from './useSeriesChunks'
import { useMetricsStreamContext } from './useMetricsStream'

/** Server cap per request. */
const MAX_POINTS = 2000
/** A gap refetch covers at most this many requests (the newest ones); older history comes from chunks. */
const MAX_REQUESTS = 4

export interface BucketsMeta {
  /**
   * false: one pushed live bucket, at the live edge (safe for `series.update()`).
   * true: a gap refetch; may reach back in time and contains null (gap) buckets. The consumer
   * must merge it with `mergeBuckets` (older first, this batch last) and `setData`, never `update()`.
   */
  historical: boolean
}

/**
 * Live edge of one series on the page's multiplexed metrics stream: the buckets pushed for this
 * chart's key (`historical: false`), plus a GET refetch of the gap after every reconnect or
 * key-set change (`historical: true`). The gap runs from the last pushed bucket, else the end
 * of the newest loaded chunk, else the mount time, up to now, in requests of at most 2000
 * points, one after another, newest first. A bucket pushed while a refetch was in flight wins over
 * the refetched copy. Null buckets are passed through so the chart can draw them as gaps. A newer refetch,
 * a key change or unmount discards any response still in flight.
 *
 * `nowSec` passed to `useSeriesChunks` must keep advancing while live (tick once per step).
 */
export function useLiveSeries(spec: SeriesSpec | null, step: number, live: boolean,
                              onBuckets: (buckets: SeriesBucket[], meta: BucketsMeta) => void): { connected: boolean } {
  const { registry, connected, streamedKeys } = useMetricsStreamContext()
  const qc = useQueryClient()
  const lastT = useRef<number | null>(null)
  const mountedAt = useRef(0)
  const generation = useRef(0)
  /** Pushes numbered in arrival order; a refetch must not overwrite a bucket pushed after it started. */
  const pushSeq = useRef(0)
  const pushedAt = useRef(new Map<number, number>())
  const callback = useRef(onBuckets)
  callback.current = onBuckets
  const specRef = useRef(spec)
  specRef.current = spec
  const key = spec ? encodeSeriesKey(spec, step) : null

  const refetchGap = useCallback(async () => {
    const s = specRef.current
    if (!s) return
    const token = ++generation.current
    const seqAtStart = pushSeq.current
    const nowSec = Math.floor(Date.now() / 1000)
    const toSec = (Math.floor(nowSec / step) + 1) * step
    const loaded = loadedUpToSec(qc, s, step)
    const seed = lastT.current ?? (loaded !== null ? loaded - step : mountedAt.current)
    const fromSec = Math.max(Math.floor(seed / step) * step, toSec - MAX_REQUESTS * MAX_POINTS * step, 0)
    const windows: Array<[number, number]> = []
    for (let f = Math.min(fromSec, toSec - step); f < toSec; f += MAX_POINTS * step) {
      windows.push([f, Math.min(f + MAX_POINTS * step, toSec)])
    }
    try {
      // One request at a time, newest window first: the server serialises lake reads, and a
      // burst of parallel requests can time out while queued.
      const newestFirst: SeriesBucket[][] = []
      for (const [f, t] of [...windows].reverse()) {
        let response
        try {
          response = await telemetryApi.series(s, f * 1000, t * 1000, step)
        } catch {
          if (token !== generation.current) return
          if (newestFirst.length === 0) return   // nothing fetched; the next reconnect retries
          break                                   // an older window failed: deliver the newer ones we have
        }
        if (token !== generation.current) return   // superseded by a newer refetch, a key change or unmount
        newestFirst.push(response.buckets)
      }
      const buckets = newestFirst.reverse().flat()
        .filter(b => (pushedAt.current.get(toSeconds(b.t)) ?? -1) <= seqAtStart)   // keep newer pushes
      if (buckets.length === 0) return
      for (const b of buckets) {
        if (b.value !== null) lastT.current = Math.max(lastT.current ?? 0, toSeconds(b.t))
      }
      callback.current(buckets, { historical: true })
    } catch {
      // the status store already shows the outage; the next reconnect retries
    }
  // `key` stands in for `spec`, whose object identity changes on every render
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, step, qc])

  useEffect(() => {
    if (!key || !live) return
    pushedAt.current = new Map()
    lastT.current = null   // a new key (e.g. a new step) starts its own gap baseline
    mountedAt.current = Math.floor(Date.now() / 1000)
    const off = registry.register(key, {
      onBuckets: buckets => {
        for (const b of buckets) {
          const t = toSeconds(b.t)
          lastT.current = Math.max(lastT.current ?? t, t)
          pushedAt.current.set(t, ++pushSeq.current)
          if (pushedAt.current.size > 500) pushedAt.current.delete(pushedAt.current.keys().next().value as number)
        }
        callback.current(buckets, { historical: false })
      },
      onGap: () => { void refetchGap() },
    })
    return () => {
      off()
      generation.current += 1   // drop any refetch still in flight for this key
    }
  }, [key, live, registry, refetchGap])

  return { connected: live && key !== null && connected && streamedKeys.has(key) }
}
