import { useCallback, useEffect, useRef } from 'react'
import { encodeSeriesKey, telemetryApi, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import { toSeconds } from '../lib/telemetryStep'
import { useMetricsStreamContext } from './useMetricsStream'

const MAX_POINTS = 2000

/**
 * Live edge of one series on the page's multiplexed metrics stream: the buckets pushed for
 * this chart's key, plus a GET refetch of the gap after every reconnect or key-set change
 * (from the last pushed bucket, or the last 10 steps).
 */
export function useLiveSeries(spec: SeriesSpec | null, step: number, live: boolean,
                              onBuckets: (buckets: SeriesBucket[]) => void): { connected: boolean } {
  const { registry, connected } = useMetricsStreamContext()
  const lastT = useRef<number | null>(null)
  const callback = useRef(onBuckets)
  callback.current = onBuckets
  const specRef = useRef(spec)
  specRef.current = spec
  const key = spec ? encodeSeriesKey(spec, step) : null

  const refetchGap = useCallback(async () => {
    const s = specRef.current
    if (!s) return
    const nowSec = Math.floor(Date.now() / 1000)
    const toSec = (Math.floor(nowSec / step) + 1) * step
    const fromSec = Math.max(lastT.current ?? toSec - 10 * step, toSec - (MAX_POINTS - 1) * step)
    try {
      const series = await telemetryApi.series(s, fromSec * 1000, toSec * 1000, step)
      const filled = series.buckets.filter(b => b.value !== null)
      if (filled.length === 0) return
      lastT.current = Math.max(lastT.current ?? 0, ...filled.map(b => toSeconds(b.t)))
      callback.current(filled)
    } catch {
      // the status store already shows the outage; the next reconnect retries
    }
  // `key` stands in for `spec`, whose object identity changes on every render
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, step])

  useEffect(() => {
    if (!key || !live) return
    lastT.current = null   // a new key (e.g. a new step) starts its own gap baseline
    return registry.register(key, {
      onBuckets: buckets => {
        for (const b of buckets) {
          const t = toSeconds(b.t)
          lastT.current = Math.max(lastT.current ?? t, t)
        }
        callback.current(buckets)
      },
      onGap: () => { void refetchGap() },
    })
  }, [key, live, registry, refetchGap])

  return { connected: live && key !== null && connected }
}
