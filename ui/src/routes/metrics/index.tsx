import { createFileRoute, Link } from '@tanstack/react-router'
import { useEffect, useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { topicsApi } from '../../api/client'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { TelemetryUnavailableBanner } from '../../components/TelemetryUnavailableBanner'
import { MetricChart, type ChartDef } from '../../components/telemetry/MetricChart'
import { ChartSyncGroup, type TimeRange } from '../../lib/chartSync'
import { chooseStep, chunksFor, formatStep, RETENTION_SECONDS } from '../../lib/telemetryStep'
import { setLiveSpan, setWindow, timeWindowStore, useTimeWindow } from '../../stores/timeWindow'
import { useElementWidth } from '../../hooks/useElementWidth'
import { MetricsStreamProvider } from '../../hooks/useMetricsStream'
import { pageTitle } from '../../styles/shared'

export const Route = createFileRoute('/metrics/')({ component: TelemetryMetricsPage })

const withUnit = (digits: number) => (v: number, unit: string | null) => `${v.toFixed(digits)}${unit ? ` ${unit}` : ''}`

// All charts share the page's single multiplexed metrics stream (MetricsStreamProvider).
const CHARTS: ChartDef[] = [
  { id: 'written', title: 'Records written', subtitle: 'per second', name: 'joxette.messages.written', format: v => `${v.toFixed(1)}/s` },
  { id: 'consumed', title: 'Records consumed', subtitle: 'per second', name: 'joxette.messages.consumed', format: v => `${v.toFixed(1)}/s` },
  { id: 'lag', title: 'Consumer lag', subtitle: 'sum across nodes · max dotted', name: 'joxette.consumer.lag', agg: 'sum', format: v => Math.round(v).toLocaleString() },
  { id: 'depth', title: 'Write channel depth', subtitle: 'sum across nodes · max dotted', name: 'joxette.write.channel.depth', agg: 'sum', format: v => v.toFixed(0) },
  { id: 'write', title: 'Write latency', subtitle: 'mean per batch', name: 'joxette.write', agg: 'avg', format: withUnit(1) },
  { id: 'batch', title: 'Batch latency', subtitle: 'mean per coalesced batch', name: 'joxette.batch', agg: 'avg', format: withUnit(1) },
]

function TelemetryMetricsPage() {
  const win = useTimeWindow()
  const [topic, setTopic] = useState('')
  const topics = useQuery({ queryKey: ['topics'], queryFn: topicsApi.list })
  const gridRef = useRef<HTMLDivElement>(null)
  const width = useElementWidth(gridRef) ?? 0
  const [visible, setVisible] = useState<TimeRange>(() => ({ from: win.from / 1000, to: win.to / 1000 }))

  const measured = width > 0
  const step = chooseStep(visible.to - visible.from, measured ? width : 1000)
  const stepRef = useRef(step)
  stepRef.current = step

  // nowSec must keep advancing while live: useSeriesChunks decides chunk completeness (and the
  // newest chunk's one-time refetch) from it. Tick once per step, at most every 10 s.
  const [nowSec, setNowSec] = useState(() => Math.floor(Date.now() / 1000))
  useEffect(() => {
    setNowSec(Math.floor(Date.now() / 1000))
    if (!win.live) return
    let chunkIdx = Math.floor(Date.now() / 1000 / (step * 500))
    const id = window.setInterval(() => {
      const now = Math.floor(Date.now() / 1000)
      setNowSec(now)
      // A pinned window follows the clock: when now crosses a chunk boundary, move the visible
      // range so the new newest chunk gets loaded (the charts themselves are kept at now by
      // series.update and shiftVisibleRangeOnNewBar).
      const idx = Math.floor(now / (step * 500))
      if (idx !== chunkIdx && timeWindowStore.state.live) {
        chunkIdx = idx
        setVisible(v => ({ from: now - (v.to - v.from), to: now }))
      }
    }, Math.min(step, 10) * 1000)
    return () => window.clearInterval(id)
  }, [win.live, step])

  const chunks = useMemo(() => !measured ? [] : chunksFor(visible.from, visible.to, step, nowSec),
    // nowSec only matters when it crosses a chunk boundary
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [measured, visible.from, visible.to, step, Math.floor(nowSec / (step * 500))])

  // User zoom/pan on any chart → visible range → step, chunks and the shared window.
  const debounce = useRef<number | undefined>(undefined)
  const group = useMemo(() => new ChartSyncGroup(r => {
    window.clearTimeout(debounce.current)
    debounce.current = window.setTimeout(() => {
      let range = r
      if (range.to - range.from > RETENTION_SECONDS) {
        range = { from: range.to - RETENTION_SECONDS, to: range.to }
        group.setRange(range)
      }
      setVisible(range)
      const atRightEdge = range.to >= Date.now() / 1000 - 2 * stepRef.current
      if (timeWindowStore.state.live && atRightEdge) setLiveSpan((range.to - range.from) * 1000)
      else setWindow(range.from * 1000, range.to * 1000)   // scrolling back unpins
    }, 150)
  // the group lives for the page; everything it reads is a ref or a module store
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }), [])

  useEffect(() => () => window.clearTimeout(debounce.current), [])
  useEffect(() => { group.setTolerance(step) }, [group, step])

  // Window store (URL, presets, Live) → charts.
  // Live pins by setting the range, never with lightweight-charts' scrollToRealTime(): that one animates
  // from the chart's current (not yet applied) offset over 400 ms, overriding this setRange, and its frames
  // reach the group as user moves, which stops the other charts' animations and unpins the window again.
  const storeKey = win.live ? `live:${win.spanMs}` : `${win.from}-${win.to}`
  useEffect(() => {
    const now = Date.now()
    const next = win.live
      ? { from: (now - win.spanMs) / 1000, to: now / 1000 }
      : { from: win.from / 1000, to: win.to / 1000 }
    const cur = group.currentRange()
    const tol = stepRef.current
    if (cur && Math.abs(cur.from - next.from) <= tol && Math.abs(cur.to - next.to) <= tol) return
    setVisible(next)
    // the live pin keeps the usual 2-bar right margin, as MetricChart's re-pin after setData does
    group.setRange(win.live ? { from: next.from, to: next.to + 2 * tol } : next)
  // storeKey summarises the window
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [storeKey, group])

  return (
    <Layout>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, marginBottom: 12, flexWrap: 'wrap' }}>
        <h1 style={pageTitle}>Metrics</h1>
        <span data-testid="metrics-step" style={{ fontFamily: 'var(--font-mono)', fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)' }}>
          step {formatStep(step)}
        </span>
        <label style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)', display: 'flex', gap: 6, alignItems: 'center' }}>
          Topic
          <select aria-label="Topic" value={topic} onChange={e => setTopic(e.target.value)}>
            <option value="">All topics</option>
            {(topics.data ?? []).map(t => <option key={t.topic} value={t.topic}>{t.topic}</option>)}
          </select>
        </label>
        <Link to="/metrics/prometheus" style={{ marginLeft: 'auto', fontSize: 'var(--type-caption-size)' }}>
          Instant view (Prometheus)
        </Link>
      </div>
      <TimeWindowBar />
      <TelemetryUnavailableBanner />
      <MetricsStreamProvider live={win.live}>
        <div ref={gridRef} style={{ display: 'grid', gridTemplateColumns: '1fr', gap: 16 }}>
          {measured && CHARTS.map(def => (
            <MetricChart
              key={`${def.id}|${topic}`}
              def={def}
              spec={{ name: def.name, tags: topic ? { topic } : {}, agg: def.agg }}
              step={step}
              chunks={chunks}
              nowSec={nowSec}
              live={win.live}
              group={group}
            />
          ))}
        </div>
      </MetricsStreamProvider>
    </Layout>
  )
}
