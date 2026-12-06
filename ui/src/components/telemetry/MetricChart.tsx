import { useEffect, useRef } from 'react'
import {
  createChart, LineSeries, ColorType, CrosshairMode, LineStyle,
  type IChartApi, type ISeriesApi, type LineData, type WhitespaceData, type UTCTimestamp,
  type LogicalRange, type MouseEventParams, type Time,
} from 'lightweight-charts'
import { TelemetryUnavailableError, type SeriesAgg, type SeriesBucket, type SeriesSpec } from '../../api/telemetry'
import { useSeriesChunks } from '../../hooks/useSeriesChunks'
import { useLiveSeries } from '../../hooks/useLiveSeries'
import { densifyBuckets, gapBucketAt, logicalToTime, mergeBuckets, pruneExtras, timeToLogical, toSeconds } from '../../lib/telemetryStep'
import { near, type ChartSyncGroup, type SyncMember, type TimeRange } from '../../lib/chartSync'
import { ErrorMessage } from '../ErrorMessage'
import { cardStyle } from '../../styles/shared'

export interface ChartDef {
  id: string
  title: string
  subtitle: string
  name: string
  /** How a gauge combines several matching series: sum for totals, avg for latencies; none for counters. */
  agg?: SeriesAgg
  format: (value: number, unit: string | null) => string
}

interface Props {
  def: ChartDef
  spec: SeriesSpec
  step: number
  chunks: number[]
  nowSec: number
  live: boolean
  group: ChartSyncGroup
}

type Point = LineData<Time> | WhitespaceData<Time>

/** A gap is a whitespace point (time only), never a 0. */
function point(b: SeriesBucket, field: 'value' | 'max'): Point {
  const time = toSeconds(b.t) as UTCTimestamp
  const v = b[field]
  return v === null ? { time } : { time, value: v }
}

interface ThemeColors { text: string; rule: string; main: string; max: string }

/** Canvas cannot use var(...), so the design tokens are resolved on the live element (dark mode included). */
function readTheme(el: HTMLElement): ThemeColors {
  const s = getComputedStyle(el)
  const get = (name: string) => s.getPropertyValue(name).trim()
  return { text: get('--ink-tertiary'), rule: get('--rule'), main: get('--chart-cat-1'), max: get('--chart-cat-3') }
}

/**
 * One telemetry chart. Wheel zooms around the cursor, drag pans, pinch zooms; the visible range
 * and the crosshair are shared through the ChartSyncGroup. Data is a regular grid (gaps are
 * whitespace points), so a logical bar index maps to time as t0 + index x step.
 */
export function MetricChart({ def, spec, step, chunks, nowSec, live, group }: Props) {
  const el = useRef<HTMLDivElement>(null)
  const chartRef = useRef<IChartApi | null>(null)
  const mainRef = useRef<ISeriesApi<'Line'> | null>(null)
  const maxRef = useRef<ISeriesApi<'Line'> | null>(null)
  const memberRef = useRef<SyncMember | null>(null)
  const dataRef = useRef(new Map<number, SeriesBucket>())
  /** Buckets that arrived outside the chunks (pushes and gap refetches); merged after the chunks. */
  const extraRef = useRef(new Map<number, SeriesBucket>())
  const t0Ref = useRef<number | null>(null)
  const lastTRef = useRef<number | null>(null)
  const applyingRef = useRef(false)
  const rafRef = useRef<number | null>(null)
  const stepRef = useRef(step)
  stepRef.current = step
  /** The step the data on the chart is laid out with; the logical-index mapping must use this, not the prop. */
  const gridStepRef = useRef(step)
  const liveRef = useRef(live)
  liveRef.current = live
  /** When the user last moved the range; a re-pin right after would snap a pan back. */
  const userRangeAtRef = useRef(0)
  /** The range most recently applied programmatically (setData round trip); echoes of it are not user moves. */
  const appliedRef = useRef<TimeRange | null>(null)
  /** Last pointer, wheel or touch activity on the chart; only a change near this is a user move while applying. */
  const pointerAtRef = useRef(0)
  const pressedRef = useRef<() => boolean>(() => false)
  const publishRef = useRef<() => void>(() => {})

  const { buckets, kind, unit, error, loading } = useSeriesChunks(spec, step, chunks, nowSec)
  const loadingRef = useRef(loading)
  loadingRef.current = loading
  const chunkCountRef = useRef(buckets.length)
  chunkCountRef.current = buckets.length
  const bucketsRef = useRef(buckets)
  bucketsRef.current = buckets
  const kindRef = useRef(kind)
  kindRef.current = kind
  const unitRef = useRef(unit)
  unitRef.current = unit

  // Create the chart once per (group, chart id).
  useEffect(() => {
    const container = el.current
    if (!container) return
    const theme = readTheme(container)
    const chart = createChart(container, {
      autoSize: true,
      layout: { attributionLogo: true, background: { type: ColorType.Solid, color: 'transparent' }, ...(theme.text && { textColor: theme.text }) },
      ...(theme.rule && { grid: { vertLines: { color: theme.rule }, horzLines: { color: theme.rule } } }),
      crosshair: { mode: CrosshairMode.Normal },
      timeScale: { timeVisible: true, secondsVisible: true, rightOffset: 2, shiftVisibleRangeOnNewBar: true },
      handleScroll: { mouseWheel: false, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: false },
      handleScale: { mouseWheel: true, pinch: true, axisPressedMouseMove: true },
    })
    const priceFormat = { type: 'custom' as const, minMove: 0.01, formatter: (p: number) => def.format(p, unitRef.current) }
    const main = chart.addSeries(LineSeries, {
      lineWidth: 2, priceLineVisible: false, priceFormat, ...(theme.main && { color: theme.main }),
    })
    const max = chart.addSeries(LineSeries, {
      lineWidth: 1, lineStyle: LineStyle.Dotted, priceLineVisible: false, lastValueVisible: false, priceFormat,
      ...(theme.max && { color: theme.max }),
    })

    const member: SyncMember = {
      getRange: () => {
        const lr = chart.timeScale().getVisibleLogicalRange()
        const t0 = t0Ref.current
        if (!lr || t0 === null) return null
        return logicalToTime(lr, t0, gridStepRef.current)
      },
      setRange: r => {
        const t0 = t0Ref.current
        if (t0 === null) return
        chart.timeScale().setVisibleLogicalRange(timeToLogical(r, t0, gridStepRef.current))
      },
      showCrosshairAt: time => {
        const b = dataRef.current.get(time)
        if (b && b.value !== null) chart.setCrosshairPosition(b.value, time as UTCTimestamp, main)
        else chart.clearCrosshairPosition()
      },
      hideCrosshair: () => chart.clearCrosshairPosition(),
      scrollToRealTime: () => chart.timeScale().scrollToRealTime(),
    }
    // Test/diagnostic hook: the canvas cannot be inspected, so the visible range and step are mirrored on the container.
    const publish = () => {
      const r = member.getRange()
      if (r) { container.dataset.visibleFrom = String(r.from); container.dataset.visibleTo = String(r.to) }
      container.dataset.step = String(gridStepRef.current)
    }
    publishRef.current = publish
    const onLogical = (lr: LogicalRange | null) => {
      if (lr) publish()
      if (!lr) return
      const r = member.getRange()
      if (applyingRef.current) {
        // Inside the apply window only a real user move counts: an echo (or clamp) of what we just applied is not intent.
        const applied = appliedRef.current
        const userActive = pressedRef.current() || Date.now() - pointerAtRef.current < 500
        if (!userActive || !r || (applied && near(applied, r, stepRef.current))) return
      }
      userRangeAtRef.current = Date.now()
      if (r) group.rangeChanged(def.id, r)
    }
    // A drag counts as user activity from pointerdown until shortly after pointerup (hover alone does not).
    let pressed = false
    const markPointer = () => { pointerAtRef.current = Date.now() }
    const onDown = () => { pressed = true; markPointer() }
    const onUp = () => { pressed = false; markPointer() }
    const pointerEvents = ['wheel', 'touchstart', 'touchmove'] as const
    pointerEvents.forEach(n => container.addEventListener(n, markPointer, { passive: true }))
    container.addEventListener('pointerdown', onDown, { passive: true })
    window.addEventListener('pointerup', onUp)
    window.addEventListener('pointercancel', onUp)
    pressedRef.current = () => pressed
    const onCrosshair = (p: MouseEventParams<Time>) => group.crosshairMoved(def.id, p.time === undefined ? null : Number(p.time))

    // Re-read the tokens when the theme flips (data-theme / class on <html>, or the OS scheme).
    const applyTheme = () => {
      const t = readTheme(container)
      chart.applyOptions({
        ...(t.text && { layout: { textColor: t.text } }),
        ...(t.rule && { grid: { vertLines: { color: t.rule }, horzLines: { color: t.rule } } }),
      })
      if (t.main) main.applyOptions({ color: t.main })
      if (t.max) max.applyOptions({ color: t.max })
    }
    const mo = new MutationObserver(applyTheme)
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme', 'class'] })
    const mq = typeof window.matchMedia === 'function' ? window.matchMedia('(prefers-color-scheme: dark)') : null
    mq?.addEventListener('change', applyTheme)

    chartRef.current = chart
    mainRef.current = main
    maxRef.current = max
    memberRef.current = member
    const unregister = group.register(def.id, member)
    chart.timeScale().subscribeVisibleLogicalRangeChange(onLogical)
    chart.subscribeCrosshairMove(onCrosshair)
    return () => {
      pointerEvents.forEach(n => container.removeEventListener(n, markPointer))
      container.removeEventListener('pointerdown', onDown)
      window.removeEventListener('pointerup', onUp)
      window.removeEventListener('pointercancel', onUp)
      mo.disconnect()
      mq?.removeEventListener('change', applyTheme)
      chart.timeScale().unsubscribeVisibleLogicalRangeChange(onLogical)
      chart.unsubscribeCrosshairMove(onCrosshair)
      unregister()
      chart.remove()
      chartRef.current = null
      mainRef.current = null
      maxRef.current = null
      memberRef.current = null
      dataRef.current = new Map()
      t0Ref.current = null
      lastTRef.current = null
    }
  // def.format is read through unitRef/def at call time; the chart is rebuilt only per id/group
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [group, def.id])

  /** Replaces the whole series and keeps the user's zoom (or the live pin) across the setData. */
  const applyAll = (merged: SeriesBucket[]) => {
    const main = mainRef.current
    const max = maxRef.current
    const chart = chartRef.current
    const member = memberRef.current
    if (!main || !max || !chart || !member) return
    // Nothing loaded for the new step yet (live pushes alone don't count): keep showing the
    // previous data instead of a flash of just those few buckets.
    if (chunkCountRef.current === 0 && loadingRef.current && dataRef.current.size > 0) return
    const all = densifyBuckets(merged, stepRef.current)   // holes become gaps: a regular grid by construction
    const stepChanged = gridStepRef.current !== stepRef.current
    const hadRange = member.getRange() !== null
    // The group holds the intended range: every user move reports to it and so does every programmatic set.
    // The chart's own range is not reliable here: while the data does not yet reach the requested range (the
    // newest chunk is still loading) lightweight-charts clamps setVisibleLogicalRange, and reading that back
    // would turn the clamp into the new intent.
    const prior = group.currentRange() ?? member.getRange()
    applyingRef.current = true
    gridStepRef.current = stepRef.current
    dataRef.current = new Map(all.map(b => [toSeconds(b.t), b]))
    t0Ref.current = all.length > 0 ? toSeconds(all[0].t) : null
    lastTRef.current = all.length > 0 ? toSeconds(all[all.length - 1].t) : null
    main.setData(all.map(b => point(b, 'value')))
    max.setData(kindRef.current === 'GAUGE' ? all.map(b => point(b, 'max')) : [])
    const userMoving = Date.now() - userRangeAtRef.current < 500
    if (liveRef.current && (hadRange || stepChanged) && !userMoving) {
      if (prior) {
        const now = Math.floor(Date.now() / 1000)
        // Keep the time span, pinned at now, with the usual 2-bar right margin. Not scrollToRealTime():
        // it keeps the bar spacing, which lightweight-charts may have reset after setData.
        const target = { from: now - (prior.to - prior.from), to: now + 2 * stepRef.current }
        appliedRef.current = target
        member.setRange(target)
      } else {
        appliedRef.current = null
        chart.timeScale().scrollToRealTime()
      }
    } else if (prior) { appliedRef.current = prior; member.setRange(prior) }
    if (rafRef.current !== null) cancelAnimationFrame(rafRef.current)
    publishRef.current()
    rafRef.current = requestAnimationFrame(() => {
      rafRef.current = requestAnimationFrame(() => { applyingRef.current = false; rafRef.current = null; publishRef.current() })
    })
  }

  // While live a wheel zoom keeps the right edge at now (does not unpin); only a pan back unpins.
  useEffect(() => {
    chartRef.current?.applyOptions({ timeScale: { rightBarStaysOnScroll: live } })
  }, [live, group, def.id])

  // A new step starts a fresh grid; drop buckets of the old one.
  useEffect(() => { extraRef.current = new Map() }, [step])

  // Loaded chunks -> setData. Pushed buckets newer than the chunks survive a chunk change.
  useEffect(() => {
    pruneExtras(extraRef.current, buckets)
    applyAll(mergeBuckets([buckets, [...extraRef.current.values()]]))
    return () => { if (rafRef.current !== null) { cancelAnimationFrame(rafRef.current); rafRef.current = null; applyingRef.current = false } }
  // applyAll only reads refs and the stable group
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [buckets, kind, group, loading])

  // Live edge. A push goes through series.update(); a gap-refetch batch (historical) may reach
  // back and holds null buckets, so it is merged after the chunks and applied with setData.
  useLiveSeries(spec, step, live, (incoming, meta) => {
    const main = mainRef.current
    const max = maxRef.current
    if (!main || !max) return
    if (meta.historical) {
      for (const b of incoming) extraRef.current.set(toSeconds(b.t), b)
      if (gridStepRef.current !== stepRef.current && bucketsRef.current.length === 0) return   // kept for the first chunk of the new step
      applyAll(mergeBuckets([bucketsRef.current, [...extraRef.current.values()]]))
      return
    }
    if (gridStepRef.current !== stepRef.current) {   // chart still shows the old step: stash only
      for (const b of incoming) extraRef.current.set(toSeconds(b.t), b)
      return
    }
    const gauge = kindRef.current === 'GAUGE'
    for (const b of incoming) {
      const t = toSeconds(b.t)
      const last = lastTRef.current
      extraRef.current.set(t, b)
      if (last === null || t >= last) {
        dataRef.current.set(t, b)
        if (t0Ref.current === null) t0Ref.current = t
        if (last !== null) {
          for (let x = last + stepRef.current; x < t; x += stepRef.current) {
            dataRef.current.set(x, gapBucketAt(x))
            main.update({ time: x as UTCTimestamp })
            if (gauge) max.update({ time: x as UTCTimestamp })
          }
        }
        main.update(point(b, 'value'))
        if (gauge) max.update(point(b, 'max'))
        lastTRef.current = t
      } else {
        applyAll(mergeBuckets([bucketsRef.current, [...extraRef.current.values()]]))
      }
    }
  })

  return (
    <div style={{ ...cardStyle, padding: 12 }} data-testid={`metric-chart-${def.id}`}>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginBottom: 6 }}>
        <h3 style={{ margin: 0, fontSize: 'var(--type-body-size)', fontWeight: 600 }}>{def.title}</h3>
        <span style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)' }}>
          {def.subtitle}{unit ? ` · ${unit}` : ''}
        </span>
        {kind === null && buckets.length > 0 && (
          <span style={{ marginLeft: 'auto', fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)' }}>
            no data in this window
          </span>
        )}
      </div>
      {error && !(error instanceof TelemetryUnavailableError) && <ErrorMessage message={error.message} />}
      <div ref={el} data-testid={`metric-canvas-${def.id}`} style={{ height: 200, width: '100%' }} />
    </div>
  )
}
