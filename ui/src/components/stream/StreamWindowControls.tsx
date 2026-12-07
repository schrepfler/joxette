import { useEffect, useRef, useState } from 'react'
import type { StreamSource } from '../../api/streamTimeline'
import { goLive, resolveWindow, setWindow, timeWindowStore, URL_SPAN_BOUNDS, useTimeWindowState } from '../../stores/timeWindow'
import { clearViewHistory, popView, pushView, useCanGoBack } from '../../stores/streamViewHistory'
import { TimeWindowBar } from '../TimeWindowBar'
import { fitRangeOutcomeAll } from './streamView'

export interface StreamWindowControlsProps {
  sources: StreamSource[]
  /** Another error for the same alert slot (a single timeline's data error); it wins over a Fit message. */
  error?: string | null
}

/** Back, Fit (across every source on the page) and the shared time window. */
export function StreamWindowControls({ sources, error: otherError = null }: StreamWindowControlsProps) {
  const win = useTimeWindowState()
  const canBack = useCanGoBack()
  const [fitError, setError] = useState<string | null>(null)
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  const sourcesId = sources.map(s => JSON.stringify(s)).join('|')
  // A Fit message is about the view it was asked from: clear it once the window or the sources change.
  useEffect(() => setError(null), [win.live, win.from, win.to, win.spanMs, sourcesId])
  const span = win.live || win.from === null || win.to === null ? win.spanMs : win.to - win.from
  const back = () => {
    const v = popView()
    if (v) setWindow(v.t0, v.t1, URL_SPAN_BOUNDS)
  }
  // No endpoint gives an entity type's recorded range yet: with only such sources there is nothing to fit.
  const noRange = sources.length > 0 && sources.every(s => s.kind === 'entityType')
  const fit = async () => {
    if (sources.length === 0 || noRange) return
    setError(null)
    // The view Fit was pressed on (resolved now: a live window moves with the clock), for Back.
    const { from, to } = resolveWindow(timeWindowStore.state, Date.now())
    const { view, unavailable } = await fitRangeOutcomeAll(sources)
    if (!mounted.current) return
    if (view) {
      pushView({ t0: from, t1: to })
      setWindow(view.t0, view.t1, URL_SPAN_BOUNDS)
    } else {
      setError(unavailable ? 'Recordings are unavailable right now; try Fit again later' : 'No recorded range to fit')
    }
  }
  return (
    <>
      <button type="button" className="sv-back" onClick={back} disabled={!canBack} aria-label="Back to the previous view"
        title="Back to the previous view" data-testid="stream-back">←</button>
      <button type="button" onClick={() => void fit()} data-testid="stream-fit" disabled={noRange}
        title={noRange ? 'No time range for an entity type source yet' : 'Fit the whole recording'}>Fit</button>
      {/* TimeWindowBar's goLive() runs before onLive and clamps to the metrics span limits; restore the timeline's
          span, read from the window state as rendered (the span does not depend on the clock). */}
      <TimeWindowBar compact onLive={() => { clearViewHistory(); goLive(span, URL_SPAN_BOUNDS) }} />
      {(otherError ?? fitError) && <span className="sv-error" role="alert">{otherError ?? fitError}</span>}
    </>
  )
}
