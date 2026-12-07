import { useEffect, useRef, useState } from 'react'
import type { StreamSource } from '../../api/streamTimeline'
import { goLive, resolveWindow, setWindow, URL_SPAN_BOUNDS, useTimeWindowState } from '../../stores/timeWindow'
import { clearViewHistory, popView, pushView, useCanGoBack } from '../../stores/streamViewHistory'
import { TimeWindowBar } from '../TimeWindowBar'
import { fitRangeOutcomeAll } from './streamView'

/** Back, Fit (across every source on the page) and the shared time window. */
export function StreamWindowControls({ sources }: { sources: StreamSource[] }) {
  const win = useTimeWindowState()
  const canBack = useCanGoBack()
  const [error, setError] = useState<string | null>(null)
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  const sourcesId = sources.map(s => JSON.stringify(s)).join('|')
  // A Fit message is about the view it was asked from: clear it once the window or the sources change.
  useEffect(() => setError(null), [win.live, win.from, win.to, win.spanMs, sourcesId])
  const now = resolveWindow(win, Date.now())
  const back = () => {
    const v = popView()
    if (v) setWindow(v.t0, v.t1, URL_SPAN_BOUNDS)
  }
  const fit = async () => {
    if (sources.length === 0) return
    setError(null)
    const from = now.from
    const to = now.to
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
      <button type="button" onClick={() => void fit()} data-testid="stream-fit" title="Fit the whole recording">Fit</button>
      {/* TimeWindowBar's goLive() keeps only the metrics span limits; keep the timeline's span. */}
      <TimeWindowBar onLive={() => { clearViewHistory(); goLive(now.to - now.from, URL_SPAN_BOUNDS) }} compact />
      {error && <span className="sv-error" role="alert">{error}</span>}
    </>
  )
}
