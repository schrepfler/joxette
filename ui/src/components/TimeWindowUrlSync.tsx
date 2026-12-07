import { replaceUrlInPlace } from '../hooks/replaceUrlInPlace'
import { useEffect, useRef } from 'react'
import { Debouncer } from '@tanstack/pacer'
import { useRouter, useRouterState } from '@tanstack/react-router'
import { applyWindowToSearch, parseWindowSearch, setWindow, timeWindowStore, URL_SPAN_BOUNDS, type TimeWindowState } from '../stores/timeWindow'

type AppRouter = ReturnType<typeof useRouter>
type UrlWindow = { from: number; to: number } | null

/**
 * A gesture (drag, wheel, key repeat) changes the window on every event. The store follows at once;
 * the URL only once the window has been still this long, and on pointerup / pagehide. Browsers throttle
 * history updates (Chromium ignores them past ~200 per 10 s; WebKit has thrown SecurityError).
 */
export const URL_WRITE_SETTLE_MS = 250

const sameWindow = (a: UrlWindow, b: UrlWindow) => a === b || (!!a && !!b && a.from === b.from && a.to === b.to)

function writeUrl(router: AppRouter, s: TimeWindowState): UrlWindow {
  const loc = router.history.location
  const next = applyWindowToSearch(loc.search, s)
  if (next !== loc.search) replaceUrlInPlace(router, `${loc.pathname}${next}${loc.hash}`)
  return parseWindowSearch(next)
}

/**
 * Keeps the shared time window and ?from=&to= in step. Mounted once, in the root route.
 *
 * The throttle lives here, not in the callers: every writer of the window (stream timeline gestures,
 * the metrics charts' brush, TimeWindowBar) goes through the store, and this is the one place that
 * turns store changes into history writes. Store readers are unaffected; only the URL lags a gesture.
 */
export function TimeWindowUrlSync() {
  const router = useRouter()
  const searchStr = useRouterState({ select: s => s.location.searchStr })
  const initialised = useRef(false)
  /**
   * The window this component last wrote to, or adopted from, the URL. While a write is pending the URL
   * still carries it; another URL change in that time (a `sel` write) must not snap the store back to it.
   */
  const lastWritten = useRef<UrlWindow>(null)
  const writerRef = useRef<Debouncer<() => void> | null>(null)
  if (writerRef.current === null) {
    writerRef.current = new Debouncer(() => { lastWritten.current = writeUrl(router, timeWindowStore.state) }, { wait: URL_WRITE_SETTLE_MS })
  }
  const writer = writerRef.current

  // URL → store
  useEffect(() => {
    const parsed = parseWindowSearch(router.history.location.search)
    const s = timeWindowStore.state
    if (!initialised.current) {
      initialised.current = true
      if (parsed) {
        lastWritten.current = parsed
        setWindow(parsed.from, parsed.to, URL_SPAN_BOUNDS)
      } else if (!s.live) {
        writer.cancel()
        lastWritten.current = writeUrl(router, s)
      }
      return
    }
    if (parsed) {
      if (sameWindow(parsed, lastWritten.current)) return
      lastWritten.current = parsed
      writer.cancel()
      if (s.live || s.from !== parsed.from || s.to !== parsed.to) setWindow(parsed.from, parsed.to, URL_SPAN_BOUNDS)
    } else if (!s.live) {
      // A page without params keeps the pinned window: write it now, not after the settle delay.
      writer.cancel()
      lastWritten.current = writeUrl(router, s)
    }
  }, [searchStr, router, writer])

  // store → URL (coalesced)
  useEffect(() => {
    // Only real changes: @tanstack/store notifies subscribers on other stores' flushes too (the
    // debouncer's own state store), which would otherwise re-arm the write after every write.
    let seen = timeWindowStore.state
    const sub = timeWindowStore.subscribe(() => {
      const next = timeWindowStore.state
      if (next === seen) return
      const flip = next.live !== seen.live
      seen = next
      if (flip) {
        // Live ↔ pinned is a single, discrete step (the Live button, the first move of a pan), never a
        // burst: write it at once, as before. The /metrics charts rely on that write's re-render to
        // re-pin to now after Live. Only moves of a pinned window are coalesced.
        writer.cancel()
        lastWritten.current = writeUrl(router, next)
      } else {
        writer.maybeExecute()
      }
    })
    const flush = () => writer.flush()
    window.addEventListener('pointerup', flush)
    window.addEventListener('pointercancel', flush)
    window.addEventListener('pagehide', flush)
    return () => {
      sub.unsubscribe()
      window.removeEventListener('pointerup', flush)
      window.removeEventListener('pointercancel', flush)
      window.removeEventListener('pagehide', flush)
      // The last move of a gesture is not lost when the page unmounts (a pending write lands on this entry).
      writer.flush()
    }
  }, [writer, router])

  // Back / forward / go: the entry returned to is the user's, not ours. A pending write would land the
  // newer window on it, and an equal lastWritten would make the URL → store effect ignore it.
  useEffect(() => router.history.subscribe(({ action }) => {
    if (action.type === 'BACK' || action.type === 'FORWARD' || action.type === 'GO') {
      writer.cancel()
      lastWritten.current = null
    }
  }), [writer, router])

  return null
}
