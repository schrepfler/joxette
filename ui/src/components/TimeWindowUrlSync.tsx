import { useEffect, useRef } from 'react'
import { useRouter, useRouterState } from '@tanstack/react-router'
import { applyWindowToSearch, parseWindowSearch, setWindow, timeWindowStore, URL_SPAN_BOUNDS, type TimeWindowState } from '../stores/timeWindow'

type AppRouter = ReturnType<typeof useRouter>

function writeUrl(router: AppRouter, s: TimeWindowState): void {
  const loc = router.history.location
  const next = applyWindowToSearch(loc.search, s)
  if (next === loc.search) return
  router.history.replace(`${loc.pathname}${next}${loc.hash}`)
}

/** Keeps the shared time window and ?from=&to= in step. Mounted once, in the root route. */
export function TimeWindowUrlSync() {
  const router = useRouter()
  const searchStr = useRouterState({ select: s => s.location.searchStr })
  const initialised = useRef(false)

  // URL → store
  useEffect(() => {
    const parsed = parseWindowSearch(router.history.location.search)
    const s = timeWindowStore.state
    if (!initialised.current) {
      initialised.current = true
      if (parsed) setWindow(parsed.from, parsed.to, URL_SPAN_BOUNDS)
      else if (!s.live) writeUrl(router, s)
      return
    }
    if (parsed) {
      if (s.live || s.from !== parsed.from || s.to !== parsed.to) setWindow(parsed.from, parsed.to, URL_SPAN_BOUNDS)
    } else if (!s.live) {
      writeUrl(router, s)
    }
  }, [searchStr, router])

  // store → URL
  useEffect(() => {
    const sub = timeWindowStore.subscribe(() => writeUrl(router, timeWindowStore.state))
    return () => sub.unsubscribe()
  }, [router])

  return null
}
