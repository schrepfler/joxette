import { useCallback, useMemo, useSyncExternalStore } from 'react'
import { useRouter } from '@tanstack/react-router'
import { applyStreamToSearch, parseStreamSearch, type StreamUrlState } from '../components/stream/streamUrlState'

/**
 * The stream view's URL state. The URL is the single source of truth, read from the router history's
 * RAW search string (the router's own `searchStr` is JSON-normalised: repeated params collapse into
 * arrays and number-like values are rewritten). Writes replace the history entry. `update` reads the
 * live location when called, so back-to-back updates compose.
 */
export function useStreamUrlState(): [StreamUrlState, (update: (s: StreamUrlState) => StreamUrlState) => void] {
  const router = useRouter()
  const raw = useSyncExternalStore(
    cb => router.history.subscribe(cb),
    () => router.history.location.search,
  )
  const state = useMemo(() => parseStreamSearch(raw), [raw])
  const set = useCallback((update: (s: StreamUrlState) => StreamUrlState) => {
    const loc = router.history.location
    const next = applyStreamToSearch(loc.search, update(parseStreamSearch(loc.search)))
    if (next !== loc.search) router.history.replace(`${loc.pathname}${next}${loc.hash}`)
  }, [router])
  return [state, set]
}
