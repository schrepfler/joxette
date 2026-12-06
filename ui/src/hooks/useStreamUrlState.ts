import { useCallback, useMemo } from 'react'
import { useRouter, useRouterState } from '@tanstack/react-router'
import { applyStreamToSearch, parseStreamSearch, type StreamUrlState } from '../components/stream/streamUrlState'

/**
 * The stream view's URL state. The URL is the single source of truth: the state is derived from the
 * router's search string (so the first render already reflects it) and writes replace the history entry.
 * `update` reads the live location when called, so back-to-back updates compose and never echo stale state.
 */
export function useStreamUrlState(): [StreamUrlState, (update: (s: StreamUrlState) => StreamUrlState) => void] {
  const router = useRouter()
  const searchStr = useRouterState({ select: s => s.location.searchStr })
  const state = useMemo(() => parseStreamSearch(searchStr), [searchStr])
  const set = useCallback((update: (s: StreamUrlState) => StreamUrlState) => {
    const loc = router.history.location
    const next = applyStreamToSearch(loc.search, update(parseStreamSearch(loc.search)))
    if (next !== loc.search) router.history.replace(`${loc.pathname}${next}${loc.hash}`)
  }, [router])
  return [state, set]
}
