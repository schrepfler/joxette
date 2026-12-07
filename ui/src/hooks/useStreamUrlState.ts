import { replaceUrlInPlace } from './replaceUrlInPlace'
import { useCallback, useMemo, useSyncExternalStore } from 'react'
import { useRouter } from '@tanstack/react-router'
import {
  applyPanelsToSearch, applyStreamToSearch, parsePanels, parseStreamSearch, type StreamUrlState,
} from '../components/stream/streamUrlState'

/**
 * One panel's URL state (`p<panel>.*` params; legacy unprefixed params read as panel 0). The URL is the single
 * source of truth, read from the router history's RAW search string (the router's own `searchStr` is
 * JSON-normalised: repeated params collapse into arrays and number-like values are rewritten). Writes replace the
 * history entry. `update` reads the live location when called, so back-to-back updates compose.
 */
export function useStreamUrlState(panel = 0): [StreamUrlState, (update: (s: StreamUrlState) => StreamUrlState) => void] {
  const router = useRouter()
  const raw = useSyncExternalStore(cb => router.history.subscribe(cb), () => router.history.location.search)
  const state = useMemo(() => parseStreamSearch(raw, panel), [raw, panel])
  const set = useCallback((update: (s: StreamUrlState) => StreamUrlState) => {
    const loc = router.history.location
    const next = applyStreamToSearch(loc.search, update(parseStreamSearch(loc.search, panel)), panel)
    if (next !== loc.search) replaceUrlInPlace(router, `${loc.pathname}${next}${loc.hash}`)
  }, [router, panel])
  return [state, set]
}

/** All panels at once (add, remove, move). */
export function usePanelsUrlState(): [StreamUrlState[], (update: (ps: StreamUrlState[]) => StreamUrlState[]) => void] {
  const router = useRouter()
  const raw = useSyncExternalStore(cb => router.history.subscribe(cb), () => router.history.location.search)
  const panels = useMemo(() => parsePanels(raw), [raw])
  const set = useCallback((update: (ps: StreamUrlState[]) => StreamUrlState[]) => {
    const loc = router.history.location
    const next = applyPanelsToSearch(loc.search, update(parsePanels(loc.search)))
    if (next !== loc.search) replaceUrlInPlace(router, `${loc.pathname}${next}${loc.hash}`)
  }, [router])
  return [panels, set]
}
