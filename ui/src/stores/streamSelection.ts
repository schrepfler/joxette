import { Store } from '@tanstack/store'
import { useSyncExternalStore } from 'react'

/**
 * Which stacked timeline made the latest selection. One side panel is open at a time: when another panel
 * selects, a panel drops its own selection, including a ?sel= write still waiting to settle (it would
 * otherwise land later, reopen this panel and close the newer one).
 */
export const streamSelectionOwner = new Store<{ panel: number | null; seq: number }>({ panel: null, seq: 0 })

export const claimSelection = (panel: number) => streamSelectionOwner.setState(s => ({ panel, seq: s.seq + 1 }))

export function useSelectionOwner(): { panel: number | null; seq: number } {
  return useSyncExternalStore(
    cb => streamSelectionOwner.subscribe(cb).unsubscribe,
    () => streamSelectionOwner.state,
  )
}
