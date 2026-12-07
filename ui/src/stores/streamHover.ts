import { Store } from '@tanstack/store'
import { useSyncExternalStore } from 'react'

export interface StreamHover { t: number | null; panel: number | null }

/** The time under the pointer in one panel, drawn as a crosshair in the others. */
export const streamHoverStore = new Store<StreamHover>({ t: null, panel: null })

export const setHover = (panel: number, t: number | null) =>
  streamHoverStore.setState(s => (s.t === t && s.panel === panel ? s : { t, panel }))

export function useStreamHover(): StreamHover {
  return useSyncExternalStore(
    cb => streamHoverStore.subscribe(cb).unsubscribe,
    () => streamHoverStore.state,
  )
}
