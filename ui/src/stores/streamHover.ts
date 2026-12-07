import { Store } from '@tanstack/store'

export interface StreamHover { t: number | null; panel: number | null }

/**
 * The time under the pointer in one stacked panel, drawn as a crosshair in the others. Canvases read it through
 * `streamHoverStore.subscribe` (no React state), so a pointer move re-renders nothing.
 */
export const streamHoverStore = new Store<StreamHover>({ t: null, panel: null })

export const setHover = (panel: number, t: number | null) =>
  streamHoverStore.setState(s => (s.t === t && s.panel === panel ? s : { t, panel }))
