import { emptyStreamState, MAX_PANELS, type StreamUrlState } from './streamUrlState'

/** Appends a panel; null when the page already holds MAX_PANELS. */
export function addPanel(panels: StreamUrlState[], s: StreamUrlState): StreamUrlState[] | null {
  return panels.length >= MAX_PANELS ? null : [...panels, s]
}

/** Removes panel `i`; the page always keeps one (empty) panel. */
export function removePanel(panels: StreamUrlState[], i: number): StreamUrlState[] {
  const rest = panels.filter((_, j) => j !== i)
  return rest.length ? rest : [emptyStreamState()]
}

/** Swaps panel `i` with its neighbour in `dir`; unchanged at either end. */
export function movePanel(panels: StreamUrlState[], i: number, dir: -1 | 1): StreamUrlState[] {
  const j = i + dir
  if (j < 0 || j >= panels.length) return panels
  const out = [...panels]
  ;[out[i], out[j]] = [out[j], out[i]]
  return out
}
