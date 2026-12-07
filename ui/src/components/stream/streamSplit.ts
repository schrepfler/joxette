import { entityTypeOf, NONE_LANE, type FilterChip, type LaneDimension, type StreamSource } from '../../api/streamTimeline'
import { swatchCss } from './streamDraw'
import { emptyStreamState, type StreamUrlState } from './streamUrlState'

/** Drag data type of an Alt-drag that splits a lane out into a new timeline. */
export const SPLIT_DND_TYPE = 'stream-lane-split'
const MAX_PINNED = 50

export interface LaneDrag { type: typeof SPLIT_DND_TYPE; panel: number; lane: string; lanesBy: LaneDimension; source: StreamSource }

export function isLaneDrag(data: Record<string | symbol, unknown>): data is LaneDrag & Record<string | symbol, unknown> {
  return data.type === SPLIT_DND_TYPE && typeof data.lane === 'string' && typeof data.lanesBy === 'string'
    && typeof data.panel === 'number' && typeof data.source === 'object' && data.source !== null
}

/**
 * The timeline a dragged lane opens: an entity, a topic, or the same source and lanes with the lane pinned on top and
 * a dim chip on it. The lanes are kept so the chip matches through the lane (events carry no headers to match it by).
 * The entity dimension's `(none)` lane names no entity, and a topic lane of an entity (type) source may name an
 * entity_only topic (not a valid topics source), so both take the last form.
 */
export function panelFromLane(d: LaneDrag): StreamUrlState {
  const s = emptyStreamState()
  const type = entityTypeOf(d.lanesBy)
  if (type !== null && d.lane !== NONE_LANE) return { ...s, source: { kind: 'entity', type, id: d.lane }, lanesBy: 'topic' }
  // Only a topics source opens a lone topic: an entity_only topic is no topics source, so an entity (type) source keeps itself.
  if (d.lanesBy === 'topic' && d.source.kind === 'topics') return { ...s, source: { kind: 'topics', topics: [d.lane] } }
  return { ...s, source: d.source, lanesBy: d.lanesBy, pinned: [d.lane], filters: [{ mode: 'dim', key: d.lanesBy, value: d.lane }] }
}

/** A lane dropped on another panel: pinned there (and unhidden) when that panel uses the same lanes, else a dim chip. */
export function dropOnPanel(target: StreamUrlState, targetLanesBy: LaneDimension, d: LaneDrag): StreamUrlState {
  if (targetLanesBy === d.lanesBy) {
    const hidden = target.hidden.includes(d.lane)
    if (target.pinned.includes(d.lane) && !hidden) return target
    return {
      ...target,
      pinned: target.pinned.includes(d.lane) ? target.pinned : [...target.pinned, d.lane].slice(0, MAX_PINNED),
      hidden: hidden ? target.hidden.filter(x => x !== d.lane) : target.hidden,
    }
  }
  const chip: FilterChip = { mode: 'dim', key: d.lanesBy, value: d.lane }
  return target.filters.some(c => c.mode === chip.mode && c.key === chip.key && c.value === chip.value)
    ? target : { ...target, filters: [...target.filters, chip] }
}

/** The Alt-drag preview: label and swatch, plus the lane's bitmap when there is one. Theme tokens are global (design/tokens.css). */
export function renderLanePreview(container: HTMLElement, lane: { label: string; colour: string }, snapshot: HTMLCanvasElement | null): void {
  const box = document.createElement('div')
  box.className = 'sv-drag-preview'
  box.dataset.testid = 'stream-drag-preview'
  const head = document.createElement('div')
  head.className = 'sv-drag-preview-head'
  const swatch = document.createElement('span')
  swatch.className = 'sv-swatch'
  swatch.style.background = lane.colour
  const name = document.createElement('span')
  name.textContent = lane.label
  head.append(swatch, name)
  box.append(head)
  if (snapshot) {
    snapshot.className = 'sv-drag-preview-strip'
    box.append(snapshot)
  }
  container.append(box)
}

/** Drag data type of a legend entry dragged out into a new timeline (no modifier key). */
export const LEGEND_DND_TYPE = 'stream-legend-group'

/** A dragged legend entry. A type alias (not an interface), so it is a pragmatic-drag-and-drop data record. */
export type LegendDrag = {
  type: typeof LEGEND_DND_TYPE
  panel: number
  source: StreamSource
  /** The dragged panel's lanes: the new panel keeps them. */
  lanesBy: LaneDimension
  /** The colour dimension, and the dragged entry's value. */
  dimension: LaneDimension
  value: string
}

export function legendDragData(ctx: { panel: number; source: StreamSource; lanesBy: LaneDimension }, dimension: LaneDimension,
  value: string): LegendDrag {
  return { type: LEGEND_DND_TYPE, panel: ctx.panel, source: ctx.source, lanesBy: ctx.lanesBy, dimension, value }
}

export function isLegendDrag(data: Record<string | symbol, unknown>): data is LegendDrag & Record<string | symbol, unknown> {
  return data.type === LEGEND_DND_TYPE && typeof data.panel === 'number' && typeof data.source === 'object' && data.source !== null
    && typeof data.lanesBy === 'string' && typeof data.dimension === 'string' && typeof data.value === 'string'
}

/** A drag that opens a new timeline: an Alt-dragged lane or a legend entry. */
export function isSplitDrag(data: Record<string | symbol, unknown>): boolean {
  return isLaneDrag(data) || isLegendDrag(data)
}

/** The timeline a legend entry opens: the same source, lanes and colour, keeping only that colour group (an `only` chip). */
export function panelFromLegend(d: Pick<LegendDrag, 'source' | 'lanesBy' | 'dimension' | 'value'>): StreamUrlState {
  return {
    ...emptyStreamState(), source: d.source, lanesBy: d.lanesBy, colourBy: d.dimension,
    filters: [{ mode: 'only', key: d.dimension, value: d.value }],
  }
}

/** The legend drag preview: the swatch and value, themed like the lane drag preview. */
export function renderLegendPreview(container: HTMLElement, value: string): void {
  const box = document.createElement('div')
  box.className = 'sv-drag-preview'
  box.dataset.testid = 'stream-legend-drag-preview'
  const head = document.createElement('div')
  head.className = 'sv-drag-preview-head'
  const swatch = document.createElement('span')
  swatch.className = 'sv-swatch'
  Object.assign(swatch.style, swatchCss(value))
  const name = document.createElement('span')
  name.textContent = value
  head.append(swatch, name)
  box.append(head)
  container.append(box)
}
