import { entityTypeOf, type FieldsResponse, type LaneDimension, type StreamSource } from '../../api/streamTimeline'
import { parseDimension } from './streamUrlState'

export const GROUPING_KEY_PREFIX = 'joxette.timeline.grouping.'

export interface Grouping { lanesBy: LaneDimension; colourBy: LaneDimension | null }
type Storage = { getItem(k: string): string | null; setItem(k: string, v: string): void }
/** The parts of a FieldsResponse the default needs (readonly, so constant test data fits too). */
type FieldsLike = { readonly entityTypes: readonly string[]; readonly messageTypes: FieldsResponse['messageTypes'] }

function browserStorage(): Storage | null {
  try {
    return window.localStorage
  } catch {
    return null
  }
}

/** The sorted topic list, `entity:<type>` for one entity, or `entities:<type>` for every entity of a type. */
export function sourceKey(s: StreamSource): string {
  if (s.kind === 'entityType') return `entities:${s.type}`
  return s.kind === 'topics' ? [...s.topics].sort().join(',') : `entity:${s.type}`
}

export function readGrouping(s: StreamSource, storage: Storage | null = browserStorage()): Grouping | null {
  try {
    const raw = storage?.getItem(GROUPING_KEY_PREFIX + sourceKey(s))
    if (!raw) return null
    const v = JSON.parse(raw) as { lanesBy?: unknown; colourBy?: unknown }
    const lanesBy = parseDimension(typeof v.lanesBy === 'string' ? v.lanesBy : null)
    if (!lanesBy) return null
    return { lanesBy, colourBy: parseDimension(typeof v.colourBy === 'string' ? v.colourBy : null) }
  } catch {
    return null
  }
}

export function writeGrouping(s: StreamSource, g: Grouping, storage: Storage | null = browserStorage()): void {
  try {
    storage?.setItem(GROUPING_KEY_PREFIX + sourceKey(s), JSON.stringify({ lanesBy: g.lanesBy, colourBy: g.colourBy }))
  } catch {
    // private mode, quota, blocked storage: the default is used next time
  }
}

/**
 * Spec §1, colour first: a first visit lanes every source kind by `topic` (one topic is one lane) and colours by the
 * message type when the sample has one, else by an entity type (an entity type source's own; for topics the first
 * routed one, when it is a valid dimension), else not at all. Without /timeline/fields (it failed) there is no colour.
 * A single-entity source never gets an entity colour (the server answers 400).
 */
export function firstVisitGrouping(s: StreamSource, fields: FieldsLike | null): Grouping {
  if (!fields) return { lanesBy: 'topic', colourBy: null }
  if (fields.messageTypes) return { lanesBy: 'topic', colourBy: 'messageType' }
  const type = s.kind === 'entityType' ? s.type : s.kind === 'topics' ? fields.entityTypes[0] : undefined
  return { lanesBy: 'topic', colourBy: type === undefined ? null : parseDimension(`entity:${type}`) }
}

const routedOrUnknown = (d: LaneDimension | null, fields: FieldsLike | null) => {
  const type = d ? entityTypeOf(d) : null
  return type === null || fields === null || fields.entityTypes.includes(type)
}

/** The entity types the colour may use: with entity lanes only theirs (another type's colour is a 400). */
export function colourEntityTypes(entityTypes: readonly string[], lanesBy: LaneDimension): string[] {
  const type = entityTypeOf(lanesBy)
  return type === null ? [...entityTypes] : entityTypes.filter(t => t === type)
}

/** The colour kept with these lanes: an entity colour of a different type than entity lanes is dropped. */
export function colourForLanes(lanesBy: LaneDimension, colourBy: LaneDimension | null): LaneDimension | null {
  const lanesType = entityTypeOf(lanesBy)
  const colourType = colourBy ? entityTypeOf(colourBy) : null
  return lanesType !== null && colourType !== null && lanesType !== colourType ? null : colourBy
}

/**
 * The panel's grouping: the URL wins, then the remembered choice, then the first-visit default.
 * Null while the default still waits for /timeline/fields.
 */
export function resolveGrouping(source: StreamSource | null, url: { lanesBy: LaneDimension | null; colourBy: LaneDimension | null },
                                remembered: Grouping | null, fields: FieldsLike | null, fieldsSettled: boolean,
                                routeDefault: LaneDimension): Grouping | null {
  if (url.lanesBy) return { lanesBy: url.lanesBy, colourBy: url.colourBy }
  if (!source) return { lanesBy: routeDefault, colourBy: url.colourBy }
  if (remembered && routedOrUnknown(remembered.lanesBy, fields)) {
    const colourBy = url.colourBy
      ?? (routedOrUnknown(remembered.colourBy, fields) ? colourForLanes(remembered.lanesBy, remembered.colourBy) : null)
    return { lanesBy: remembered.lanesBy, colourBy }
  }
  if (!fieldsSettled) return null
  const first = firstVisitGrouping(source, fields)
  return { lanesBy: first.lanesBy, colourBy: url.colourBy ?? first.colourBy }
}
