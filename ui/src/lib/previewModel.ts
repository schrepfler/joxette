import type { StreamEvent } from '../api/streamTimeline'
import type { PreviewCompare, PreviewMessageResult, PreviewResponseBody } from '../api/ruleEditor'

export const MISS = 'miss'
export const NO_TYPE = '(none)'
export const OTHER_LANE = '__other__'
export const MORE_LANE = '__more__'
export const NO_ID_LANE = '__no_id__'
export const MAX_TYPE_LANES = 12
export const MAX_ENTITY_LANES = 20

export const fmtCount = (n: number): string => n.toLocaleString('en-US')
export const plural = (n: number, one: string, many: string) => (n === 1 ? one : many)

/** One evaluated message as the views use it, for the editor's entity type. */
export interface MessageView {
  key: string
  result: PreviewMessageResult
  messageType: string | null
  draftId: string | null
  winner: number | null
  conflicts: { later: number; winner: number; laterId: string; winnerId: string }[]
  storedIds: string[] | null
  changed: 'changed' | 'gained' | 'lost' | null
}

export function messageViews(resp: PreviewResponseBody, type: string): MessageView[] {
  return resp.messages.map(m => {
    const draftId = m.entities[type] ?? null
    const storedIds = m.stored?.entities?.[type] ?? null
    let changed: MessageView['changed'] = null
    if (storedIds != null) {
      if (storedIds.length > 0 && draftId != null && !storedIds.includes(draftId)) changed = 'changed'
      else if (storedIds.length === 0 && draftId != null) changed = 'gained'
      else if (storedIds.length > 0 && draftId == null) changed = 'lost'
    }
    return {
      key: `${m.partition}:${m.offset}`,
      result: m,
      messageType: m.stored?.messageType ?? null,
      draftId,
      winner: m.winners[type] ?? null,
      conflicts: m.conflicts.filter(c => c.type === type)
        .map(c => ({ later: c.ordinal, winner: c.winnerOrdinal, laterId: c.id, winnerId: c.winnerId })),
      storedIds,
      changed,
    }
  })
}

/** The colour value of the matcher at `ordinal` (its name, else `#N`): what the lanes and legend colour by. */
export const matcherColourValue = (labels: string[], ordinal: number): string => nameAt(labels, ordinal) ?? `#${ordinal + 1}`

export const colourOf = (v: MessageView, labels: string[]): string =>
  v.winner == null ? MISS : matcherColourValue(labels, v.winner)

export function eventOf(topic: string, v: MessageView, lane: string, colour: string): StreamEvent {
  return {
    topic, partition: v.result.partition, offset: v.result.offset, timestamp: v.result.timestamp,
    recordedAt: v.result.timestamp, key: null, messageType: v.messageType, lane, colour, entity: null, preview: null,
  }
}

/** Shape carries the meaning, never colour alone: misses hollow, conflicts outlined. */
export function markFor(views: MessageView[]): (e: StreamEvent) => 'hollow' | 'outline' | null {
  const byKey = new Map(views.map(v => [v.key, v]))
  return e => {
    const v = byKey.get(`${e.partition}:${e.offset}`)
    if (!v) return null
    if (v.winner == null) return 'hollow'
    return v.conflicts.length > 0 ? 'outline' : null
  }
}

export interface PreviewLane {
  key: string
  label: string
  events: StreamEvent[]
  total: number
  matched: number
  uncovered: number
  conflicts: number
  entityId: string | null
  isOther: boolean
  otherValues: number
}

/**
 * A lane's events in time order (then partition, offset): the canvas hit test binary-searches them by time, and a
 * "latest N" sample comes newest first.
 */
export function byTime(events: StreamEvent[]): StreamEvent[] {
  const at = new Map(events.map(e => [e, Date.parse(e.timestamp)]))
  return events.sort((a, b) => at.get(a)! - at.get(b)! || a.partition - b.partition || a.offset - b.offset)
}

function lane(topic: string, key: string, label: string, views: MessageView[], labels: string[],
  extra: Partial<PreviewLane> = {}): PreviewLane {
  return {
    key, label,
    events: byTime(views.map(v => eventOf(topic, v, key, colourOf(v, labels)))),
    total: views.length,
    matched: views.filter(v => v.winner != null).length,
    uncovered: views.filter(v => v.winner == null).length,
    conflicts: views.filter(v => v.conflicts.length > 0).length,
    entityId: null, isOther: false, otherValues: 0,
    ...extra,
  }
}

function groupBy(views: MessageView[], keyOf: (v: MessageView) => string): [string, MessageView[]][] {
  const groups = new Map<string, MessageView[]>()
  for (const v of views) {
    const k = keyOf(v)
    const list = groups.get(k)
    if (list) list.push(v)
    else groups.set(k, [v])
  }
  return [...groups.entries()].sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]))
}

/** Spec 7.5: one lane per stored message type, at most 12 by count, then "other". */
export function hitsLanes(topic: string, views: MessageView[], labels: string[]): PreviewLane[] {
  const groups = groupBy(views, v => v.messageType ?? NO_TYPE)
  const lanes = groups.slice(0, MAX_TYPE_LANES).map(([k, vs]) => lane(topic, k, k, vs, labels))
  const rest = groups.slice(MAX_TYPE_LANES)
  if (rest.length > 0) {
    lanes.push(lane(topic, OTHER_LANE, `other (${rest.length} types)`, rest.flatMap(([, vs]) => vs), labels,
      { isOther: true, otherValues: rest.length }))
  }
  return lanes
}

/** True when some sampled message has a stored message type: only then do per-type lanes say anything. */
export function hasMessageTypes(views: MessageView[]): boolean {
  return views.some(v => v.messageType != null)
}

/**
 * One lane per deciding matcher, in list order, then "No <type> id" for the misses. The hits view's lanes when the
 * topic has no message types (every message would sit in one "(none)" lane).
 */
export function matcherLanes(topic: string, views: MessageView[], labels: string[], type: string): PreviewLane[] {
  const byWinner = new Map<number, MessageView[]>()
  for (const v of views) {
    if (v.winner == null) continue
    const list = byWinner.get(v.winner)
    if (list) list.push(v)
    else byWinner.set(v.winner, [v])
  }
  const lanes = [...byWinner.entries()].sort((a, b) => a[0] - b[0])
    .map(([w, vs]) => lane(topic, `matcher:${w}`, colourOf(vs[0], labels), vs, labels))
  const missing = views.filter(v => v.winner == null)
  if (missing.length > 0) lanes.push(lane(topic, NO_ID_LANE, `No ${type} id`, missing, labels))
  return lanes
}

/** Spec 7.6: one lane per draft id, at most 20 by count, then "+ N more", then "No <type> id". */
export function entityLanes(topic: string, views: MessageView[], labels: string[], type: string): PreviewLane[] {
  const groups = groupBy(views.filter(v => v.draftId != null), v => v.draftId as string)
  const lanes = groups.slice(0, MAX_ENTITY_LANES).map(([id, vs]) => lane(topic, id, id, vs, labels, { entityId: id }))
  const rest = groups.slice(MAX_ENTITY_LANES)
  if (rest.length > 0) {
    lanes.push(lane(topic, MORE_LANE, `+ ${rest.length} more`, rest.flatMap(([, vs]) => vs), labels,
      { isOther: true, otherValues: rest.length }))
  }
  const missing = views.filter(v => v.draftId == null)
  if (missing.length > 0) lanes.push(lane(topic, NO_ID_LANE, `No ${type} id`, missing, labels))
  return lanes
}

export interface CoverageRow {
  messageType: string
  messages: number
  caughtBy: { label: string; count: number }[]
  uncovered: number
  conflicts: { count: number; later: string; winner: string }[]
}

/** A rule's name, or null when it has none (absent or blank): a name that merely starts with '#' is still a name. */
const nameAt = (labels: string[], ordinal: number): string | null => {
  const name = labels[ordinal]
  return name != null && name.trim() !== '' ? name : null
}

/** `#2 · marketSet`, or `#2` for a rule without a name (ordinals are 0-based in the response). */
export const matcherLabel = (labels: string[], ordinal: number): string => {
  const name = nameAt(labels, ordinal)
  return name != null ? `#${ordinal + 1} · ${name}` : `#${ordinal + 1}`
}

export function coverageRows(views: MessageView[], labels: string[]): CoverageRow[] {
  return groupBy(views, v => v.messageType ?? NO_TYPE).map(([messageType, vs]) => {
    const caught = new Map<number, number>()
    const conflicts = new Map<string, { count: number; later: string; winner: string }>()
    for (const v of vs) {
      if (v.winner != null) caught.set(v.winner, (caught.get(v.winner) ?? 0) + 1)
      for (const c of v.conflicts) {
        const k = `${c.later}:${c.winner}`
        const later = nameAt(labels, c.later) ?? `#${c.later + 1}`
        const winner = nameAt(labels, c.winner) ?? `#${c.winner + 1}`
        const entry = conflicts.get(k) ?? { count: 0, later, winner }
        entry.count += 1
        conflicts.set(k, entry)
      }
    }
    return {
      messageType,
      messages: vs.length,
      caughtBy: [...caught.entries()].sort((a, b) => a[0] - b[0]).map(([o, count]) => ({ label: matcherLabel(labels, o), count })),
      uncovered: vs.filter(v => v.winner == null).length,
      conflicts: [...conflicts.values()],
    }
  })
}

/** One figure of the coverage strip: label (micro caps), value, detail on hover, tone for a problem count. */
export interface CoverageStat { label: string; value: string; hint?: string; tone?: 'neutral' | 'warn' | 'error' | 'live'; testId?: string }

/**
 * The preview's coverage as figures: messages with an id (count, share), uncovered (in how many message types),
 * conflicts and, when stored ids were compared, how many would change.
 */
export function coverageStats(views: MessageView[], type: string, compare: PreviewCompare | null | undefined): CoverageStat[] {
  const n = views.length
  const covered = views.filter(v => v.draftId != null).length
  const uncovered = views.filter(v => v.draftId == null)
  const uncoveredTypes = new Set(uncovered.map(v => v.messageType ?? NO_TYPE)).size
  const conflicts = views.reduce((s, v) => s + v.conflicts.length, 0)
  const pct = n === 0 ? '0.0' : ((covered / n) * 100).toFixed(1)
  const stats: CoverageStat[] = [
    { label: `messages with a ${type} id`, value: `${fmtCount(covered)} of ${fmtCount(n)} (${pct} %)`,
      tone: n > 0 && covered === n ? 'live' : 'neutral', testId: 'coverage-ids' },
    { label: 'uncovered', value: fmtCount(uncovered.length), hint: `in ${uncoveredTypes} message type${uncoveredTypes === 1 ? '' : 's'}`,
      tone: uncovered.length > 0 ? 'warn' : 'neutral', testId: 'coverage-uncovered' },
    { label: plural(conflicts, 'conflict', 'conflicts'), value: fmtCount(conflicts), tone: conflicts > 0 ? 'error' : 'neutral',
      testId: 'coverage-conflicts' },
  ]
  const t = compare?.status === 'ok' ? compare.perType[type] : undefined
  if (t) {
    stats.push({ label: 'would change from stored', value: fmtCount(t.changed + t.gained + t.lost),
      hint: `${fmtCount(t.changed)} changed · ${fmtCount(t.gained)} gained · ${fmtCount(t.lost)} lost`, testId: 'coverage-changes' })
  }
  return stats
}

export interface RuleStat { hits: number; conflicts: number }

/** Wins per position (`matcherHits`) and conflicts in which the position is the later, disagreeing matcher. */
export function ruleStats(resp: PreviewResponseBody, type: string): Map<number, RuleStat> {
  const out = new Map<number, RuleStat>()
  const get = (o: number) => out.get(o) ?? out.set(o, { hits: 0, conflicts: 0 }).get(o)!
  for (const h of resp.matcherHits) if (h.type === type) get(h.ordinal).hits += h.hits
  for (const m of resp.messages) for (const c of m.conflicts) if (c.type === type) get(c.ordinal).conflicts += 1
  return out
}

export const statLine = (label: string, hits: number, n: number): string =>
  `${label} · ${fmtCount(hits)} of ${fmtCount(n)} ${plural(n, 'message', 'messages')}`


/** The sample's UTC range: hh:mm within one day, `YYYY-MM-DD hh:mm` when it spans more than one. */
function sampleRange(timestamps: string[]): string {
  const ms = timestamps.map(t => new Date(t).getTime()).filter(Number.isFinite).sort((a, b) => a - b)
  if (ms.length === 0) return ''
  const iso = (t: number) => new Date(t).toISOString()
  const first = iso(ms[0])
  const last = iso(ms[ms.length - 1])
  if (first.slice(0, 10) === last.slice(0, 10)) return `${first.slice(11, 16)}–${last.slice(11, 16)}`
  const withDate = (s: string) => `${s.slice(0, 10)} ${s.slice(11, 16)}`
  return `${withDate(first)}–${withDate(last)}`
}

export function sampleLine(resp: PreviewResponseBody, mode: 'latest' | 'window' | 'message', requested: number): string {
  const n = resp.messages.length
  if (mode === 'message') return 'This message'
  const parts: string[] = []
  if (mode === 'latest') {
    parts.push(n === 0 ? 'Nothing recorded yet'
      : `${fmtCount(n)} latest ${plural(n, 'message', 'messages')} · ${sampleRange(resp.messages.map(m => m.timestamp))} UTC`)
  } else {
    const spread = resp.windowTotal != null ? ` over ${fmtCount(resp.windowTotal)} rows` : ''
    parts.push(`sampled ${fmtCount(n)} ${plural(n, 'message', 'messages')}, evenly spread${spread}`)
  }
  if (resp.truncatedReason === 'bytes') {
    parts.push(mode === 'latest' ? `only the newest ${fmtCount(n)} fitted: values exceed 64 MiB`
      : `Sample thinned to ${fmtCount(n)} ${plural(n, 'message', 'messages')}: values exceed 64 MiB`)
  }
  if (resp.truncatedReason === 'time') parts.push(`Evaluated ${fmtCount(n)} of ${fmtCount(requested)} ${plural(requested, 'message', 'messages')} within 10 s`)
  if (resp.sampledFrom === 'entity') parts.push('only messages that matched an entity when recorded (unmatched ones were not stored)')
  return parts.join(' · ')
}

export interface SaveSummaryInput {
  type: string
  resp: PreviewResponseBody | null
  labels: string[]
  count: number
  renameOnly: boolean
  renames: { from: string | null; to: string | null; position: number }[]
}

/** Spec 8: the save summary dialog's title and lines (from the current preview). */
export function saveSummary(i: SaveSummaryInput): { title: string; lines: string[]; compareDetail: string | null } {
  const title = `Save ${i.count} ${i.count === 1 ? 'matcher' : 'matchers'} for ${i.type}?`
  if (i.renameOnly) {
    return {
      title,
      compareDetail: null,
      lines: i.renames.map(r => `New ${i.type} rows recorded from now on get the message type '${r.to ?? "the general row's label"}' `
        + `instead of '${r.from ?? "the general row's label"}'`),
    }
  }
  const lines = ['They apply to messages recorded from now on. Data already stored keeps the ids it was recorded with.']
  let compareDetail: string | null = null
  if (i.resp) {
    const views = messageViews(i.resp, i.type)
    const n = views.length
    const truncated = i.resp.truncated ? ` · of the ${fmtCount(n)} evaluated` : ''
    const compare = i.resp.compare
    const t = compare?.status === 'ok' ? compare.perType[i.type] : undefined
    if (t) {
      lines.push(`${fmtCount(t.changed + t.gained + t.lost)} of the ${fmtCount(n)} ${i.resp.truncated ? 'evaluated' : 'previewed'} ${plural(n, 'message', 'messages')} `
        + `would get a different ${i.type} id than the one stored`)
      compareDetail = `${fmtCount(t.changed)} changed · ${fmtCount(t.gained)} gained · ${fmtCount(t.lost)} lost`
    } else if (compare && compare.status !== 'ok') {
      lines.push(`Stored ids not compared (${compare.status === 'timeout' ? 'the window is too large' : 'the lookup failed'})${truncated}`)
    }
    const pairs = new Map<string, { later: number; winner: number; count: number }>()
    for (const v of views) for (const c of v.conflicts) {
      const k = `${c.later}:${c.winner}`
      const e = pairs.get(k) ?? { later: c.later, winner: c.winner, count: 0 }
      e.count += 1
      pairs.set(k, e)
    }
    for (const p of pairs.values()) {
      lines.push(`Matcher ${p.later + 1} conflicts with matcher ${p.winner + 1} on ${fmtCount(p.count)} ${plural(p.count, 'message', 'messages')} — matcher ${p.winner + 1} still wins`)
    }
    for (const row of coverageRows(views, i.labels)) {
      if (row.uncovered > 0) lines.push(`${fmtCount(row.uncovered)} ${row.messageType} ${plural(row.uncovered, 'message stays', 'messages stay')} without a ${i.type} id`)
    }
  }
  return { title, lines, compareDetail }
}
