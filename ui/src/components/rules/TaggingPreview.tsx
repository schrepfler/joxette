import type { PreviewMessageResult, PreviewResponseBody, PreviewSuggestion } from '../../api/ruleEditor'
import type { StreamEvent } from '../../api/streamTimeline'
import { byTime, fmtCount, MAX_TYPE_LANES, MISS, OTHER_LANE, plural, sampleLine, type CoverageStat, type PreviewLane } from '../../lib/previewModel'
import { StatStrip } from '../../design/primitives'
import type { Draft, NewRule } from '../../lib/ruleDraft'
import { PreviewLanes } from './PreviewLanes'
import type { ShowFilter } from './PreviewMessagesTable'
import type { PreviewContext } from './RuleEditor'
import { SelectMessageButton, VirtualRowsTable, type RowColumn } from './VirtualRowsTable'

const NO_TYPE = '(no type)'
const ENTITY_NOT_COMPARED = "Stored types not compared: this topic records entity_only, and an entity row's type can be its matcher's name"

export interface TaggingView {
  key: string
  result: PreviewMessageResult
  draftType: string | null
  storedType: string | null
  /** 0-based position of the deciding draft rule. */
  ordinal: number | null
  /**
   * The stored type is a general row's tagging label, so comparable with the draft's. An entity-sampled row (entity_only
   * topic) holds its matcher's name when the matcher has one: such rows are never counted as changes.
   */
  compared: boolean
  changed: boolean
}

export function taggingViews(resp: PreviewResponseBody): TaggingView[] {
  const entitySampled = resp.sampledFrom === 'entity'
  return resp.messages.map(m => {
    const compared = m.stored != null && !entitySampled && m.storedIn == null
    const draftType = m.messageType ?? null
    const storedType = m.stored?.messageType ?? null
    return {
      key: `${m.partition}:${m.offset}`,
      result: m,
      draftType,
      storedType,
      ordinal: m.messageTypeOrdinal ?? null,
      compared,
      changed: compared && storedType !== draftType,
    }
  })
}

/** "3 types found · 0 messages without a type", plus "12 would change type" when stored types were compared. */
export function taggingSummary(views: TaggingView[], compared: boolean): string {
  const types = new Set(views.map(v => v.draftType).filter(Boolean)).size
  const untyped = views.filter(v => v.draftType == null).length
  const parts = [`${fmtCount(types)} types found`, `${fmtCount(untyped)} messages without a type`]
  if (compared) parts.push(`${fmtCount(views.filter(v => v.changed).length)} would change type`)
  return parts.join(' · ')
}

/** The tagging preview's figures: types found, messages without a type and, when compared, how many would change type. */
export function taggingCoverage(views: TaggingView[], compared: boolean): CoverageStat[] {
  const types = new Set(views.map(v => v.draftType).filter(Boolean)).size
  const untyped = views.filter(v => v.draftType == null).length
  const stats: CoverageStat[] = [
    { label: plural(types, 'type found', 'types found'), value: fmtCount(types), testId: 'tagging-types' },
    { label: 'without a type', value: fmtCount(untyped), tone: untyped > 0 ? 'warn' : 'neutral', testId: 'tagging-untyped' },
  ]
  if (compared) stats.push({ label: 'would change type', value: fmtCount(views.filter(v => v.changed).length), testId: 'tagging-changes' })
  return stats
}

/** Spec 9.2, per rule: the labels it produced in the preview and its wins, or "never reached in the preview". */
export function taggingStats(resp: PreviewResponseBody | null, draft: Draft) {
  const stats = new Map<string, string>()
  const conflicts = new Map<string, number>()
  if (!resp) return { stats, conflicts }
  const labels = new Map<number, Set<string>>()
  for (const v of taggingViews(resp)) {
    if (v.ordinal == null || v.draftType == null) continue
    const set = labels.get(v.ordinal) ?? new Set<string>()
    set.add(v.draftType)
    labels.set(v.ordinal, set)
  }
  const hits = new Map((resp.typeHits ?? []).map(h => [h.ordinal, h.hits]))
  draft.rules.forEach((r, i) => {
    const n = hits.get(i) ?? 0
    stats.set(r.key, n === 0 ? 'never reached in the preview'
      : `${[...(labels.get(i) ?? [])].sort().join(' · ')} · ${fmtCount(n)} of ${fmtCount(resp.messages.length)}`)
  })
  return { stats, conflicts }
}

/** Spec 7.10 for tagging: "type resultSet · stored x (would change)". */
export function taggingVerdict(v: TaggingView | null): string[] {
  if (!v) return []
  let stored = ''
  if (v.result.stored) {
    const what = v.storedType ?? '(none)'
    stored = v.compared ? ` · stored ${what}${v.changed ? ' (would change)' : ''}`
      : v.storedType != null ? ` · stored ${what} (an entity row: may be its matcher's name)` : ` · stored ${what}`
  }
  return [`type ${v.draftType ?? '(none)'}${stored}`]
}

function lane(topic: string, key: string, label: string, vs: TaggingView[], extra: Partial<PreviewLane> = {}): PreviewLane {
  return {
    key, label, total: vs.length, matched: vs.filter(v => v.draftType != null).length,
    uncovered: vs.filter(v => v.draftType == null).length, conflicts: 0, entityId: null, isOther: false, otherValues: 0,
    events: byTime(vs.map((v): StreamEvent => ({
      topic, partition: v.result.partition, offset: v.result.offset, timestamp: v.result.timestamp, recordedAt: v.result.timestamp,
      key: null, messageType: v.storedType, lane: key, colour: v.draftType ?? MISS, entity: null, preview: null,
    }))),
    ...extra,
  }
}

/** Spec 9.2: one lane per draft type (at most 12 by count, then "other"); messages without a type in their own lane. */
export function taggingLanes(topic: string, views: TaggingView[]): PreviewLane[] {
  const groups = new Map<string, TaggingView[]>()
  for (const v of views) {
    const k = v.draftType ?? NO_TYPE
    const list = groups.get(k)
    if (list) list.push(v)
    else groups.set(k, [v])
  }
  const sorted = [...groups.entries()].sort((a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]))
  const kept = new Set(sorted.filter(([k]) => k !== NO_TYPE).slice(0, MAX_TYPE_LANES).map(([k]) => k))
  const lanes = sorted.filter(([k]) => k === NO_TYPE || kept.has(k)).map(([k, vs]) => lane(topic, k, k, vs))
  const rest = sorted.filter(([k]) => k !== NO_TYPE && !kept.has(k))
  if (rest.length > 0) {
    lanes.push(lane(topic, OTHER_LANE, `other (${rest.length} types)`, rest.flatMap(([, vs]) => vs),
      { isOther: true, otherValues: rest.length }))
  }
  return lanes
}

export function taggingSaveSummary({ topic, resp, count }: { topic: string; resp: PreviewResponseBody | null; count: number }) {
  const lines = ['They apply to messages recorded from now on: new general rows (and new entity rows whose matcher is unnamed) '
    + 'get the new labels. Stored rows keep theirs.']
  if (resp) {
    const views = taggingViews(resp)
    const what = resp.truncated ? 'evaluated' : 'previewed'
    if (views.some(v => v.compared)) {
      const n = views.filter(v => v.compared).length
      lines.push(`${fmtCount(views.filter(v => v.changed).length)} of the ${fmtCount(n)} ${what} ${plural(n, 'message', 'messages')} `
        + 'would get another message type than the stored one')
    } else if (resp.sampledFrom === 'entity' && views.length > 0) {
      lines.push(ENTITY_NOT_COMPARED)
    }
    const untyped = views.filter(v => v.draftType == null).length
    lines.push(`${fmtCount(untyped)} ${plural(untyped, 'message stays', 'messages stay')} without a type`)
  }
  return { title: `Save ${count} tagging ${count === 1 ? 'rule' : 'rules'} for ${topic}?`, lines, compareDetail: null }
}

/** An accepted discriminator becomes a rule labelled from what it reads: its value, or the first object key. */
export function taggingRuleFromSuggestion(s: PreviewSuggestion): NewRule {
  return s.labelFrom === 'firstKey'
    ? { name: null, labelFrom: 'firstKey', source: 'value', expression: null }
    : { name: null, labelFrom: 'value', source: s.source, expression: s.expression }
}

/** A picked field, header or key becomes a rule labelled from its value (no literal label to invent). */
export const taggingPick = (rule: NewRule): NewRule =>
  ({ name: null, labelFrom: 'value', source: rule.source, expression: rule.expression })

const SHOW: { value: ShowFilter; label: string }[] = [
  { value: 'all', label: 'all messages' }, { value: 'misses', label: 'without a type' }, { value: 'changed', label: 'changed from stored' },
]

/**
 * The filter the select shows and the table applies: `conflicts` (no tagging meaning) and `changed` when nothing was
 * compared (an entity_only sample, a supplied message) fall back to all.
 */
export function effectiveShow(show: ShowFilter, compared: boolean): 'all' | 'misses' | 'changed' {
  if (show === 'misses') return 'misses'
  return show === 'changed' && compared ? 'changed' : 'all'
}

function shown(views: TaggingView[], show: ShowFilter): TaggingView[] {
  if (show === 'misses') return views.filter(v => v.draftType == null)
  if (show === 'changed') return views.filter(v => v.changed)
  return views
}

/** Spec 9.2: lanes per draft type (misses = no type), the summary and a messages table. No By entity view. */
export function TaggingPreview({ ctx, topic }: { ctx: PreviewContext; topic: string }) {
  if (!ctx.preview) return <div className="re-panel">Loading the preview…</div>
  const views = taggingViews(ctx.preview)
  const lanes = taggingLanes(topic, views)
  const byKey = new Map(views.map(v => [v.key, v]))
  const compared = views.some(v => v.compared)
  const entityNote = ctx.preview.sampledFrom === 'entity' && views.length > 0
  const show = effectiveShow(ctx.search.show, compared)
  const rows = shown(views, show)
  return (
    <>
      <div className="re-caption">
        {sampleLine(ctx.preview, ctx.mode.data, ctx.requested)}
        {entityNote ? " · stored types not compared (entity rows can carry their matcher's name)" : ''}
      </div>
      <StatStrip label="Coverage" stats={taggingCoverage(views, compared)} />
      <PreviewLanes topic={topic} lanes={lanes} caption={l => `${l.label} · ${fmtCount(l.total)}`} selectedKey={ctx.selectedKey}
        onSelect={ctx.onSelect} card={ctx.messageCard} fixedView={ctx.lanesView} onViewSettled={ctx.onViewSettled} marks={{ plain: 'type found', hollow: 'no type' }} legendLabel="draft type" ariaLabel="Message types"
        markOf={e => (byKey.get(`${e.partition}:${e.offset}`)?.draftType == null ? 'hollow' : null)} />
      {ctx.messagesTabs(
      <div className="re-messages">
        <div className="re-toggles">
          <label className="rl-field">Show
            <select value={show} onChange={e => ctx.onSearch({ show: e.target.value as ShowFilter })}>
              {SHOW.map(o => <option key={o.value} value={o.value} disabled={o.value === 'changed' && !compared}>{o.label}</option>)}
            </select>
          </label>
          {/* Not a live region: it changes with every preview and filter. */}
          <span className="rl-stat">
            {rows.length === views.length ? fmtCount(views.length) : `${fmtCount(rows.length)} of ${fmtCount(views.length)}`}{' '}
            {views.length === 1 ? 'message' : 'messages'}
          </span>
        </div>
        <VirtualRowsTable rows={rows} columns={taggingColumns(ctx.selectedKey, ctx.onOpen)} selectedKey={ctx.selectedKey}
          onSelect={ctx.onSelect} ariaLabel="Previewed messages" />
      </div>
      , 'Messages')}
    </>
  )
}

function taggingColumns(selectedKey: string | null, onSelect: (key: string) => void): RowColumn<TaggingView>[] {
  return [
    { id: 'time', header: 'Time', cell: v => utcTime(v.result.timestamp) },
    { id: 'position', header: 'Partition:offset', cell: v => <SelectMessageButton messageKey={v.key} selected={selectedKey === v.key} onSelect={onSelect} /> },
    { id: 'stored', header: 'Stored type', cell: v => (v.result.stored ? v.storedType ?? '(none)' : '—') },
    { id: 'draft', header: 'Draft type', cell: v => v.draftType ?? '(none)' },
    { id: 'marker', header: 'Marker', cell: v => [v.draftType == null ? 'no type' : null, v.changed ? 'changed' : null].filter(Boolean).join(' · ') },
  ]
}

export function utcTime(ts: string): string {
  const t = Date.parse(ts)
  return Number.isFinite(t) ? new Date(t).toISOString().slice(11, 23) : ts
}
