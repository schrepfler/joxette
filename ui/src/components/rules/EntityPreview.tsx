import { useState } from 'react'
import { Segmented, StatStrip } from '../../design/primitives'
import { Link } from '@tanstack/react-router'
import type { PreviewCompare, PreviewResponseBody } from '../../api/ruleEditor'
import {
  coverageRows, coverageStats, entityLanes, hasMessageTypes, hitsLanes, markFor, matcherLanes, messageViews, ruleStats,
  sampleLine, statLine, type MessageView, type PreviewLane,
} from '../../lib/previewModel'
import type { Draft } from '../../lib/ruleDraft'
import type { RuleKind } from '../../lib/ruleKinds'
import { CoverageTable } from './CoverageTable'
import { entityLaneCaption, hitsLaneCaption, matcherLaneCaption, PreviewLanes } from './PreviewLanes'
import { TimelineByMatcherLink } from './TimelineByMatcherLink'
import { PreviewMessagesTable } from './PreviewMessagesTable'
import type { PreviewContext } from './RuleEditor'

/** Per rule key, the list row's stat line ("marketSet · 412 of 500 messages") and its conflicts as the later matcher. */
export function entityRuleStats(resp: PreviewResponseBody | null, draft: Draft, type: string, kind: RuleKind) {
  const stats = new Map<string, string>()
  const conflicts = new Map<string, number>()
  if (!resp) return { stats, conflicts }
  const byOrdinal = ruleStats(resp, type)
  draft.rules.forEach((r, i) => {
    const s = byOrdinal.get(i)
    stats.set(r.key, statLine(kind.label(r, i), s?.hits ?? 0, resp.messages.length))
    if (s?.conflicts) conflicts.set(r.key, s.conflicts)
  })
  return { stats, conflicts }
}

/**
 * Spec 7.10: "fixture 14782025 by #1 (marketSet) · stored 14782025", "no fixture id · stored 13375496 (would be lost)",
 * the conflicts, skipped fields and `indexFailed`. `labels` are the draft's rule names ('' when unnamed); winners are
 * 0-based positions in the evaluated draft.
 */
export function entityVerdict(v: MessageView, type: string, labels: string[]): string[] {
  const lines: string[] = []
  const storedText = v.storedIds == null ? '' : v.storedIds.length === 0 ? ' · nothing stored' : ` · stored ${v.storedIds.join(', ')}`
  if (v.draftId != null && v.winner != null) {
    const name = labels[v.winner]?.trim()
    lines.push(`${type} ${v.draftId} by #${v.winner + 1}${name ? ` (${name})` : ''}${storedText}`)
  } else {
    lines.push(`no ${type} id${v.storedIds?.length ? ` · stored ${v.storedIds.join(', ')} (would be lost)` : storedText}`)
  }
  for (const c of v.conflicts) lines.push(`#${c.later + 1} gives ${c.laterId}`)
  if (v.result.skipped.length > 0) lines.push(`skipped fields: ${v.result.skipped.join(', ')}`)
  if (v.result.indexFailed) lines.push('building the metadata failed; ingest would record this message without metadata')
  return lines
}

/** Why stored ids were not compared, or null when they were (or compare is absent: an older server, a supplied message). */
export function compareNote(compare: PreviewCompare | null | undefined): string | null {
  if (!compare || compare.status === 'ok') return null
  return `stored ids not compared (${compare.status === 'timeout' ? 'the window is too large' : 'the lookup failed'})`
}

type LanesBy = 'matcher' | 'type'

/** Spec 7.5–7.7 for entity matchers: summary, hits & misses or by entity, coverage, messages. */
export function EntityPreview({ ctx, topic, type }: { ctx: PreviewContext; topic: string; type: string }) {
  // null: by message type when the sample has any, else by deciding matcher (one "(none)" lane says nothing)
  const [lanesBy, setLanesBy] = useState<LanesBy | null>(null)
  if (!ctx.preview) return <div className="re-panel">Loading the preview…</div>
  const views = messageViews(ctx.preview, type)
  const byEntity = ctx.search.view === 'entity'
  const compared = ctx.preview.compare?.status === 'ok'
  const note = compareNote(ctx.preview.compare)
  const hitsBy: LanesBy = lanesBy ?? (hasMessageTypes(views) ? 'type' : 'matcher')
  const lanes = byEntity ? entityLanes(topic, views, ctx.labels, type)
    : hitsBy === 'matcher' ? matcherLanes(topic, views, ctx.labels, type) : hitsLanes(topic, views, ctx.labels)
  const caption = byEntity ? (l: PreviewLane) => entityLaneCaption(l, views, compared)
    : hitsBy === 'matcher' ? matcherLaneCaption : hitsLaneCaption
  return (
    <>
      <div className="re-caption">{sampleLine(ctx.preview, ctx.mode.data, ctx.requested)}{note ? ` · ${note}` : ''}</div>
      <StatStrip label="Coverage" stats={coverageStats(views, type, ctx.preview.compare)} />
      {!byEntity && (
        <Segmented<LanesBy> label="Lanes by" showLabel value={hitsBy} onChange={setLanesBy}
          options={[{ value: 'matcher', label: 'deciding matcher' }, { value: 'type', label: 'message type' }]} />
      )}
      <PreviewLanes topic={topic} lanes={lanes} caption={caption}
        selectedKey={ctx.selectedKey} onSelect={ctx.onSelect} markOf={markFor(views)} card={ctx.messageCard} fixedView={ctx.lanesView} onViewSettled={ctx.onViewSettled}
        marks={{ plain: `${type} id found`, hollow: `no ${type} id`, outline: 'matchers disagree on the id' }} legendLabel="deciding matcher"
        ariaLabel={byEntity ? 'By entity' : 'Hits and misses'} />
      {!byEntity && <TimelineByMatcherLink topic={topic} type={type} />}
      {byEntity && lanes.some(l => l.entityId) && (
        <ul aria-label="Entity timelines" className="re-entity-links">
          {lanes.filter(l => l.entityId).map(l => (
            <li key={l.key}>
              <Link to="/entities/$entityType/$entityId/timeline" params={{ entityType: type, entityId: l.entityId! }}>
                {l.entityId}: stored timeline
              </Link>
            </li>
          ))}
        </ul>
      )}
      {ctx.messagesTabs(<EntityTables ctx={ctx} views={views} note={note} />, 'Messages')}
    </>
  )
}

/** Coverage per stored type (a row filters the messages table to its type) and the messages table. */
function EntityTables({ ctx, views, note }: { ctx: PreviewContext; views: MessageView[]; note: string | null }) {
  const [typeFilter, setTypeFilter] = useState<string | null>(null)
  return (
    <>
      <CoverageTable rows={coverageRows(views, ctx.labels)} selected={typeFilter} onSelect={setTypeFilter} />
      <PreviewMessagesTable views={views} labels={ctx.labels} show={ctx.search.show} messageType={typeFilter}
        selectedKey={ctx.selectedKey} onSelect={ctx.onSelect} onOpen={ctx.onOpen} compareNote={note}
        onShow={show => ctx.onSearch({ show })} onMessageType={setTypeFilter} />
    </>
  )
}
