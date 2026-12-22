// The Table tab: the group and measure pickers (in the tab bar) and the table with its status line (in the panel).
import { useCallback, useLayoutEffect, useRef } from 'react'
import type { SolGroupsResult } from '../../api/client'
import { btnCompact } from './buttonStyles'
import { GroupTable } from './GroupTable'
import { MATCHED_GROUP, numberText } from './groupRows'
import { GROUPS_STEP, type SolGroupsState } from './useSolGroups'

export const NO_FIELDS_HINT = 'To group by an event field, add for example: set plan = SEQ[0].plan'
export const SORT_NOTE = 'Sorting covers the 200 largest groups'
export const HIGHLIGHT_OFF = 'The Table tab has no events to highlight'

/** The most units one answer covers (the server's limit). */
const UNIT_LIMIT = 200_000

const secondary = { fontSize: 12, color: 'var(--ink-secondary)' } as const
const select = { maxWidth: 200 } as const

export interface GroupPickersProps {
  result: SolGroupsResult | null
  loading: boolean
  /** The URL's choices; absent = the server's default / no measure. */
  group?: string
  measure?: string
  onGroup(group: string): void
  onMeasure(measure: string | undefined): void
}

export function GroupPickers({ result, loading, group, measure, onGroup, onMeasure }: GroupPickersProps) {
  const fields = result?.fields ?? []
  // Without a match the server ignores a linked `#matched` and uses its default: show that one.
  const ignored = group === MATCHED_GROUP && result !== null && !result.hasMatch
  const value = (ignored ? undefined : group) ?? result?.groupBy ?? ''
  const groups = [
    ...fields.map((f) => ({ value: f.name, label: f.name })),
    ...(result?.hasMatch ? [{ value: MATCHED_GROUP, label: 'Matched' }] : []),
  ]
  // the chosen name stays when the query stops setting it (it is being edited)
  if (!groups.some((g) => g.value === value)) {
    groups.push({ value, label: value === '' ? (result || !loading ? 'None' : 'Loading…') : value === MATCHED_GROUP ? 'Matched' : value })
  }
  const measures = fields.filter((f) => f.kind === 'number' || f.kind === 'duration').map((f) => f.name)
  if (measure !== undefined && !measures.includes(measure)) measures.push(measure)
  return (
    <>
      <label style={{ fontSize: 13 }}>
        Group by{' '}
        <select style={select} value={value} onChange={(e) => onGroup(e.target.value)}>
          {groups.map((g) => <option key={g.value} value={g.value}>{g.label}</option>)}
        </select>
      </label>
      <label style={{ fontSize: 13 }}>
        Measure{' '}
        <select style={select} value={measure ?? ''} onChange={(e) => onMeasure(e.target.value || undefined)}>
          <option value="">None</option>
          {measures.map((m) => <option key={m} value={m}>{m}</option>)}
        </select>
      </label>
    </>
  )
}

/** What the numbers cover: how many sequences, in which order, which ones are missing or added, and why it stopped. */
export function groupsStatus(r: SolGroupsResult, limitReached: boolean): string {
  const units = r.unit === 'piece' ? 'pieces' : 'sequences'
  return [
    `Scanned ${numberText(r.scanned)} of ${numberText(r.entityTotal)} sequences, in ID order`,
    ...(r.empty > 0 ? [`${numberText(r.empty)} left out by the query`] : []),
    ...(r.restored > 0 ? [`includes ${numberText(r.restored)} ${r.restored === 1 ? units.slice(0, -1) : units} removed by filter MATCHED`] : []),
    ...(r.unitLimitReached ? [`stopped at the limit of ${numberText(UNIT_LIMIT)} ${units}`] : limitReached ? ['limit reached'] : []),
  ].join(' · ')
}

export interface GroupsPanelProps {
  groups: SolGroupsState
  /** The editor's text is newer than the one the groups were asked for. */
  textIsNewer: boolean
  /** Shown while there is no table yet. */
  emptyText: string
}

export function GroupsPanel({ groups, textIsNewer, emptyText }: GroupsPanelProps) {
  const { result, loading, error, stale, canScanMore, limitReached, scanMore, retry } = groups
  // One button for both actions; while a request runs it stays as it was, busy, so it keeps the keyboard focus.
  const lastAction = useRef<'scan' | 'retry' | null>(null)
  if (!loading) lastAction.current = error ? 'retry' : canScanMore ? 'scan' : null
  const action = lastAction.current

  // When the button goes (everything scanned, or the limit), its focus moves to the status line.
  const statusRef = useRef<HTMLDivElement | null>(null)
  const button = useRef<HTMLButtonElement | null>(null)
  const focusLost = useRef(false)
  const buttonRef = useCallback((el: HTMLButtonElement | null) => {
    // called with null before the element leaves the document
    if (el === null) focusLost.current = button.current !== null && document.activeElement === button.current
    button.current = el
  }, [])
  useLayoutEffect(() => {
    if (!focusLost.current) return
    focusLost.current = false
    statusRef.current?.focus()
  })

  return (
    <>
      {result && result.scanned > 0 && result.fields.length === 0 && (
        <div style={{ ...secondary, padding: '4px 10px', borderBottom: '1px solid var(--rule)' }}>{NO_FIELDS_HINT}</div>
      )}
      {result
        ? <GroupTable result={result} dimmed={loading || stale || textIsNewer} />
        : <div style={{ ...secondary, flex: 1, padding: 12 }}>{error ? null : emptyText}</div>}
      <div style={{ ...secondary, fontSize: 13, display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: '4px 8px', minHeight: 30, padding: '4px 10px', borderTop: '1px solid var(--rule)' }}>
        {/* Always there, so a screen reader hears each change of it. */}
        <div ref={statusRef} role="status" aria-live="polite" tabIndex={-1} data-testid="groups-live">
          {result && <span data-testid="groups-status">{groupsStatus(result, limitReached)}</span>}
          {result && error && ' · '}
          {error && <span data-testid="groups-error" style={{ color: 'var(--signal-error-ink)' }}>{error.message}</span>}
        </div>
        {result?.other && <span>{SORT_NOTE}</span>}
        {action && (
          <button ref={buttonRef} type="button" aria-disabled={loading ? true : undefined}
            onClick={() => { if (!loading) (action === 'retry' ? retry : scanMore)() }}
            style={{ ...btnCompact, marginLeft: 'auto', ...(loading ? { opacity: 0.55, cursor: 'not-allowed' } : {}) }}>
            {action === 'retry' ? 'Retry' : `Scan ${GROUPS_STEP} more`}
          </button>
        )}
      </div>
    </>
  )
}
