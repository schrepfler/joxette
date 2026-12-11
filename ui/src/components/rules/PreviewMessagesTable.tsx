import { fmtCount, matcherLabel, NO_TYPE, type MessageView } from '../../lib/previewModel'
import { SelectMessageButton, VirtualRowsTable, type RowColumn } from './VirtualRowsTable'
import './rules.css'

export type ShowFilter = 'all' | 'misses' | 'conflicts' | 'changed'

const SHOW_OPTIONS: { value: ShowFilter; label: string }[] = [
  { value: 'all', label: 'all messages' }, { value: 'misses', label: 'misses' }, { value: 'conflicts', label: 'conflicts' },
  { value: 'changed', label: 'changed from stored' },
]

export function filterViews(views: MessageView[], show: ShowFilter, messageType: string | null): MessageView[] {
  return views.filter(v => {
    if (messageType != null && (v.messageType ?? NO_TYPE) !== messageType) return false
    switch (show) {
      case 'misses': return v.winner == null
      case 'conflicts': return v.conflicts.length > 0
      case 'changed': return v.changed != null
      default: return true
    }
  })
}

function marker(v: MessageView): string {
  return [v.winner == null ? 'miss' : null, v.conflicts.length > 0 ? 'conflict' : null, v.changed,
    v.result.indexFailed ? 'indexFailed' : null].filter(Boolean).join(' · ')
}

/** `hh:mm:ss.mmm` UTC, whatever precision and offset the timestamp was written with. */
function utcTime(ts: string): string {
  const t = Date.parse(ts)
  return Number.isFinite(t) ? new Date(t).toISOString().slice(11, 23) : ts
}

/**
 * Spec 7.5: the accessible equivalent of the canvas (virtual rows, {@link VirtualRowsTable}). Each row's position is a button
 * (in tab order, `aria-pressed` when selected); a click anywhere on the row selects it too.
 */
export function PreviewMessagesTable({ views, labels, show, messageType, selectedKey, onSelect, onOpen = onSelect, compareNote = null, onShow, onMessageType }: {
  views: MessageView[]
  labels: string[]
  show: ShowFilter
  messageType: string | null
  selectedKey: string | null
  /** The partition:offset button: selects and opens the message in its tab (defaults to onSelect). */
  onOpen?(key: string): void
  onSelect(key: string): void
  /** Set when stored ids were not compared: why ("stored ids not compared — the window is too large"); cells show "—". */
  compareNote?: string | null
  /** Shows the `show=` select. */
  onShow?(show: ShowFilter): void
  /** Shows a clear button for the message type filter. */
  onMessageType?(messageType: string | null): void
}) {
  const rowsShown = filterViews(views, show, messageType)
  const compared = views.some(v => v.storedIds != null)
  const columns: RowColumn<MessageView>[] = [
    { id: 'time', header: 'Time', cell: v => utcTime(v.result.timestamp) },
    { id: 'position', header: 'Partition:offset', cell: v => <SelectMessageButton messageKey={v.key} selected={selectedKey === v.key} onSelect={onOpen} /> },
    { id: 'messageType', header: 'Message type', cell: v => v.messageType ?? NO_TYPE },
    { id: 'draftId', header: 'Draft id', cell: v => v.draftId ?? '—' },
    { id: 'winner', header: 'Deciding matcher', cell: v => (v.winner == null ? '—' : matcherLabel(labels, v.winner)) },
    { id: 'storedIds', header: 'Stored id(s)', cell: v => (v.storedIds == null ? '—' : v.storedIds.join(', ') || 'none') },
    { id: 'changed', header: 'Marker', cell: marker },
  ]
  const count = rowsShown.length === views.length ? fmtCount(views.length)
    : `${fmtCount(rowsShown.length)} of ${fmtCount(views.length)}`
  return (
    <div className="re-messages">
      <div className="re-toggles">
        {onShow && (
          <label className="rl-field">Show
            <select value={show} onChange={e => onShow(e.target.value as ShowFilter)}>
              {SHOW_OPTIONS.map(o => (
                <option key={o.value} value={o.value} disabled={o.value === 'changed' && !compared}>{o.label}</option>
              ))}
            </select>
          </label>
        )}
        {messageType != null && onMessageType && (
          <button type="button" aria-label={`Clear the ${messageType} filter`} onClick={() => onMessageType(null)}>{messageType} ×</button>
        )}
        {/* Not a live region: it changes with every preview and filter. */}
        <span className="rl-stat">{count} {views.length === 1 ? 'message' : 'messages'}</span>
      </div>
      {compareNote && <div className="rl-stat">{compareNote}</div>}
      <VirtualRowsTable rows={rowsShown} columns={columns} selectedKey={selectedKey} onSelect={onSelect} ariaLabel="Previewed messages" />
    </div>
  )
}
