import { useRef } from 'react'
import { createColumnHelper, flexRender, tableFeatures, useTable } from '@tanstack/react-table'
import { useVirtualizer } from '@tanstack/react-virtual'
import { fmtCount, NO_TYPE, type MessageView } from '../../lib/previewModel'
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

/** `#2 · marketSet`, or `#2` for a rule without a name (positions are 0-based in the response). */
function matcherLabel(labels: string[], ordinal: number): string {
  const name = labels[ordinal]
  return name != null && name.trim() !== '' ? `#${ordinal + 1} · ${name}` : `#${ordinal + 1}`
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

const ROW_HEIGHT = 28
const features = tableFeatures({})
const col = createColumnHelper<typeof features, MessageView>()

/**
 * Spec 7.5: the accessible equivalent of the canvas (TanStack Table, virtual rows). Each row's position is a button
 * (in tab order, `aria-pressed` when selected); a click anywhere on the row selects it too.
 */
export function PreviewMessagesTable({ views, labels, show, messageType, selectedKey, onSelect, compareNote = null, onShow, onMessageType }: {
  views: MessageView[]
  labels: string[]
  show: ShowFilter
  messageType: string | null
  selectedKey: string | null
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
  const columns = col.columns([
    col.accessor('key', { id: 'time', header: 'Time', cell: i => utcTime(i.row.original.result.timestamp) }),
    col.accessor('key', {
      id: 'position',
      header: 'Partition:offset',
      cell: i => {
        const key = i.row.original.key
        return (
          <button type="button" className="re-row-button" aria-label={`Select message ${key}`} aria-pressed={selectedKey === key}
            onClick={e => { e.stopPropagation(); onSelect(key) }}>{key}</button>
        )
      },
    }),
    col.accessor('messageType', { header: 'Message type', cell: i => i.row.original.messageType ?? NO_TYPE }),
    col.accessor('draftId', { header: 'Draft id', cell: i => i.row.original.draftId ?? '—' }),
    col.accessor('winner', {
      header: 'Deciding matcher',
      cell: i => (i.row.original.winner == null ? '—' : matcherLabel(labels, i.row.original.winner)),
    }),
    col.accessor('storedIds', {
      header: 'Stored id(s)',
      cell: i => (i.row.original.storedIds == null ? '—' : i.row.original.storedIds.join(', ') || 'none'),
    }),
    col.accessor('changed', { header: 'Marker', cell: i => marker(i.row.original) }),
  ])
  const table = useTable({ features, data: rowsShown, columns })
  const scrollRef = useRef<HTMLDivElement>(null)
  const rows = table.getRowModel().rows
  const virtualizer = useVirtualizer({
    count: rows.length, getScrollElement: () => scrollRef.current, estimateSize: () => ROW_HEIGHT, overscan: 12,
  })
  const items = virtualizer.getVirtualItems()
  const top = items.length > 0 ? items[0].start : 0
  const bottom = items.length > 0 ? virtualizer.getTotalSize() - items[items.length - 1].end : 0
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
      <div ref={scrollRef} style={{ maxHeight: 360, overflow: 'auto' }}>
        <table className="re-table" aria-label="Previewed messages" aria-rowcount={rows.length + 1}>
          <thead>
            {table.getHeaderGroups().map(hg => (
              <tr key={hg.id} aria-rowindex={1}>
                {hg.headers.map(h => <th key={h.id} scope="col">{flexRender(h.column.columnDef.header, h.getContext())}</th>)}
              </tr>
            ))}
          </thead>
          <tbody>
            {top > 0 && <tr aria-hidden="true" style={{ height: top }} />}
            {items.map(item => {
              const row = rows[item.index]
              const key = row.original.key
              return (
                <tr key={row.id} aria-rowindex={item.index + 2} data-selected={selectedKey === key} onClick={() => onSelect(key)}
                  style={{ height: ROW_HEIGHT }}>
                  {row.getAllCells().map(c => <td key={c.id}>{flexRender(c.column.columnDef.cell, c.getContext())}</td>)}
                </tr>
              )
            })}
            {bottom > 0 && <tr aria-hidden="true" style={{ height: bottom }} />}
          </tbody>
        </table>
      </div>
    </div>
  )
}
